use super::{Report, Session};
use crate::connector::session::{
    Failure,
    execution::{Placement, place_reader},
};
use std::{
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::watch;

type Reports = Vec<Result<Report, Failure>>;

/// One dedicated OS thread/current-thread runtime, multiple connection I/O tasks.
/// Drop requests cancellation; explicit join is required before replacement.
pub struct ReaderThread {
    stop: watch::Sender<bool>,
    thread: Option<JoinHandle<Result<Reports, ReaderThreadError>>>,
}

#[derive(Debug, thiserror::Error)]
pub enum ReaderThreadError {
    #[error("invalid shard admission/placement")]
    Configuration,
    #[error("reader runtime/thread failed")]
    Runtime,
    #[error("join timed out; thread handle remains owned")]
    Timeout,
    #[error("reader already joined")]
    AlreadyJoined,
}

impl ReaderThread {
    /// Bounds admissions before any dials/tasks start. Queue construction is setup;
    /// the caller must also bound total setup and transport resources across shards.
    pub fn start(
        sessions: Vec<Session>,
        max_connections: usize,
        max_queue_bytes: usize,
        placement: Placement,
    ) -> Result<Self, ReaderThreadError> {
        if sessions.is_empty()
            || sessions.len() > max_connections
            || sessions
                .iter()
                .try_fold(0usize, |n, s| n.checked_add(s.config.queue.retained_bytes))
                .is_none_or(|n| n > max_queue_bytes)
        {
            return Err(ReaderThreadError::Configuration);
        }
        let (stop, receiver) = watch::channel(false);
        let thread = thread::Builder::new()
            .name("strait-ws-reader".into())
            .spawn(move || {
                place_reader(placement).map_err(|_| ReaderThreadError::Configuration)?;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    // DNS may use Tokio's blocking pool; this slice has at most one
                    // unresolved dial per admitted session, and never retries here.
                    .max_blocking_threads(sessions.len())
                    .build()
                    .map_err(|_| ReaderThreadError::Runtime)?;
                runtime.block_on(async move {
                    let mut tasks = tokio::task::JoinSet::new();
                    let mut reports: Vec<Option<Result<Report, Failure>>> =
                        std::iter::repeat_with(|| None)
                            .take(sessions.len())
                            .collect();
                    let mut ids = Vec::with_capacity(sessions.len());
                    for (index, session) in sessions.into_iter().enumerate() {
                        let task = tasks.spawn(session.run(receiver.clone()));
                        ids.push((task.id(), index));
                    }
                    while let Some(result) = tasks.join_next_with_id().await {
                        let (id, report) = match result {
                            Ok((id, report)) => (id, Ok(report)),
                            Err(error) => (error.id(), Err(Failure::ChildExited)),
                        };
                        let index = ids
                            .iter()
                            .find(|(task, _)| *task == id)
                            .expect("owned child")
                            .1;
                        reports[index] = Some(report);
                    }
                    Ok(reports
                        .into_iter()
                        .map(|r| r.expect("all children joined"))
                        .collect())
                })
            })
            .map_err(|_| ReaderThreadError::Runtime)?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }

    pub fn request_stop(&self) {
        self.stop.send_replace(true);
    }

    /// Management-thread blocking only; never call on the reader runtime/writer.
    pub fn join(&mut self, timeout: Duration) -> Result<Reports, ReaderThreadError> {
        let thread = self
            .thread
            .as_ref()
            .ok_or(ReaderThreadError::AlreadyJoined)?;
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(ReaderThreadError::Configuration)?;
        while !thread.is_finished() {
            if Instant::now() >= deadline {
                return Err(ReaderThreadError::Timeout);
            }
            thread::sleep(
                Duration::from_millis(1).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
        self.thread
            .take()
            .expect("owned handle")
            .join()
            .map_err(|_| ReaderThreadError::Runtime)?
    }
}
impl Drop for ReaderThread {
    fn drop(&mut self) {
        self.request_stop();
    }
}
