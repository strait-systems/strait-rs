use super::{Config, Seed, WriterError};
use crate::connector::session::{
    Failure, InputReceiver, QueueError, QueueMonitor,
    execution::{Placement, place_writer},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::watch;
pub(super) mod driver;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriterPhase {
    Initializing,
    Bridging,
    Following,
    Stopped,
}
#[derive(Clone, Copy, Debug)]
pub struct WriterStatus {
    pub phase: WriterPhase,
    pub failure: Option<WriterError>,
    pub freshness: Option<super::FreshnessEvidence>,
}
#[derive(Clone)]
pub struct WriterObserver {
    status: watch::Receiver<WriterStatus>,
    monitor: QueueMonitor,
}
impl WriterStatus {
    /// Recheck timing when used; Following alone never implies a usable real-time view.
    pub fn freshness_at(&self, now: Instant) -> super::FreshnessStatus {
        let invalid = self.failure.is_some() || self.phase == WriterPhase::Stopped;
        self.freshness.map_or(
            super::FreshnessStatus {
                state: if invalid {
                    super::Freshness::Stale
                } else {
                    super::Freshness::Unknown
                },
                reason: Some(if invalid {
                    super::FreshnessReason::Invalid
                } else {
                    super::FreshnessReason::MissingTiming
                }),
            },
            |evidence| evidence.at(now, self.phase == WriterPhase::Following, invalid),
        )
    }
}
impl WriterObserver {
    /// Read the independent failure fence and re-evaluate timing at the point of use.
    pub fn freshness_at(&self, now: Instant) -> super::FreshnessStatus {
        self.current().freshness_at(now)
    }
    pub async fn changed(&mut self) -> WriterStatus {
        let _ = self.status.changed().await;
        self.current()
    }

    /// Following is sequence-only. Failure overrides phase even before writer sees it.
    pub fn current(&self) -> WriterStatus {
        let mut status = *self.status.borrow();
        if let Some(cause) = self.monitor.failure() {
            status.failure.get_or_insert(WriterError::Source(cause));
        }
        if self.status.has_changed().is_err() && status.phase != WriterPhase::Stopped {
            status.failure.get_or_insert(WriterError::Exited);
        }
        status
    }
}
#[derive(Debug, thiserror::Error)]
pub enum ThreadError {
    #[error(transparent)]
    Writer(#[from] WriterError),
    #[error("writer OS thread failed")]
    Thread,
    #[error("writer join timeout; handle retained")]
    Timeout,
    #[error("already joined")]
    AlreadyJoined,
}
/// OS-thread lifetime, independent of recovery coordination and book mutation.
struct ThreadOwner<R> {
    monitor: QueueMonitor,
    stop: Arc<AtomicBool>,
    progress: Arc<AtomicU64>,
    handle: Option<JoinHandle<R>>,
}
impl<R: Send + 'static> ThreadOwner<R> {
    fn spawn(
        name: &str,
        monitor: QueueMonitor,
        run: impl FnOnce(Guard, Arc<AtomicBool>, Arc<AtomicU64>) -> R + Send + 'static,
    ) -> Result<(Self, WriterObserver), ThreadError> {
        let (status, receiver) = watch::channel(WriterStatus {
            phase: WriterPhase::Initializing,
            failure: None,
            freshness: None,
        });
        let observer = WriterObserver {
            status: receiver,
            monitor: monitor.clone(),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let signal = stop.clone();
        let progress = Arc::new(AtomicU64::new(0));
        let counter = progress.clone();
        // Construct before spawn so a spawn failure also fences the source.
        let guard = Guard {
            status,
            monitor: monitor.clone(),
            done: false,
        };
        let handle = thread::Builder::new()
            .name(name.into())
            .spawn(move || run(guard, signal, counter))
            .map_err(|_| ThreadError::Thread)?;
        Ok((
            Self {
                monitor,
                stop,
                progress,
                handle: Some(handle),
            },
            observer,
        ))
    }
}
impl<R> ThreadOwner<R> {
    fn request_stop(&self) {
        self.monitor.retire_with(Failure::Cancelled);
        self.stop.store(true, Ordering::Release);
    }
    fn progress(&self) -> u64 {
        self.progress.load(Ordering::Acquire)
    }
    #[cfg(test)]
    fn joined(&self) -> bool {
        self.handle.is_none()
    }
    fn join(&mut self, timeout: Duration) -> Result<R, ThreadError> {
        let handle = self.handle.as_ref().ok_or(ThreadError::AlreadyJoined)?;
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(WriterError::Configuration)?;
        while !handle.is_finished() {
            if Instant::now() >= deadline {
                return Err(ThreadError::Timeout);
            }
            thread::sleep(
                Duration::from_millis(1).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
        self.handle
            .take()
            .ok_or(ThreadError::AlreadyJoined)?
            .join()
            .map_err(|_| ThreadError::Thread)
    }
}
impl<R> Drop for ThreadOwner<R> {
    fn drop(&mut self) {
        self.request_stop();
    }
}
struct Guard {
    status: watch::Sender<WriterStatus>,
    monitor: QueueMonitor,
    done: bool,
}
impl Guard {
    fn check_freshness(
        &self,
        watchdog: &mut super::freshness::Watchdog,
        now: Instant,
        last: Option<Instant>,
        oldest_recovery_buffer_received_at: Option<Instant>,
    ) -> Result<(), WriterError> {
        let sample = self.monitor.snapshot(now).map_err(|error| match error {
            QueueError::Retired(cause) => WriterError::Source(cause),
            _ => WriterError::Age,
        })?;
        let queued = sample
            .and_then(|value| value.oldest_age)
            .map(|age| now.checked_sub(age).ok_or(WriterError::Age))
            .transpose()?;
        let queue_timing = match sample {
            None => super::freshness::BacklogObservation::Unknown,
            Some(_) => match queued {
                None => super::freshness::BacklogObservation::Empty,
                Some(time) => super::freshness::BacklogObservation::OldestReceivedAt(time),
            },
        };
        let evidence =
            watchdog.check(now, last, queue_timing, oldest_recovery_buffer_received_at)?;
        self.status
            .send_modify(|status| status.freshness = Some(evidence));
        Ok(())
    }

    fn fail(&self, cause: WriterError) {
        self.monitor.retire_with(match cause {
            WriterError::Age => Failure::Deadline,
            WriterError::Source(cause) => cause,
            WriterError::Exited => Failure::ChildExited,
            _ => Failure::Transport,
        });
        self.status.send_replace(WriterStatus {
            phase: WriterPhase::Stopped,
            failure: Some(cause),
            freshness: None,
        });
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        if !self.done {
            self.fail(WriterError::Exited);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::session::{Generation, QueueLimits, queue};
    use std::{num::NonZeroU64, sync::mpsc};

    fn with_monitor(run: impl FnOnce(QueueMonitor)) {
        let (sender, receiver, monitor) = queue(
            Generation::new(NonZeroU64::new(1).unwrap()),
            QueueLimits {
                messages: 1,
                retained_bytes: 4096,
                message_bytes: 4096,
            },
        )
        .unwrap();
        run(monitor);
        drop((sender, receiver));
    }

    #[test]
    fn timeout_retains_owner_then_stop_and_join_preserve_report() {
        with_monitor(|monitor| {
            let (release, wait) = mpsc::channel();
            let (mut owner, observer) = ThreadOwner::spawn(
                "writer-lifetime-test",
                monitor.clone(),
                move |mut guard, signal, progress| {
                    wait.recv_timeout(Duration::from_secs(2)).unwrap();
                    assert!(signal.load(Ordering::Acquire));
                    progress.store(7, Ordering::Release);
                    guard.fail(WriterError::Source(Failure::Cancelled));
                    guard.done = true;
                    42
                },
            )
            .unwrap();
            assert!(matches!(
                owner.join(Duration::ZERO),
                Err(ThreadError::Timeout)
            ));
            assert!(!owner.joined());
            owner.request_stop();
            assert_eq!(monitor.failure(), Some(Failure::Cancelled));
            assert_eq!(
                observer.current().failure,
                Some(WriterError::Source(Failure::Cancelled))
            );
            release.send(()).unwrap();
            assert_eq!(owner.join(Duration::from_secs(2)).unwrap(), 42);
            assert_eq!(owner.progress(), 7);
            assert!(owner.joined());
            assert!(matches!(
                owner.join(Duration::ZERO),
                Err(ThreadError::AlreadyJoined)
            ));
        });
    }

    #[test]
    fn dropping_owner_fences_source_and_signals_worker() {
        with_monitor(|monitor| {
            let (release, wait) = mpsc::channel();
            let (exited, exit) = mpsc::channel();
            let (owner, observer) = ThreadOwner::spawn(
                "writer-drop-test",
                monitor.clone(),
                move |mut guard, signal, _| {
                    wait.recv_timeout(Duration::from_secs(2)).unwrap();
                    let stopped = signal.load(Ordering::Acquire);
                    guard.fail(WriterError::Source(Failure::Cancelled));
                    guard.done = true;
                    drop(guard);
                    exited.send(stopped).unwrap();
                },
            )
            .unwrap();
            drop(owner);
            assert_eq!(monitor.failure(), Some(Failure::Cancelled));
            release.send(()).unwrap();
            assert!(exit.recv_timeout(Duration::from_secs(2)).unwrap());
            assert_eq!(observer.current().phase, WriterPhase::Stopped);
        });
    }

    #[test]
    fn unexpected_worker_exit_fences_source_and_reports_join_failure() {
        with_monitor(|monitor| {
            let (mut owner, observer) =
                ThreadOwner::<()>::spawn("writer-panic-test", monitor.clone(), |_guard, _, _| {
                    panic!("injected writer exit")
                })
                .unwrap();
            assert!(matches!(
                owner.join(Duration::from_secs(2)),
                Err(ThreadError::Thread)
            ));
            assert!(owner.joined());
            assert_eq!(monitor.failure(), Some(Failure::ChildExited));
            assert_eq!(observer.current().phase, WriterPhase::Stopped);
            assert_eq!(observer.current().failure, Some(WriterError::Exited));
        });
    }
}
