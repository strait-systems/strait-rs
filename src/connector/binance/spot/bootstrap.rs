//! Single-attempt Spot raw-depth bootstrap. No reconnect or consumer publication.
use super::{
    snapshot_session,
    writer::{self, WriterObserver, WriterPhase, WriterThread},
};
use crate::connector::session::{
    Failure, QueueMonitor,
    execution::{Placement, place_reader},
    transport,
};
use std::{
    sync::Arc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::handshake::client::Request;

/// Reuse across every Spot bootstrap and replacement in this process. Conservatively
/// counts setup reservations as stream dial attempts, including failed later setup.
pub struct Admission {
    slots: Arc<tokio::sync::Semaphore>,
    attempts: std::sync::Mutex<std::collections::VecDeque<Instant>>,
    max_attempts: usize,
    window: Duration,
    halted: std::sync::atomic::AtomicBool,
}
impl Admission {
    pub fn new(
        max_pairs: usize,
        max_attempts: usize,
        window: Duration,
    ) -> Result<Arc<Self>, Error> {
        if max_pairs == 0
            || max_pairs > tokio::sync::Semaphore::MAX_PERMITS
            || max_attempts == 0
            || window.is_zero()
            || Instant::now().checked_add(window).is_none()
        {
            return Err(Error::Configuration);
        }
        let mut attempts = std::collections::VecDeque::new();
        attempts
            .try_reserve_exact(max_attempts)
            .map_err(|_| Error::Configuration)?;
        Ok(Arc::new(Self {
            slots: Arc::new(tokio::sync::Semaphore::new(max_pairs)),
            attempts: std::sync::Mutex::new(attempts),
            max_attempts,
            window,
            halted: std::sync::atomic::AtomicBool::new(false),
        }))
    }
    pub fn halt(&self) {
        self.halted
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub fn is_halted(&self) -> bool {
        self.halted.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn retry_at(&self) -> Option<Instant> {
        let attempts = self.attempts.lock().ok()?;
        if attempts.len() >= self.max_attempts {
            attempts.front()?.checked_add(self.window)
        } else {
            None
        }
    }
    fn reserve(&self) -> Result<tokio::sync::OwnedSemaphorePermit, Error> {
        if self.is_halted() {
            return Err(Error::RateLimited);
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Admission)?;
        let mut attempts = self.attempts.lock().map_err(|_| Error::Admission)?;
        let now = Instant::now();
        while attempts.front().is_some_and(|at| {
            now.checked_duration_since(*at)
                .is_some_and(|age| age >= self.window)
        }) {
            attempts.pop_front();
        }
        if attempts.len() >= self.max_attempts {
            return Err(Error::Admission);
        }
        attempts.push_back(now);
        Ok(slot)
    }
}

pub struct Requests {
    pub depth: Request,
    pub snapshot: Request,
}
#[derive(Clone)]
pub struct Config {
    pub writer: writer::Config,
    pub recovery: writer::RecoveryLimits,
    pub depth: transport::Config,
    pub snapshot: snapshot_session::Config,
    pub placement: Placement,
    pub startup_timeout: Duration,
    pub max_session_age: Duration,
}
#[derive(Debug)]
pub struct IoReport {
    pub failure: Failure,
    pub depth: Option<transport::Report>,
    pub snapshot: Option<snapshot_session::Report>,
    pub child_exits: u32,
    /// Sequence alignment was observed before teardown, never Freshness.
    pub reached_following: bool,
}
pub struct Report {
    pub io: IoReport,
    pub writer: writer::WriterReport,
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("shared venue budget halted; manual cooldown recovery required")]
    RateLimited,
    #[error("Spot pair/dial admission exhausted; no automatic retry")]
    Admission,
    #[error("invalid Spot bootstrap configuration/request")]
    Configuration,
    #[error(transparent)]
    Writer(#[from] writer::ThreadError),
    #[error("reader thread spawn/runtime failed")]
    Runtime,
    #[error("join timed out; handles retained")]
    Timeout,
    #[error("already joined")]
    AlreadyJoined,
}
/// Setup failure may own a started writer. The caller must request stop and join it
/// before replacement. No OS handle is discarded on partial startup failure.
pub struct StartError {
    pub cause: Error,
    pub writer: Option<WriterThread>,
}
impl std::fmt::Debug for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartError")
            .field("cause", &self.cause)
            .field("writer_cleanup_pending", &self.writer.is_some())
            .finish()
    }
}
impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cause.fmt(f)
    }
}
impl std::error::Error for StartError {}
impl From<Error> for StartError {
    fn from(cause: Error) -> Self {
        Self {
            cause,
            writer: None,
        }
    }
}

pub struct Bootstrap {
    stop: watch::Sender<bool>,
    monitor: QueueMonitor,
    observer: WriterObserver,
    reader: Option<JoinHandle<IoReport>>,
    reader_report: Option<IoReport>,
    writer: WriterThread,
}
struct ExitGuard(QueueMonitor);
impl Drop for ExitGuard {
    fn drop(&mut self) {
        self.0.retire_with(Failure::ChildExited);
    }
}
impl Bootstrap {
    pub fn start(
        config: Config,
        requests: Requests,
        budget: Arc<snapshot_session::Budget>,
        admission: Arc<Admission>,
    ) -> Result<Self, StartError> {
        let symbol = &config.writer.symbol;
        if symbol.is_empty()
            || symbol.len() > config.writer.decode.max_symbol_bytes
            || !symbol
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || requests.depth.uri().path() != format!("/ws/{}@depth", symbol.to_ascii_lowercase())
            || requests.depth.uri().query().is_some()
            || (requests.depth.uri().scheme_str() == Some("wss")
                && !requests
                    .depth
                    .headers()
                    .get("X-MBX-APIKEY")
                    .is_some_and(|key| !key.is_empty()))
            || !matches!(config.depth.application, transport::ApplicationKind::Binary)
            || config.depth.max_message_bytes > config.writer.decode.max_message_bytes
            || config.startup_timeout.is_zero()
            || config.max_session_age.is_zero()
            || config.max_session_age > Duration::from_secs(24 * 3600)
            || [config.startup_timeout, config.max_session_age]
                .into_iter()
                .any(|d| Instant::now().checked_add(d).is_none())
        {
            return Err(Error::Configuration.into());
        }
        let permit = admission.reserve()?;
        let (depth, output) =
            transport::Session::new(requests.depth, config.writer.generation, config.depth)
                .map_err(|_| Error::Configuration)?;
        let depth = depth.limit_spot_pongs();
        let monitor = output.monitor;
        let (writer, observer, port) = WriterThread::start(
            config.writer,
            config.recovery,
            output.input,
            config.placement,
        )
        .map_err(Error::Writer)?;
        if budget.is_halted() || !budget.has_capacity() {
            writer.request_stop();
            return Err(StartError {
                cause: if budget.is_halted() {
                    Error::RateLimited
                } else {
                    Error::Admission
                },
                writer: Some(writer),
            });
        }
        let snapshot = match snapshot_session::Session::new(
            requests.snapshot,
            config.snapshot,
            port,
            budget,
        ) {
            Ok(session) => session,
            Err(error) => {
                writer.request_stop();
                return Err(StartError {
                    cause: match error {
                        snapshot_session::StartError::Admission => Error::Admission,
                        snapshot_session::StartError::RateLimited => Error::RateLimited,
                        _ => Error::Configuration,
                    },
                    writer: Some(writer),
                });
            }
        };
        let (stop, receiver) = watch::channel(false);
        let signal = stop.clone();
        let mut status = output.status;
        let observed = observer.clone();
        let guard = ExitGuard(monitor.clone());
        let placement = config.placement;
        let handle=thread::Builder::new().name("strait-spot-reader".into()).spawn(move || {
            let _guard=guard;
            let _permit = permit;
            let empty=||IoReport {failure:Failure::Transport,depth:None,snapshot:None,child_exits:0,reached_following:false};
            if place_reader(placement).is_err() {_guard.0.retire_with(Failure::Transport);return empty();}
            let runtime=match tokio::runtime::Builder::new_current_thread().enable_all().max_blocking_threads(2).build() {
                Ok(runtime)=>runtime,Err(_)=>{_guard.0.retire_with(Failure::Transport);return empty();}
            };
            runtime.block_on(async move {
                let monitor=_guard.0.clone();let mut tasks=tokio::task::JoinSet::new();
                enum Child {Depth(transport::Report),Snapshot(snapshot_session::Report)}
                tasks.spawn({let receiver=receiver.clone();async move {Child::Depth(depth.run(receiver).await)}});
                tasks.spawn({let mut receiver=receiver.clone();let monitor=monitor.clone();async move {
                    let ready=async {loop {
                        let current=status.current();
                        if let Some(cause)=current.failure {return Err(cause);}
                        if current.phase==crate::connector::session::Phase::Established {return Ok(());}
                        status.changed().await;
                    }};
                    let result=tokio::select! {biased;
                        _=stopped(&mut receiver)=>Err(Failure::Cancelled),
                        cause=monitor.wait_failure()=>Err(cause),
                        result=tokio::time::timeout(config.startup_timeout,ready)=>result.unwrap_or(Err(Failure::Deadline)),
                    };
                    if let Err(cause)=result {monitor.retire_with(cause);}
                    Child::Snapshot(snapshot.run(receiver).await)
                }});
                let mut report=empty();let mut observed=observed;
                let ready=async {loop {
                    let status=observed.current();
                    if status.failure.is_some(){return Err(Failure::Transport);}
                    if status.phase==WriterPhase::Following {return Ok(());}
                    observed.changed().await;
                }};
                tokio::pin!(ready);
                let startup=tokio::time::sleep(config.startup_timeout);
                let expiry=tokio::time::sleep(config.max_session_age);
                tokio::pin!(startup,expiry);
                let mut receiver=receiver;
                loop {
                    let cause=tokio::select! {biased;
                        _=stopped(&mut receiver)=>Some(Failure::Cancelled),
                        cause=monitor.wait_failure()=>Some(cause),
                        _=&mut expiry=>Some(Failure::Deadline),
                        _=&mut startup,if !report.reached_following=>Some(Failure::Deadline),
                        result=&mut ready,if !report.reached_following=>{match result {Ok(())=>{report.reached_following=true;None},Err(cause)=>Some(cause)}},
                        result=tasks.join_next()=>{
                            match result {
                                Some(Ok(Child::Depth(value)))=>{let cause=value.failure;report.depth=Some(value);Some(cause)},
                                Some(Ok(Child::Snapshot(value)))=>{let cause=value.failure;report.snapshot=Some(value);Some(cause)},
                                _=>{report.child_exits+=1;Some(Failure::ChildExited)},
                            }
                        },
                    };
                    if let Some(cause)=cause {monitor.retire_with(cause);break;}
                }
                report.failure=monitor.failure().unwrap_or(Failure::Transport);
                signal.send_replace(true);
                while let Some(result)=tasks.join_next().await {match result {
                    Ok(Child::Depth(value))=>report.depth=Some(value),
                    Ok(Child::Snapshot(value))=>report.snapshot=Some(value),
                    Err(_)=>report.child_exits+=1,
                }}
                report
            })
        });
        let reader = match handle {
            Ok(handle) => handle,
            Err(_) => {
                writer.request_stop();
                return Err(StartError {
                    cause: Error::Runtime,
                    writer: Some(writer),
                });
            }
        };
        Ok(Self {
            stop,
            monitor,
            observer,
            reader: Some(reader),
            reader_report: None,
            writer,
        })
    }
    pub(crate) fn joined(&self) -> bool {
        self.reader.is_none() && self.writer.joined()
    }
    /// Diagnostic dequeue progress only; not a publication acknowledgement.
    pub fn received(&self) -> u64 {
        self.writer.received()
    }
    pub fn status(&self) -> writer::WriterStatus {
        self.observer.current()
    }
    pub(crate) fn retire(&self, cause: Failure) {
        self.monitor.retire_with(cause);
    }
    pub fn request_stop(&self) {
        self.monitor.retire_with(Failure::Cancelled);
        self.stop.send_replace(true);
        self.writer.request_stop();
    }
    /// Management-thread only. A timeout retains both unfinished handles and any
    /// completed reader report, so joining can be retried safely.
    pub fn join(&mut self, timeout: Duration) -> Result<Report, Error> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(Error::Configuration)?;
        if self.reader_report.is_none() {
            let reader = self.reader.as_ref().ok_or(Error::AlreadyJoined)?;
            while !reader.is_finished() {
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                thread::sleep(
                    Duration::from_millis(1)
                        .min(deadline.saturating_duration_since(Instant::now())),
                );
            }
            self.reader_report = Some(
                self.reader
                    .take()
                    .ok_or(Error::AlreadyJoined)?
                    .join()
                    .unwrap_or(IoReport {
                        failure: Failure::ChildExited,
                        depth: None,
                        snapshot: None,
                        child_exits: 1,
                        reached_following: false,
                    }),
            );
        }
        let writer = match self
            .writer
            .join(deadline.saturating_duration_since(Instant::now()))
        {
            Ok(report) => report,
            Err(writer::ThreadError::Timeout) => return Err(Error::Timeout),
            Err(error) => return Err(Error::Writer(error)),
        };
        Ok(Report {
            io: self.reader_report.take().ok_or(Error::AlreadyJoined)?,
            writer,
        })
    }
}
impl Drop for Bootstrap {
    fn drop(&mut self) {
        self.request_stop();
    }
}
async fn stopped(stop: &mut watch::Receiver<bool>) {
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        if stop.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pair_slots_and_attempts_are_shared_and_not_reset_by_release() {
        let admission = Admission::new(1, 2, Duration::from_secs(60)).unwrap();
        let first = admission.reserve().unwrap();
        assert!(matches!(admission.reserve(), Err(Error::Admission)));
        drop(first);
        drop(admission.reserve().unwrap());
        assert!(matches!(admission.reserve(), Err(Error::Admission)));
        assert!(Admission::new(0, 1, Duration::from_secs(60)).is_err());
        assert!(Admission::new(1, 0, Duration::from_secs(60)).is_err());
    }
}
