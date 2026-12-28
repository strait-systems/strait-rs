//! Supervise one pipeline on a dedicated thread independently of its local FIFOs.

use super::{Placement, PlacementError, affinity};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError},
    },
    thread::{self, JoinHandle},
    time::Instant,
};

/// Stop the full pipeline. Reconnecting a reader keeps the worker alive.
/// Check between bounded scheduling phases and before idle waits.
pub struct StopToken(Arc<AtomicBool>);

impl StopToken {
    /// Check before parking and after every wakeup. Cancellation carries no data.
    pub fn is_requested(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Startup observation only. Readiness does not guarantee continued progress.
#[derive(Debug, PartialEq, Eq)]
pub enum Startup {
    Ready,
    Exited,
    TimedOut,
}

/// Returned by a joined worker. A panic is reported separately by thread::Result.
#[derive(Debug, PartialEq, Eq)]
pub enum WorkerExit<Error> {
    PlacementFailed(PlacementError),
    InitializationFailed(Error),
    Finished(Result<(), Error>),
}

/// A joined pipeline's return value or panic payload.
pub type JoinOutcome<Error> = thread::Result<WorkerExit<Error>>;

/// Sole handle for one pipeline's readers and writer on the same thread.
/// Retain through startup failure and shutdown.
/// Dropping it requests cancellation but cannot confirm thread termination.
#[must_use = "stop and join every started worker"]
#[derive(Debug)]
pub struct Worker<Error> {
    stop: Arc<AtomicBool>,
    // The pipeline thread signals the supervisor once after successful initialization.
    startup: Receiver<Placement>,
    placement: Option<Placement>,
    thread: Option<JoinHandle<WorkerExit<Error>>>,
}

impl<Error: Send + 'static> Worker<Error> {
    /// Initialize on the new thread, then run the returned closure there.
    /// Create the readers, local FIFOs and writer together in the initializer.
    /// They need not be Send. Both stages must honor cooperative stop.
    pub fn spawn<Run>(
        initialize: impl FnOnce(&StopToken) -> Result<Run, Error> + Send + 'static,
    ) -> io::Result<Self>
    where
        Run: FnOnce(&StopToken) -> Result<(), Error> + 'static,
    {
        Self::spawn_with_placement(None, initialize)
    }

    /// Require a specific logical CPU within the worker's inherited Linux affinity.
    /// Placement failure skips initialization and is reported at join.
    pub fn spawn_on_cpu<Run>(
        logical_cpu: usize,
        initialize: impl FnOnce(&StopToken) -> Result<Run, Error> + Send + 'static,
    ) -> io::Result<Self>
    where
        Run: FnOnce(&StopToken) -> Result<(), Error> + 'static,
    {
        Self::spawn_with_placement(Some(logical_cpu), initialize)
    }

    fn spawn_with_placement<Run>(
        logical_cpu: Option<usize>,
        initialize: impl FnOnce(&StopToken) -> Result<Run, Error> + Send + 'static,
    ) -> io::Result<Self>
    where
        Run: FnOnce(&StopToken) -> Result<(), Error> + 'static,
    {
        let stop = Arc::new(AtomicBool::new(false));
        let token = StopToken(Arc::clone(&stop));
        let (ready_signal, startup) = mpsc::sync_channel(1);
        let thread = thread::Builder::new().spawn(move || {
            let placement = match logical_cpu {
                None => Placement::Inherited,
                Some(cpu) => match affinity::pin(cpu) {
                    Ok(placement) => placement,
                    Err(error) => return WorkerExit::PlacementFailed(error),
                },
            };
            let run = match initialize(&token) {
                Ok(run) => run,
                Err(error) => return WorkerExit::InitializationFailed(error),
            };
            if ready_signal.send(placement).is_err() || token.is_requested() {
                return WorkerExit::Finished(Ok(()));
            }
            WorkerExit::Finished(run(&token))
        })?;
        Ok(Self {
            stop,
            startup,
            placement: None,
            thread: Some(thread),
        })
    }

    /// Startup snapshot after receiving readiness. Later OS changes are not tracked.
    pub fn placement(&self) -> Option<&Placement> {
        self.placement.as_ref()
    }

    /// Wait within a shared startup budget. A timeout leaves the handle intact.
    pub fn startup_until(&mut self, deadline: Instant) -> Startup {
        if self.placement.is_none() {
            match self
                .startup
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(placement) => self.placement = Some(placement),
                Err(RecvTimeoutError::Disconnected) => return Startup::Exited,
                Err(RecvTimeoutError::Timeout) => return Startup::TimedOut,
            }
        }
        if self.has_exited() {
            Startup::Exited
        } else {
            Startup::Ready
        }
    }

    /// Poll from the supervisor even when the data path is idle or saturated.
    /// The thread may still be running thread-local destructors.
    pub fn has_exited(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Stop the entire pipeline and start a one-shot join. On failure,
    /// retain the returned worker and retry within the supervisor's budget.
    pub fn shutdown(self) -> Result<PendingJoin<Error>, (io::Error, Self)> {
        self.shutdown_with(PendingJoin::spawn)
    }

    fn shutdown_with(
        mut self,
        start_helper: impl FnOnce(
            Receiver<JoinHandle<WorkerExit<Error>>>,
        ) -> io::Result<PendingJoin<Error>>,
    ) -> Result<PendingJoin<Error>, (io::Error, Self)> {
        self.request_stop();
        // Moving the handle into the spawn closure would detach the worker on spawn failure.
        let (handoff, handles) = mpsc::sync_channel(1);
        let pending = match start_helper(handles) {
            Ok(pending) => pending,
            Err(error) => return Err((error, self)),
        };
        if let Some(handle) = self.thread.take()
            && let Err(unsent) = handoff.send(handle)
        {
            self.thread = Some(unsent.0);
            return Err((io::Error::other("join helper exited before handoff"), self));
        }
        Ok(pending)
    }
}

impl<Error> Worker<Error> {
    /// Wake a parked worker. Other blocking operations need their own bounds.
    pub fn request_stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = &self.thread {
            worker.thread().unpark();
        }
    }
}

impl<Error> Drop for Worker<Error> {
    fn drop(&mut self) {
        if self.thread.is_some() {
            self.request_stop();
        }
    }
}

/// Exclusive claim on the pipeline's join result.
#[must_use = "retain the pending join until cleanup completes"]
#[derive(Debug)]
pub struct PendingJoin<Error>(Receiver<JoinOutcome<Error>>);

impl<Error: Send + 'static> PendingJoin<Error> {
    fn spawn(handles: Receiver<JoinHandle<WorkerExit<Error>>>) -> io::Result<Self> {
        let (completed, outcome) = mpsc::sync_channel(1);
        thread::Builder::new().spawn(move || {
            // Only join confirms that thread-local destruction has completed.
            if let Ok(handle) = handles.recv() {
                let _ = completed.send(handle.join());
            }
        })?;
        Ok(Self(outcome))
    }

    /// On timeout keep waiting with the returned handle. Disconnection leaves
    /// cleanup unconfirmed and must block replacement.
    pub fn wait_until(
        self,
        deadline: Instant,
    ) -> Result<JoinOutcome<Error>, (RecvTimeoutError, Self)> {
        self.0
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|error| (error, self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn failed_helper_start_preserves_pipeline_for_retry() {
        let mut pipeline = Worker::<()>::spawn(|_| {
            Ok(|stop: &StopToken| {
                while !stop.is_requested() {
                    thread::park();
                }
                Ok(())
            })
        })
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(pipeline.startup_until(deadline), Startup::Ready);
        let (error, pipeline) = pipeline
            .shutdown_with(|_| Err(io::ErrorKind::WouldBlock.into()))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        let outcome = pipeline.shutdown().unwrap().wait_until(deadline).unwrap();
        assert_eq!(outcome.unwrap(), WorkerExit::Finished(Ok(())));
    }
}
