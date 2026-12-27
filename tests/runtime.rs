use std::{
    cell::RefCell,
    sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    thread,
    time::{Duration, Instant},
};

use strait::runtime::{Startup, StopToken, Worker, WorkerExit};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn park_until_stopped(stop: &StopToken) -> Result<(), &'static str> {
    while !stop.is_requested() {
        thread::park();
    }
    Ok(())
}

#[test]
fn partial_startup_preserves_both_outcomes() {
    let mut active_pipeline = Worker::spawn(|_| Ok(park_until_stopped)).unwrap();
    let startup_deadline = deadline();
    assert_eq!(
        active_pipeline.startup_until(startup_deadline),
        Startup::Ready
    );
    let mut failed_pipeline = Worker::spawn(|_| {
        Err::<fn(&StopToken) -> Result<(), &'static str>, _>("initialization failed")
    })
    .unwrap();
    assert_eq!(
        failed_pipeline.startup_until(startup_deadline),
        Startup::Exited
    );

    let shutdown_deadline = deadline();
    active_pipeline.request_stop();
    let failed = failed_pipeline
        .shutdown()
        .unwrap()
        .wait_until(shutdown_deadline)
        .unwrap();
    assert_eq!(
        failed.unwrap(),
        WorkerExit::InitializationFailed("initialization failed")
    );
    let stopped = active_pipeline
        .shutdown()
        .unwrap()
        .wait_until(shutdown_deadline)
        .unwrap();
    assert_eq!(stopped.unwrap(), WorkerExit::Finished(Ok(())));
}

#[test]
fn startup_timeout_can_cancel_before_run() {
    let mut worker = Worker::<()>::spawn(|stop| {
        while !stop.is_requested() {
            thread::park();
        }
        Ok(|_: &StopToken| panic!("run after cancellation"))
    })
    .unwrap();
    assert_eq!(worker.startup_until(Instant::now()), Startup::TimedOut);
    let outcome = worker.shutdown().unwrap().wait_until(deadline()).unwrap();
    assert_eq!(outcome.unwrap(), WorkerExit::Finished(Ok(())));
}

#[test]
fn reports_panic_before_readiness() {
    let mut worker =
        Worker::<()>::spawn::<fn(&StopToken) -> Result<(), ()>>(|_| panic!("initialization panic"))
            .unwrap();
    assert_eq!(worker.startup_until(deadline()), Startup::Exited);
    let outcome = worker.shutdown().unwrap().wait_until(deadline()).unwrap();
    assert!(outcome.is_err());
}

#[test]
fn observes_unexpected_exit_without_data() {
    let (release, wait) = mpsc::sync_channel(1);
    let mut worker = Worker::spawn(move |_| {
        // The run closure may own non-Send pipeline state created during startup.
        let owner = std::rc::Rc::new(thread::current().id());
        Ok(move |_: &StopToken| {
            assert_eq!(*owner, thread::current().id());
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Err("failed while running")
        })
    })
    .unwrap();
    assert_eq!(worker.startup_until(deadline()), Startup::Ready);
    release.send(()).unwrap();
    let exit_deadline = deadline();
    while !worker.has_exited() {
        assert!(Instant::now() < exit_deadline);
        thread::yield_now();
    }
    assert_eq!(worker.startup_until(exit_deadline), Startup::Exited);
    let outcome = worker.shutdown().unwrap().wait_until(deadline()).unwrap();
    assert_eq!(
        outcome.unwrap(),
        WorkerExit::Finished(Err("failed while running"))
    );
}

#[test]
fn join_timeout_retains_handle_through_thread_local_cleanup() {
    struct Cleanup {
        entered: SyncSender<()>,
        release: Receiver<()>,
    }

    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = self.entered.send(());
            let _ = self.release.recv_timeout(Duration::from_secs(5));
        }
    }

    thread_local! {
        static CLEANUP: RefCell<Option<Cleanup>> = const { RefCell::new(None) };
    }

    let mut peer = Worker::spawn(|_| Ok(park_until_stopped)).unwrap();
    assert_eq!(peer.startup_until(deadline()), Startup::Ready);
    let (entered, started) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let mut worker = Worker::spawn(move |_| {
        CLEANUP.set(Some(Cleanup {
            entered,
            release: resume,
        }));
        Ok(park_until_stopped)
    })
    .unwrap();
    assert_eq!(worker.startup_until(deadline()), Startup::Ready);
    worker.request_stop();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    let pending = worker.shutdown().unwrap();
    let (failure, pending) = pending.wait_until(Instant::now()).unwrap_err();
    assert_eq!(failure, RecvTimeoutError::Timeout);

    let peer_outcome = peer.shutdown().unwrap().wait_until(deadline()).unwrap();
    assert_eq!(peer_outcome.unwrap(), WorkerExit::Finished(Ok(())));
    let (failure, pending) = pending.wait_until(Instant::now()).unwrap_err();
    assert_eq!(failure, RecvTimeoutError::Timeout);
    release.send(()).unwrap();
    let outcome = pending.wait_until(deadline()).unwrap();
    assert_eq!(outcome.unwrap(), WorkerExit::Finished(Ok(())));
}
