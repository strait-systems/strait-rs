use std::time::{Duration, Instant};
use strait::{
    connector::pipeline::{
        Pipeline, SetupError,
        queue::{self, Limits, ReaderConfig},
    },
    runtime::{Startup, StopToken, Worker, WorkerExit},
};

#[test]
fn second_fifo_reservation_failure_prevents_reception() {
    let mut worker = Worker::spawn(|_| {
        let budget = Limits {
            items: usize::MAX,
            retained_bytes: 2,
        };
        let readers = [1, usize::MAX - 1].map(|items| {
            ReaderConfig::new(
                1,
                Limits {
                    items,
                    retained_bytes: 1,
                },
            )
            .unwrap()
        });
        let pipeline = Pipeline::new(budget, readers.map(|config| (config, ())).into(), ())?;
        Ok(move |_: &StopToken| {
            panic!("started reception with {} readers", pipeline.queues().len())
        })
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(worker.startup_until(deadline), Startup::Exited);
    let outcome = worker
        .shutdown()
        .unwrap()
        .wait_until(deadline)
        .unwrap()
        .unwrap();
    assert_eq!(
        outcome,
        WorkerExit::InitializationFailed(SetupError::Queue {
            slot_index: 1,
            source: queue::SetupError::Allocation,
        })
    );
}
