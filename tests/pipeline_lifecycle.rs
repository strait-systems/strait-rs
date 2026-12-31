use std::{
    collections::VecDeque,
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread::{self, ThreadId},
    time::{Duration, Instant},
};
use strait::{
    connector::pipeline::{
        Control, DepthMessage, IdleStrategy, PhaseBudget, Pipeline, Reader, ReaderEvent,
        TurnBudget, Writer,
        queue::{DepthInput, Limits, Loss, ReaderConfig, ReaderQueue, Source},
    },
    runtime::{Startup, Worker, WorkerExit},
};

const TIMEOUT: Duration = Duration::from_secs(5);
const FIRST: Source = Source {
    slot_index: 0,
    generation: 1,
};
const PEER: Source = Source {
    slot_index: 1,
    generation: 1,
};

#[derive(Debug, PartialEq)]
enum Event {
    Invalid(Source, Loss),
    Stopped(Source),
    Applied(Source, u8),
    Idle,
    Shutdown,
    RecorderDropped,
}

/// Marks when the scheduler releases the resources captured by its recorder.
struct RecorderGuard(Log);

impl Drop for RecorderGuard {
    fn drop(&mut self) {
        self.0.record(Event::RecorderDropped);
    }
}

/// Records writer and reader events in order and checks that they run on the worker thread.
#[derive(Clone)]
struct Log {
    owner: ThreadId,
    events: SyncSender<Event>,
    invalidation_result: Result<(), &'static str>,
}

impl Log {
    fn record(&self, event: Event) {
        assert_eq!(thread::current().id(), self.owner);
        self.events.try_send(event).unwrap();
    }
}

/// The next action a scripted reader exposes to the matching control or depth poll.
enum Step {
    Depth(Source, Vec<u8>),
    Control(ReaderEvent),
    Idle,
    Fail,
}

/// Replays one reader’s control and depth events in a fixed order across reconnects.
struct Script {
    steps: VecDeque<Step>,
    log: Log,
}

impl Reader for Script {
    type Error = &'static str;

    fn poll_control(&mut self, _: Source) -> Result<Control<ReaderEvent>, Self::Error> {
        match self.steps.front() {
            Some(Step::Control(_)) => {
                let Some(Step::Control(event)) = self.steps.pop_front() else {
                    unreachable!()
                };
                Ok(Control::Ready(event))
            }
            Some(Step::Idle) => {
                self.steps.pop_front();
                self.log.record(Event::Idle);
                Ok(Control::IdleUntil(Instant::now() + TIMEOUT * 2))
            }
            _ => Ok(Control::Idle),
        }
    }

    fn poll_depth(&mut self, _: Source) -> Result<Option<DepthMessage>, Self::Error> {
        match self.steps.pop_front() {
            Some(Step::Depth(source, payload)) => Ok(Some(DepthMessage {
                source,
                received_at: Instant::now(),
                payload,
            })),
            Some(Step::Fail) => Err("reader failed"),
            Some(step) => {
                self.steps.push_front(step);
                Ok(None)
            }
            None => Ok(None),
        }
    }

    fn stop_generation(&mut self, source: Source) {
        self.log.record(Event::Stopped(source));
    }
}

impl Writer for Log {
    type Error = &'static str;

    /// Treat a zero payload tag as a writer failure before recording an applied update.
    fn process_depth(&mut self, input: DepthInput, queue: &ReaderQueue) -> Result<(), Self::Error> {
        assert_eq!(queue.source(), input.source());
        let value = input.payload()[0];
        if value == 0 {
            return Err("writer failed");
        }
        self.record(Event::Applied(input.source(), value));
        Ok(())
    }

    fn invalidate_source(&mut self, source: Source, loss: Loss) -> Result<(), Self::Error> {
        self.invalidation_result?;
        self.record(Event::Invalid(source, loss));
        Ok(())
    }

    fn shutdown(&mut self) {
        self.record(Event::Shutdown);
    }
}

/// Run two scripted readers on one worker and return their shared event stream.
fn start(
    first: impl Into<VecDeque<Step>>,
    peer: impl Into<VecDeque<Step>>,
    invalidation_result: Result<(), &'static str>,
) -> (Worker<&'static str>, Receiver<Event>) {
    start_with_strategy(first, peer, invalidation_result, IdleStrategy::default())
}

fn start_with_strategy(
    first: impl Into<VecDeque<Step>>,
    peer: impl Into<VecDeque<Step>>,
    invalidation_result: Result<(), &'static str>,
    strategy: IdleStrategy,
) -> (Worker<&'static str>, Receiver<Event>) {
    let (events, receiver) = sync_channel(24);
    let scripts = [first.into(), peer.into()];
    let worker = Worker::spawn(move |_| {
        let log = Log {
            owner: thread::current().id(),
            events,
            invalidation_result,
        };
        let share = Limits {
            items: 2,
            retained_bytes: 2,
        };
        let config = ReaderConfig::new(1, share).unwrap();
        let readers = scripts
            .into_iter()
            .map(|steps| {
                (
                    config,
                    Script {
                        steps,
                        log: log.clone(),
                    },
                )
            })
            .collect();
        let recorder = RecorderGuard(log.clone());
        let pipeline = Pipeline::new(
            Limits {
                items: 4,
                retained_bytes: 4,
            },
            readers,
            log,
        )
        .unwrap()
        .with_idle_strategy(strategy);
        // Keep scripted event ordering independent of short OS preemptions.
        let phase = PhaseBudget::new(2, TIMEOUT).unwrap();
        let budget = TurnBudget {
            receive: phase,
            process: phase,
        };
        Ok(pipeline.into_run_with_overruns(budget, move |_, _, _| {
            let _keep_alive = &recorder;
        }))
    })
    .unwrap();
    (worker, receiver)
}

#[test]
fn overflow_and_disconnect_retire_only_the_affected_generation() {
    use ReaderEvent::{Disconnected, Reconnect};
    use Step::{Control, Depth, Idle};
    let second = Source {
        generation: 2,
        ..FIRST
    };
    let third = Source {
        generation: 3,
        ..FIRST
    };
    let (mut worker, events) = start(
        [
            Control(Reconnect {
                retired: FIRST,
                generation: 2,
            }),
            Depth(FIRST, vec![2]),
            // Space remains, but this complete message exceeds the remaining byte share.
            Depth(FIRST, vec![3, 4]),
            Control(Disconnected(FIRST)),
            Control(Reconnect {
                retired: FIRST,
                generation: 1,
            }),
            Control(Reconnect {
                retired: FIRST,
                generation: 2,
            }),
            Depth(FIRST, vec![5]),
            Control(Disconnected(FIRST)),
            Depth(PEER, vec![9]),
            Depth(second, vec![6]),
            Idle,
            Control(Disconnected(second)),
            Control(Reconnect {
                retired: FIRST,
                generation: 4,
            }),
            Control(Reconnect {
                retired: second,
                generation: 3,
            }),
            Depth(third, vec![7]),
            Idle,
        ],
        [Depth(PEER, vec![1])],
        Ok(()),
    );
    let deadline = Instant::now() + TIMEOUT;
    assert_eq!(worker.startup_until(deadline), Startup::Ready);
    for expected in [
        Event::Invalid(FIRST, Loss::ByteLimit),
        Event::Stopped(FIRST),
        Event::Applied(PEER, 1),
        Event::Idle,
        Event::Applied(second, 6),
        Event::Invalid(second, Loss::Disconnected),
        Event::Stopped(second),
        Event::Idle,
        Event::Applied(third, 7),
    ] {
        assert_eq!(
            events
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap(),
            expected
        );
    }
    let exit = worker
        .shutdown()
        .unwrap()
        .wait_until(deadline)
        .unwrap()
        .unwrap();
    assert_eq!(exit, WorkerExit::Finished(Ok(())));
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        [
            Event::Shutdown,
            Event::Stopped(third),
            Event::Stopped(PEER),
            Event::RecorderDropped
        ]
    );
}

#[test]
fn control_retires_a_full_queue_while_a_full_peer_drains() {
    use Step::{Control, Depth};
    let (worker, events) = start(
        [
            Depth(FIRST, vec![1, 2]),
            Control(ReaderEvent::Disconnected(FIRST)),
        ],
        [Depth(PEER, vec![3, 4])],
        Ok(()),
    );
    for expected in [
        Event::Invalid(FIRST, Loss::Disconnected),
        Event::Stopped(FIRST),
        Event::Applied(PEER, 3),
    ] {
        assert_eq!(events.recv_timeout(TIMEOUT).unwrap(), expected);
    }
    assert_eq!(
        worker
            .shutdown()
            .unwrap()
            .wait_until(Instant::now() + TIMEOUT)
            .unwrap()
            .unwrap(),
        WorkerExit::Finished(Ok(()))
    );
}

#[test]
fn reader_or_writer_failure_stops_before_processing_peer_input() {
    use Step::{Depth, Fail};
    for (steps, invalidation_result, failure) in [
        (vec![Depth(FIRST, vec![0])], Ok(()), "writer failed"),
        (vec![Depth(FIRST, vec![1]), Fail], Ok(()), "reader failed"),
        // A byte overflow blocks delivery before invalidation can fail.
        (
            vec![Depth(FIRST, vec![1, 2, 3])],
            Err("invalidation failed"),
            "invalidation failed",
        ),
    ] {
        let (worker, events) = start(steps, [Depth(PEER, vec![1])], invalidation_result);
        assert_eq!(events.recv_timeout(TIMEOUT).unwrap(), Event::Shutdown);
        let exit = worker
            .shutdown()
            .unwrap()
            .wait_until(Instant::now() + TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(exit, WorkerExit::Finished(Err(failure)));
        assert_eq!(
            events.try_iter().collect::<Vec<_>>(),
            [
                Event::Stopped(FIRST),
                Event::Stopped(PEER),
                Event::RecorderDropped
            ]
        );
    }
}

#[test]
fn idle_polling_continues_without_a_wakeup_or_near_deadline() {
    for strategy in [
        IdleStrategy::BusyPoll,
        IdleStrategy::PollThenPark {
            idle_poll_duration: TIMEOUT,
        },
    ] {
        // Only one slot emits events. Its first deadline is beyond the test timeout.
        let (worker, receiver) =
            start_with_strategy([Step::Idle, Step::Idle], [], Ok(()), strategy);
        let first = receiver.recv_timeout(TIMEOUT);
        let second = receiver.recv_timeout(TIMEOUT);
        let exit = worker
            .shutdown()
            .unwrap()
            .wait_until(Instant::now() + TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(exit, WorkerExit::Finished(Ok(())));
        assert_eq!(first, Ok(Event::Idle));
        assert_eq!(second, Ok(Event::Idle), "{strategy:?}");
    }
}

#[test]
fn writer_deadline_wakes_an_idle_pipeline_before_the_reader_deadline() {
    for strategy in [
        IdleStrategy::Park,
        IdleStrategy::BusyPoll,
        IdleStrategy::PollThenPark {
            idle_poll_duration: Duration::from_micros(20),
        },
    ] {
        check_writer_deadline(strategy);
    }
}

/// Verify deadline service without depth arrivals and shutdown during idle polling.
fn check_writer_deadline(strategy: IdleStrategy) {
    /// Requests a writer wakeup while the reader is idle and signals when the deadline fires.
    struct Timer {
        deadline: Instant,
        events: SyncSender<()>,
        fired: bool,
    }

    impl Writer for Timer {
        type Error = &'static str;

        fn poll_control(&mut self, queue: &ReaderQueue) -> Result<Control<()>, Self::Error> {
            if self.fired {
                return Ok(Control::Idle);
            }
            if Instant::now() < self.deadline {
                return Ok(Control::IdleUntil(self.deadline));
            }
            assert_eq!(queue.source(), FIRST);
            assert_eq!(
                queue.evidence(),
                Ok(strait::market_data::QueueEvidence::Empty)
            );
            self.fired = true;
            self.events.try_send(()).unwrap();
            Ok(Control::Ready(()))
        }

        fn process_depth(&mut self, _: DepthInput, _: &ReaderQueue) -> Result<(), Self::Error> {
            Err("unexpected depth")
        }

        fn invalidate_source(&mut self, _: Source, _: Loss) -> Result<(), Self::Error> {
            Err("unexpected loss")
        }

        fn shutdown(&mut self) {}
    }

    let (events, fired) = sync_channel(1);
    let (reader_events, reader_log) = sync_channel(2);
    let worker = Worker::spawn(move |_| {
        let limits = Limits {
            items: 1,
            retained_bytes: 1,
        };
        let config = ReaderConfig::new(1, limits).unwrap();
        let reader = Script {
            steps: [Step::Idle].into(),
            log: Log {
                owner: thread::current().id(),
                events: reader_events,
                invalidation_result: Ok(()),
            },
        };
        let writer = Timer {
            deadline: Instant::now() + Duration::from_millis(10),
            events,
            fired: false,
        };
        Ok(Pipeline::new(limits, vec![(config, reader)], writer)
            .unwrap()
            .with_idle_strategy(strategy)
            .into_run())
    })
    .unwrap();
    assert_eq!(reader_log.recv_timeout(TIMEOUT).unwrap(), Event::Idle);
    fired.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        worker
            .shutdown()
            .unwrap()
            .wait_until(Instant::now() + TIMEOUT)
            .unwrap()
            .unwrap(),
        WorkerExit::Finished(Ok(()))
    );
}
