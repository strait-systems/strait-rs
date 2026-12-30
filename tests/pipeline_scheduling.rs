//! Offline arrivals follow a fixed schedule even when the worker falls behind.
use std::{
    cell::RefCell,
    rc::Rc,
    sync::mpsc::{SyncSender, sync_channel},
    time::{Duration, Instant},
};
use strait::{
    connector::pipeline::{
        Control, DepthMessage, Phase, PhaseBudget, Pipeline, Reader, ReaderEvent, TurnBudget,
        Writer,
        queue::{DepthInput, Limits, Loss, ReaderConfig, ReaderQueue, Source},
    },
    runtime::{Startup, StopToken, Worker, WorkerExit},
};

const PERIOD: Duration = Duration::from_micros(100);
const WARMUP: usize = 1_000;
const TICKS: usize = WARMUP + 10_000;
const CAPACITY: usize = 32;
const SLOW_PAIR_INTERVAL: usize = 8;
const BURSTS: [usize; 2] = [32, 1];
type Buffers = Rc<RefCell<Vec<Vec<u8>>>>;

/// Give every message in the same burst a common arrival time independent of worker progress.
fn scheduled(start: Instant, slot: usize, index: usize) -> Instant {
    start + PERIOD * (index / BURSTS[slot]) as u32
}

/// Releases numbered messages as their scheduled arrival times pass.
struct TimedReader {
    start: Instant,
    sent: usize,
    buffers: Buffers,
}

impl Reader for TimedReader {
    type Error = &'static str;

    /// Request a wakeup for the next scheduled burst until all messages have been sent.
    fn poll_control(&mut self, source: Source) -> Result<Control<ReaderEvent>, Self::Error> {
        if self.sent == TICKS * BURSTS[source.slot_index] {
            return Ok(Control::Idle);
        }
        Ok(Control::IdleUntil(scheduled(
            self.start,
            source.slot_index,
            self.sent,
        )))
    }

    fn poll_depth(&mut self, source: Source) -> Result<Option<DepthMessage>, Self::Error> {
        let slot = source.slot_index;
        let received_at = Instant::now();
        if self.sent == TICKS * BURSTS[slot] || received_at < scheduled(self.start, slot, self.sent)
        {
            return Ok(None);
        }
        let mut payload = self.buffers.borrow_mut().pop().unwrap();
        payload[..8].copy_from_slice(&(self.sent as u64).to_le_bytes());
        self.sent += 1;
        Ok(Some(DepthMessage {
            source,
            received_at,
            payload,
        }))
    }

    fn stop_generation(&mut self, _: Source) {}
}

/// Tracks control delay and time to writer entry from scheduled arrival and actual receipt.
#[derive(Default)]
struct Samples {
    /// Count writer entries with another input still pending in this source's FIFO.
    entries_with_backlog: usize,
    control: Vec<Duration>,
    arrivals: Vec<Duration>,
    residence: Vec<Duration>,
}

/// Checks FIFO order for each source and returns the timing samples after both finish.
struct Sink {
    /// Time when simulated control work became ready during a slow update pair.
    pending_control: Option<Instant>,
    simulate_slow_pair: bool,
    start: Instant,
    buffers: [Buffers; 2],
    counts: [usize; 2],
    samples: [Samples; 2],
    done: SyncSender<[Samples; 2]>,
}

impl Writer for Sink {
    type Error = &'static str;

    fn poll_control(&mut self, _queue: &ReaderQueue) -> Result<Control<()>, Self::Error> {
        if let Some(ready) = self.pending_control.take() {
            self.samples[0].control.push(ready.elapsed());
            return Ok(Control::Ready(()));
        }
        Ok(Control::Idle)
    }

    /// Check the sequence tag, sample delays after warmup and recycle the payload to its reader.
    fn process_depth(&mut self, input: DepthInput, queue: &ReaderQueue) -> Result<(), Self::Error> {
        let now = Instant::now();
        let slot = input.source().slot_index;
        let index = self.counts[slot];
        assert_eq!(input.payload()[..8], (index as u64).to_le_bytes());
        if index >= WARMUP * BURSTS[slot] {
            self.samples[slot]
                .arrivals
                .push(now - scheduled(self.start, slot, index));
            self.samples[slot].residence.push(now - input.received_at());
        }
        // Make control ready after the first of two expensive updates. The next
        // control poll measures how long the scheduler defers that work.
        if self.simulate_slow_pair && slot == 0 && index % (SLOW_PAIR_INTERVAL * BURSTS[0]) < 2 {
            let end = now + Duration::from_micros(65);
            while Instant::now() < end {
                std::hint::spin_loop();
            }
            if index >= WARMUP * BURSTS[0] && index.is_multiple_of(BURSTS[0]) {
                assert!(self.pending_control.replace(Instant::now()).is_none());
            }
        }
        self.buffers[slot].borrow_mut().push(input.into_payload());
        if index >= WARMUP * BURSTS[slot] && queue.depth() > 0 {
            self.samples[slot].entries_with_backlog += 1;
        }
        self.counts[slot] += 1;
        if self.counts == BURSTS.map(|burst| burst * TICKS) {
            self.done
                .try_send(std::mem::take(&mut self.samples))
                .unwrap();
        }
        Ok(())
    }

    fn invalidate_source(&mut self, _: Source, _: Loss) -> Result<(), Self::Error> {
        Err("unexpected loss")
    }

    fn shutdown(&mut self) {}
}

/// Compare receive and processing limits on two burst sizes. Split scheduled
/// latency at receipt, ending at writer entry. Exclude I/O and book work.
#[test]
#[ignore = "release-only independent arrival experiment"]
fn scheduled_bursts() {
    let simulate_slow_pair = std::env::var_os("STRAIT_TEST_SLOW_PAIR").is_some();
    let record_overruns = std::env::var_os("STRAIT_TEST_NO_OVERRUNS").is_none();
    let (done, results) = sync_channel(1);
    let (report, overruns) = sync_channel(1);
    let mut worker = Worker::spawn(move |_| {
        let fixture = include_bytes!("fixtures/binance/spot/depth-128.bin");
        let buffers = [fixture.len(), 98]
            .map(|size| Rc::new(RefCell::new(vec![fixture[..size].to_vec(); CAPACITY])));
        let limits = Limits {
            items: CAPACITY,
            retained_bytes: CAPACITY * fixture.len(),
        };
        let config = ReaderConfig::new(1, limits).unwrap();
        let samples = BURSTS.map(|burst| Samples {
            entries_with_backlog: 0,
            control: Vec::with_capacity(TICKS.div_ceil(SLOW_PAIR_INTERVAL)),
            arrivals: Vec::with_capacity(burst * (TICKS - WARMUP)),
            residence: Vec::with_capacity(burst * (TICKS - WARMUP)),
        });
        let start = Instant::now() + Duration::from_millis(10);
        let readers = buffers
            .iter()
            .map(|pool| {
                (
                    config,
                    TimedReader {
                        start,
                        sent: 0,
                        buffers: Rc::clone(pool),
                    },
                )
            })
            .collect();
        let writer = Sink {
            pending_control: None,
            simulate_slow_pair,
            start,
            buffers,
            counts: [0; 2],
            samples,
            done,
        };
        let pipeline = Pipeline::new(
            Limits {
                items: 2 * limits.items,
                retained_bytes: 2 * limits.retained_bytes,
            },
            readers,
            writer,
        )
        .unwrap();
        let mut budget = TurnBudget::default();
        if let Ok(value) = std::env::var("STRAIT_TEST_BATCH") {
            let phase =
                PhaseBudget::new(value.parse().unwrap(), Duration::from_micros(50)).unwrap();
            budget = TurnBudget {
                receive: phase,
                process: phase,
            };
        }
        if let Ok(value) = std::env::var("STRAIT_TEST_PROCESS") {
            budget.process =
                PhaseBudget::new(value.parse().unwrap(), Duration::from_micros(50)).unwrap();
        }
        Ok(move |stop: &StopToken| {
            if !record_overruns {
                return pipeline.into_run_with_budget(budget)(stop);
            }
            // Include warmup and report only after the worker loop has stopped.
            let mut receive = [(0_u64, Duration::ZERO); 2];
            let mut process = [(0_u64, Duration::ZERO); 2];
            let outcome = pipeline.into_run_with_overruns(budget, |source, phase, excess| {
                let (count, maximum) = match phase {
                    Phase::Receive => &mut receive[source.slot_index],
                    Phase::Process => &mut process[source.slot_index],
                };
                *count += 1;
                *maximum = (*maximum).max(excess);
            })(stop);
            report.try_send((receive, process)).unwrap();
            outcome
        })
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    assert_eq!(worker.startup_until(deadline), Startup::Ready);
    let samples = results.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(
        worker
            .shutdown()
            .unwrap()
            .wait_until(deadline)
            .unwrap()
            .unwrap(),
        WorkerExit::Finished(Ok(()))
    );
    if record_overruns {
        let (receive, process) = overruns.try_recv().unwrap();
        println!("whole run (count, max excess) per slot: receive={receive:?} process={process:?}");
        if simulate_slow_pair {
            // Both updates take at least 65 µs and must end separate 50 µs phases.
            let slow_updates = 2 * TICKS.div_ceil(SLOW_PAIR_INTERVAL);
            assert!(process[0].0 >= slow_updates as u64);
            assert!(process[0].1 >= Duration::from_micros(15));
        }
    }
    if simulate_slow_pair {
        let measured_pairs =
            TICKS.div_ceil(SLOW_PAIR_INTERVAL) - WARMUP.div_ceil(SLOW_PAIR_INTERVAL);
        assert_eq!(samples[0].control.len(), measured_pairs);
    }
    for (slot, samples) in samples.into_iter().enumerate() {
        // Pair samples before sorting to isolate the wait before the reader ran.
        let before_receipt: Vec<_> = samples
            .arrivals
            .iter()
            .zip(&samples.residence)
            .map(|(scheduled_latency, residence)| *scheduled_latency - *residence)
            .collect();
        println!(
            "slot={slot} backlog={} n={}",
            samples.entries_with_backlog,
            samples.arrivals.len()
        );
        for (label, mut values) in [
            ("before_receipt", before_receipt),
            ("scheduled", samples.arrivals),
            ("fifo", samples.residence),
            ("control", samples.control),
        ] {
            if values.is_empty() {
                continue;
            }
            values.sort_unstable();
            let quantiles = [500, 950, 990, 999, 1000]
                .map(|rank| values[(values.len() * rank).div_ceil(1000) - 1].as_nanos());
            println!(
                "slot={slot} {label} n={} p50/95/99/99.9/max ns={quantiles:?}",
                values.len()
            );
        }
    }
}
