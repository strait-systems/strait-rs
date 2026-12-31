//! Offline arrivals follow a fixed schedule even when the worker falls behind.
use std::{
    cell::RefCell,
    rc::Rc,
    sync::mpsc::{SyncSender, sync_channel},
    time::{Duration, Instant},
};
use strait::{
    connector::pipeline::{
        Control, DepthMessage, IdleStrategy, Phase, PhaseBudget, Pipeline, Reader, ReaderEvent,
        TurnBudget, Writer,
        queue::{DepthInput, Limits, Loss, ReaderConfig, ReaderQueue, Source},
    },
    market_data::QueueEvidence,
    runtime::{Startup, StopToken, Worker, WorkerExit},
};

const PERIOD: Duration = Duration::from_micros(100);
const WARMUP: usize = 1_000;
const TICKS: usize = WARMUP + 10_000;
const CAPACITY: usize = 32;
const SLOW_PAIR_INTERVAL: usize = 8;

type Buffers = Rc<RefCell<Vec<Vec<u8>>>>;

/// Give every message in the same burst a common arrival time independent of worker progress.
fn scheduled(start: Instant, burst: usize, index: usize) -> Instant {
    start + PERIOD * (index / burst) as u32
}

/// Releases numbered messages as their scheduled arrival times pass.
struct TimedReader {
    start: Instant,
    sent: usize,
    burst: usize,
    previous_poll: Option<Instant>,
    /// The retired workload disconnects its quiet reader on the first control poll.
    disconnect_on_start: bool,
    stopped: bool,
    buffers: Buffers,
}

impl Reader for TimedReader {
    type Error = &'static str;

    /// Request a wakeup for the next scheduled burst until all messages have been sent.
    fn poll_control(&mut self, source: Source) -> Result<Control<ReaderEvent>, Self::Error> {
        if self.disconnect_on_start && !self.stopped {
            return Ok(Control::Ready(ReaderEvent::Disconnected(source)));
        }
        if self.sent == TICKS * self.burst {
            return Ok(Control::Idle);
        }
        Ok(Control::IdleUntil(scheduled(
            self.start, self.burst, self.sent,
        )))
    }

    fn poll_depth(&mut self, source: Source) -> Result<Option<DepthMessage>, Self::Error> {
        let received_at = Instant::now();
        let previous = self.previous_poll.replace(received_at);
        if self.sent == TICKS * self.burst {
            assert!(!self.stopped, "depth poll after retirement");
            return Ok(None);
        }
        let arrival = scheduled(self.start, self.burst, self.sent);
        if received_at < arrival {
            return Ok(None);
        }
        let mut payload = self.buffers.borrow_mut().pop().unwrap();
        payload[..8].copy_from_slice(&(self.sent as u64).to_le_bytes());
        // Keep gaps for continuously ready work separate from gaps spanning an idle period.
        let previous = previous.unwrap_or(received_at);
        let gap_ns = u64::try_from((received_at - previous).as_nanos()).unwrap();
        payload[8..16].copy_from_slice(&gap_ns.to_le_bytes());
        payload[16] = u8::from(previous >= arrival && self.sent > 0);
        self.sent += 1;
        Ok(Some(DepthMessage {
            source,
            received_at,
            payload,
        }))
    }

    fn stop_generation(&mut self, _: Source) {
        assert_eq!(self.previous_poll.is_none(), self.disconnect_on_start);
        self.stopped = true;
    }
}

/// Tracks control delay and time to writer entry from scheduled arrival and actual receipt.
#[derive(Default)]
struct Samples {
    ready_gap: Vec<Duration>,
    arrival_gap: Vec<Duration>,
    /// Remaining backlog at writer entry, excluding the dequeued input.
    depth: Vec<usize>,
    retained_bytes: Vec<usize>,
    oldest_age: Vec<Duration>,
    control: Vec<Duration>,
    arrivals: Vec<Duration>,
    residence: Vec<Duration>,
}

/// Check FIFO order and return samples once all active sources drain.
struct Sink<const N: usize> {
    bursts: [usize; N],
    /// Time when simulated control work became ready during a slow update pair.
    pending_control: Option<Instant>,
    simulate_slow_pair: bool,
    start: Instant,
    buffers: [Buffers; N],
    counts: [usize; N],
    samples: [Samples; N],
    done: SyncSender<([Samples; N], Duration)>,
}

impl<const N: usize> Writer for Sink<N> {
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
        if index >= WARMUP * self.bursts[slot] {
            let samples = &mut self.samples[slot];
            samples
                .arrivals
                .push(now - scheduled(self.start, self.bursts[slot], index));
            samples.residence.push(now - input.received_at());
            samples.depth.push(queue.depth());
            samples.retained_bytes.push(queue.retained_bytes());
            if let QueueEvidence::OldestReceivedAt(oldest) = queue.evidence().unwrap() {
                samples.oldest_age.push(now - oldest);
            }
            let gap = Duration::from_nanos(u64::from_le_bytes(
                input.payload()[8..16].try_into().unwrap(),
            ));
            if input.payload()[16] == 1 {
                samples.ready_gap.push(gap);
            } else {
                samples.arrival_gap.push(gap);
            }
        }
        // Make control ready after the first of two expensive updates. The next
        // control poll measures how long the scheduler defers that work.
        if self.simulate_slow_pair && slot == 0 && index % (SLOW_PAIR_INTERVAL * self.bursts[0]) < 2
        {
            // A second slow update must never start before the pending control is serviced.
            assert!(self.pending_control.is_none());
            let end = now + Duration::from_micros(65);
            while Instant::now() < end {
                std::hint::spin_loop();
            }
            if index >= WARMUP * self.bursts[0] && index.is_multiple_of(self.bursts[0]) {
                self.pending_control = Some(Instant::now());
            }
        }
        self.buffers[slot].borrow_mut().push(input.into_payload());
        self.counts[slot] += 1;
        if self.counts == self.bursts.map(|burst| burst * TICKS) {
            // Include any accumulated warmup lag and the final drain, excluding channel delivery.
            let elapsed = self.start.elapsed();
            self.done
                .try_send((self.samples.each_mut().map(std::mem::take), elapsed))
                .unwrap();
        }
        Ok(())
    }

    fn invalidate_source(&mut self, source: Source, loss: Loss) -> Result<(), Self::Error> {
        if self.bursts[source.slot_index] == 0 && loss == Loss::Disconnected {
            return Ok(());
        }
        Err("unexpected loss")
    }

    fn shutdown(&mut self) {}
}

/// Compare receive and processing limits on two burst sizes. Split scheduled
/// latency at receipt, ending at writer entry. Exclude I/O and book work.
#[test]
#[ignore = "release-only independent arrival experiment"]
fn scheduled_bursts() {
    match std::env::var("STRAIT_TEST_LOAD").as_deref() {
        Ok("mixed") => run_bursts([32, 1, 0], false),
        Ok("retired") => run_bursts([32, 1, 0], true),
        Ok("flood") => run_bursts([32, 32], false),
        Err(std::env::VarError::NotPresent) => run_bursts([32, 1], false),
        _ => panic!("expected mixed, retired or flood"),
    }
}

/// A zero burst keeps an idle reader in the rotation without scheduling arrivals.
fn run_bursts<const N: usize>(bursts: [usize; N], retire_idle: bool) {
    let strategy = match std::env::var("STRAIT_TEST_IDLE").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("park") => IdleStrategy::Park,
        Ok("poll" | "spin") => IdleStrategy::BusyPoll,
        Ok(micros) => IdleStrategy::PollThenPark {
            idle_poll_duration: Duration::from_micros(
                micros.parse().expect("expected park, poll or microseconds"),
            ),
        },
        Err(error) => panic!("{error}"),
    };
    let simulate_slow_pair = std::env::var_os("STRAIT_TEST_SLOW_PAIR").is_some();
    let record_overruns = std::env::var_os("STRAIT_TEST_NO_OVERRUNS").is_none();
    let (done, results) = sync_channel(1);
    let (report, overruns) = sync_channel(1);
    let mut worker = Worker::spawn(move |_| {
        let fixture = include_bytes!("fixtures/binance/spot/depth-128.bin");
        let buffers = bursts
            .map(|burst| if burst == 32 { fixture.len() } else { 98 })
            .map(|size| Rc::new(RefCell::new(vec![fixture[..size].to_vec(); CAPACITY])));
        let limits = Limits {
            items: CAPACITY,
            retained_bytes: CAPACITY * fixture.len(),
        };
        let config = ReaderConfig::new(1, limits).unwrap();
        let samples = bursts.map(|burst| {
            let count = burst * (TICKS - WARMUP);
            Samples {
                ready_gap: Vec::with_capacity(count),
                arrival_gap: Vec::with_capacity(count),
                depth: Vec::with_capacity(count),
                retained_bytes: Vec::with_capacity(count),
                oldest_age: Vec::with_capacity(count),
                control: Vec::with_capacity(TICKS.div_ceil(SLOW_PAIR_INTERVAL)),
                arrivals: Vec::with_capacity(count),
                residence: Vec::with_capacity(count),
            }
        });
        let start = Instant::now() + Duration::from_millis(10);
        let readers = buffers
            .iter()
            .zip(bursts)
            .map(|(pool, burst)| {
                (
                    config,
                    TimedReader {
                        start,
                        sent: 0,
                        burst,
                        previous_poll: None,
                        disconnect_on_start: retire_idle && burst == 0,
                        stopped: false,
                        buffers: Rc::clone(pool),
                    },
                )
            })
            .collect();
        let writer = Sink {
            bursts,
            pending_control: None,
            simulate_slow_pair,
            start,
            buffers,
            counts: [0; N],
            samples,
            done,
        };
        let pipeline = Pipeline::new(
            Limits {
                items: N * limits.items,
                retained_bytes: N * limits.retained_bytes,
            },
            readers,
            writer,
        )
        .unwrap()
        .with_idle_strategy(strategy);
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
            let mut receive = [(0_u64, Duration::ZERO); N];
            let mut process = [(0_u64, Duration::ZERO); N];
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
    let (samples, elapsed) = results.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(
        worker
            .shutdown()
            .unwrap()
            .wait_until(deadline)
            .unwrap()
            .unwrap(),
        WorkerExit::Finished(Ok(()))
    );
    let delivered = TICKS * bursts.iter().sum::<usize>();
    let offered_window = PERIOD * TICKS as u32;
    println!(
        "idle={strategy:?} whole run delivered={delivered} elapsed={elapsed:?} offered_msg_s={:.0} delivered_msg_s={:.0}",
        delivered as f64 / offered_window.as_secs_f64(),
        delivered as f64 / elapsed.as_secs_f64(),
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
    for (slot, mut samples) in samples.into_iter().enumerate() {
        assert_eq!(samples.arrivals.len(), bursts[slot] * (TICKS - WARMUP));
        assert_eq!(
            samples.oldest_age.len(),
            samples.depth.iter().filter(|&&depth| depth > 0).count()
        );
        if bursts[slot] == 0 {
            println!("slot={slot} idle n=0 retired={retire_idle}");
            continue;
        }
        println!(
            "slot={slot} remaining depth p50/95/99/99.9/max={:?} retained bytes={:?}",
            quantiles(&mut samples.depth),
            quantiles(&mut samples.retained_bytes)
        );
        // Pair samples before sorting to isolate the wait before the reader ran.
        let before_receipt: Vec<_> = samples
            .arrivals
            .iter()
            .zip(&samples.residence)
            .map(|(scheduled_latency, residence)| *scheduled_latency - *residence)
            .collect();
        println!(
            "slot={slot} backlog={} n={}",
            samples.oldest_age.len(),
            samples.arrivals.len()
        );
        for (label, mut values) in [
            ("before_receipt", before_receipt),
            ("scheduled", samples.arrivals),
            ("fifo", samples.residence),
            ("oldest_pending", samples.oldest_age),
            ("ready_poll_gap", samples.ready_gap),
            ("arrival_poll_gap", samples.arrival_gap),
            ("control", samples.control),
        ] {
            if values.is_empty() {
                continue;
            }
            let quantiles = quantiles(&mut values).map(|duration| duration.as_nanos());
            println!(
                "slot={slot} {label} n={} p50/95/99/99.9/max ns={quantiles:?}",
                values.len()
            );
        }
    }
}

/// Nearest-rank percentiles and maximum for a nonempty sample set.
fn quantiles<T: Ord + Copy>(values: &mut [T]) -> [T; 5] {
    values.sort_unstable();
    [500, 950, 990, 999, 1000].map(|rank| values[(values.len() * rank).div_ceil(1000) - 1])
}
