//! Drive local operations under the runtime's cooperative stop signal.
use super::{Control, Pipeline, Reader, Writer, queue::Source};
use crate::runtime::StopToken;
use std::{
    thread,
    time::{Duration, Instant},
};

/// How the worker waits after an idle round. Busy polling can consume a full logical CPU.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum IdleStrategy {
    /// Park until notified or the earliest deadline expires.
    #[default]
    Park,
    /// Run complete pipeline rounds without parking. This does not enable kernel busy polling.
    BusyPoll,
    /// Poll for a bounded idle period before parking. Only progress renews the budget.
    PollThenPark {
        /// Measured between rounds from the first idle round. Zero behaves like parking.
        idle_poll_duration: Duration,
    },
}

/// Worker-local state for one continuous idle period, including spurious wakeups.
enum IdleWait {
    Park,
    BusyPoll,
    PollThenPark {
        idle_poll_duration: Duration,
        idle_since: Option<Instant>,
    },
}

impl From<IdleStrategy> for IdleWait {
    fn from(strategy: IdleStrategy) -> Self {
        match strategy {
            IdleStrategy::BusyPoll => Self::BusyPoll,
            IdleStrategy::PollThenPark { idle_poll_duration } if !idle_poll_duration.is_zero() => {
                Self::PollThenPark {
                    idle_poll_duration,
                    idle_since: None,
                }
            }
            IdleStrategy::Park | IdleStrategy::PollThenPark { .. } => Self::Park,
        }
    }
}

/// One scheduling decision after a complete round.
#[derive(Debug, PartialEq, Eq)]
enum WaitAction {
    Continue,
    Spin,
    Park,
    ParkFor(Duration),
}

impl IdleWait {
    /// Only progress renews the idle polling budget. Sample the clock at most once for both
    /// budget expiry and the remaining time to the earliest control deadline.
    fn after_round(&mut self, round: RoundState, now: impl FnOnce() -> Instant) -> WaitAction {
        if round.progressed {
            if let Self::PollThenPark { idle_since, .. } = self {
                *idle_since = None;
            }
            return WaitAction::Continue;
        }
        let current = match self {
            Self::BusyPoll => return WaitAction::Spin,
            Self::Park if round.deadline.is_none() => return WaitAction::Park,
            Self::Park => now(),
            Self::PollThenPark {
                idle_poll_duration,
                idle_since,
            } => {
                let current = now();
                if current.duration_since(*idle_since.get_or_insert(current)) < *idle_poll_duration
                {
                    return WaitAction::Spin;
                }
                current
            }
        };
        match round.deadline {
            None => WaitAction::Park,
            Some(deadline) if deadline > current => WaitAction::ParkFor(deadline - current),
            Some(_) => WaitAction::Continue,
        }
    }
}

/// Identifies which part of a reader visit exceeded its time limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Receive,
    Process,
}

/// Stop between complete messages at the first count or elapsed-time limit.
#[derive(Debug, Clone, Copy)]
pub struct PhaseBudget {
    messages: usize,
    duration: Duration,
}

impl PhaseBudget {
    /// Reject empty phases so ready readers and queued inputs can make progress.
    pub fn new(messages: usize, duration: Duration) -> Option<Self> {
        (messages > 0 && !duration.is_zero()).then_some(Self { messages, duration })
    }
}

/// Independent limits for receiving messages and draining the FIFO during one reader visit.
#[derive(Debug, Clone, Copy)]
pub struct TurnBudget {
    /// Limits new input. With a backlog, receive at most one message.
    pub receive: PhaseBudget,
    /// Limits delivery to the writer, even when no new input arrives.
    pub process: PhaseBudget,
}

impl Default for TurnBudget {
    fn default() -> Self {
        // Initial scheduling parameters, subject to calibration on the target workload.
        let phase = PhaseBudget {
            messages: 2,
            duration: Duration::from_micros(50),
        };
        Self {
            receive: phase,
            process: phase,
        }
    }
}

impl<R: Reader, W: Writer<Error = R::Error>> Pipeline<R, W> {
    /// Return the run closure from the worker initializer. No reception occurs
    /// until initialization succeeds. The supervisor owns outstanding joins.
    pub fn into_run(self) -> impl FnOnce(&StopToken) -> Result<(), R::Error> {
        self.into_run_with_budget(TurnBudget::default())
    }

    /// Apply independent receive and processing limits to every reader visit.
    pub fn into_run_with_budget(
        self,
        budget: TurnBudget,
    ) -> impl FnOnce(&StopToken) -> Result<(), R::Error> {
        self.into_run_with_overruns(budget, |_, _, _| {})
    }

    /// Report each completed phase that exceeded its budget, including the source
    /// generation, phase and excess time. The recorder runs on the worker thread
    /// between phases and must keep its work bounded and nonblocking.
    pub fn into_run_with_overruns(
        mut self,
        budget: TurnBudget,
        record_overrun: impl FnMut(Source, Phase, Duration),
    ) -> impl FnOnce(&StopToken) -> Result<(), R::Error> {
        move |stop| {
            // Invalidate output and stop readers before dropping recorder-owned resources.
            let mut scheduler = Scheduler::new(budget, record_overrun);
            let outcome = self.drive(stop, &mut scheduler);
            self.shutdown();
            outcome
        }
    }

    /// Run rounds until cancellation or the first reader or writer error.
    /// Park only when a whole round makes no progress.
    fn drive(
        &mut self,
        stop: &StopToken,
        scheduler: &mut Scheduler<impl FnMut(Source, Phase, Duration)>,
    ) -> Result<(), R::Error> {
        let mut idle = IdleWait::from(self.idle_strategy);
        while !stop.is_requested() {
            let round = scheduler.run_round(self, || stop.is_requested(), Instant::now)?;
            match idle.after_round(round, Instant::now) {
                WaitAction::Continue => {}
                WaitAction::Spin => std::hint::spin_loop(),
                _ if stop.is_requested() => break,
                WaitAction::Park => thread::park(),
                WaitAction::ParkFor(remaining) => thread::park_timeout(remaining),
            }
        }
        Ok(())
    }

    /// Invalidate writer output before stopping the remaining active readers.
    fn shutdown(&mut self) {
        self.writer.shutdown();
        for slot in &mut self.slots {
            slot.stop_if_active();
        }
    }
}

/// Keeps the round-robin order and per-visit limits across rounds on one worker.
struct Scheduler<Recorder> {
    /// Index to visit first on the next round. The previous last slot gets the first turn.
    first_slot: usize,
    /// Each slot starts with fresh receive and processing limits on every round.
    budget: TurnBudget,
    /// Worker-local recorder for both phases, shared across reader visits.
    record_overrun: Recorder,
}

impl<Recorder: FnMut(Source, Phase, Duration)> Scheduler<Recorder> {
    /// Start in configuration order before rotating the first slot on each round.
    fn new(budget: TurnBudget, record_overrun: Recorder) -> Self {
        Self {
            first_slot: 0,
            budget,
            record_overrun,
        }
    }

    /// Visit each slot once unless stopped or an operation fails. Check controls
    /// before reception and again before draining so disconnects take precedence.
    /// Return the progress and deadlines that determine whether the worker can park.
    fn run_round<R: Reader, W: Writer<Error = R::Error>>(
        &mut self,
        pipeline: &mut Pipeline<R, W>,
        stopped: impl Fn() -> bool,
        now: impl Fn() -> Instant,
    ) -> Result<RoundState, R::Error> {
        let mut round = RoundState::default();
        let Pipeline { slots, writer, .. } = pipeline;
        // Start with the previous last reader without moving slots or changing source IDs.
        let (prefix, suffix) = match slots.split_at_mut_checked(self.first_slot) {
            Some(parts) => parts,
            None => (&mut [][..], slots.as_mut_slice()),
        };
        self.first_slot = match prefix.len() {
            0 => suffix.len().saturating_sub(1),
            first => first - 1,
        };
        for slot in suffix.iter_mut().chain(prefix) {
            if stopped() {
                break;
            }
            // Each pair of bounded control polls is one cancellation unit.
            round.record_control_result(writer.poll_control(slot.queue())?);
            round.record_control_result(slot.poll_control(writer)?);
            if stopped() {
                break;
            }

            // A live backlog survived the previous processing budget. Leave room to catch up.
            let mut receive = self.budget.receive;
            if slot.queue().depth() > 0 {
                receive.messages = 1;
            }
            let received = match slot.receive_steps(writer) {
                Some(step) => round.run_phase(receive, &stopped, &now, step)?,
                None => PhaseResult::default(),
            };
            if let Some(excess) = received.overrun {
                (self.record_overrun)(slot.queue().source(), Phase::Receive, excess);
            }
            if !received.worked && slot.queue().depth() == 0 {
                continue;
            }
            if stopped() {
                break;
            }

            // A disconnect queued during reception must win over draining a full FIFO.
            round.record_control_result(slot.poll_control(writer)?);
            round.record_control_result(writer.poll_control(slot.queue())?);
            if !slot.can_process() {
                continue;
            }
            if stopped() {
                break;
            }
            let processed = round.run_phase(self.budget.process, &stopped, &now, || {
                slot.process_depth(writer)
            })?;
            if let Some(excess) = processed.overrun {
                (self.record_overrun)(slot.queue().source(), Phase::Process, excess);
            }
        }
        Ok(round)
    }
}

/// Outcome of one receive or processing phase for a single reader.
#[derive(Default)]
struct PhaseResult {
    /// True if any step made progress, even if the last step found no work.
    worked: bool,
    /// Time beyond the phase limit, measured after the final step returns.
    overrun: Option<Duration>,
}

/// Accumulates progress and the earliest wakeup across all slots in one round.
#[derive(Default)]
struct RoundState {
    /// Any control or data progress keeps the worker polling for another round.
    progressed: bool,
    /// Earliest requested poll time across all components, used only if the round is idle.
    deadline: Option<Instant>,
}

impl RoundState {
    /// Run complete steps until one finds no work, a limit is reached or stop is requested.
    /// Count progress toward the whole round and report any excess time for this phase.
    #[inline]
    fn run_phase<Error>(
        &mut self,
        budget: PhaseBudget,
        stopped: impl Fn() -> bool,
        now: impl Fn() -> Instant,
        mut step: impl FnMut() -> Result<bool, Error>,
    ) -> Result<PhaseResult, Error> {
        let start = now();
        let mut result = PhaseResult::default();
        for completed in 1..=budget.messages {
            let worked = step()?;
            result.worked |= worked;

            // Never interrupt an accepted update before publication.
            let elapsed = now().duration_since(start);
            if elapsed >= budget.duration {
                if elapsed > budget.duration {
                    result.overrun = Some(elapsed - budget.duration);
                }
                break;
            }
            if !worked || completed == budget.messages || stopped() {
                break;
            }
        }
        self.progressed |= result.worked;
        Ok(result)
    }

    /// Keep the worker runnable after progress and retain the earliest requested wakeup.
    #[inline]
    fn record_control_result(&mut self, result: Control<()>) {
        match result {
            Control::Ready(()) => self.progressed = true,
            Control::IdleUntil(deadline) => {
                self.deadline = Some(
                    self.deadline
                        .map_or(deadline, |current| current.min(deadline)),
                );
            }
            Control::Idle => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connector::pipeline::{
        DepthMessage,
        queue::{DepthInput, Limits, Loss, ReaderConfig, ReaderQueue, Source},
    };
    use crate::market_data::QueueEvidence;
    use std::{cell::Cell, rc::Rc};

    const TICK: Duration = Duration::from_micros(1);
    type Clock = Rc<Cell<Instant>>;

    #[test]
    fn idle_budget_expires_across_rounds_and_only_progress_renews_it() {
        let start = Instant::now();
        let mut idle = IdleWait::from(IdleStrategy::PollThenPark {
            idle_poll_duration: TICK * 2,
        });
        let round = || RoundState {
            progressed: false,
            deadline: Some(start + TICK * 3),
        };
        assert_eq!(idle.after_round(round(), || start), WaitAction::Spin);
        assert_eq!(idle.after_round(round(), || start + TICK), WaitAction::Spin);
        assert_eq!(
            idle.after_round(round(), || start + TICK * 2),
            WaitAction::ParkFor(TICK)
        );
        assert_eq!(
            idle.after_round(round(), || start + TICK * 3),
            WaitAction::Continue
        );
        assert_eq!(
            idle.after_round(RoundState::default(), || start + TICK * 4),
            WaitAction::Park
        );
        let progress = RoundState {
            progressed: true,
            deadline: None,
        };
        assert_eq!(
            idle.after_round(progress, || unreachable!()),
            WaitAction::Continue
        );
        assert_eq!(
            idle.after_round(RoundState::default(), || start + TICK * 5),
            WaitAction::Spin
        );
    }

    #[test]
    fn untimed_idle_waits_skip_the_clock_without_deadlines() {
        for (strategy, expected) in [
            (IdleStrategy::default(), WaitAction::Park),
            (IdleStrategy::BusyPoll, WaitAction::Spin),
            (
                IdleStrategy::PollThenPark {
                    idle_poll_duration: Duration::ZERO,
                },
                WaitAction::Park,
            ),
        ] {
            let mut idle = IdleWait::from(strategy);
            assert_eq!(
                idle.after_round(RoundState::default(), || unreachable!()),
                expected
            );
        }
    }

    /// Emits numbered messages with a fixed simulated receive cost.
    struct Feed {
        clock: Clock,
        cost: Duration,
        sent: u8,
        limit: u8,
    }

    impl Reader for Feed {
        type Error = ();

        /// Advance simulated time only when delivering a message so idle polls cost no ticks.
        fn poll_depth(&mut self, source: Source) -> Result<Option<DepthMessage>, ()> {
            if self.sent == self.limit {
                return Ok(None);
            }
            self.sent += 1;
            self.clock.set(self.clock.get() + self.cost);
            Ok(Some(DepthMessage {
                source,
                received_at: self.clock.get(),
                payload: vec![self.sent],
            }))
        }

        fn stop_generation(&mut self, _: Source) {}
    }

    /// Advances the shared test clock and records delivery order and queue evidence.
    struct Sink {
        clock: Clock,
        cost: Duration,
        control_cost: Duration,
        control_backlog: Vec<(Source, QueueEvidence)>,
        remaining: Vec<QueueEvidence>,
        applied: Vec<(usize, u8)>,
    }

    impl Writer for Sink {
        type Error = ();

        fn poll_control(&mut self, queue: &ReaderQueue) -> Result<Control<()>, ()> {
            self.clock.set(self.clock.get() + self.control_cost);
            self.control_backlog
                .push((queue.source(), queue.evidence().unwrap()));
            Ok(Control::Idle)
        }

        /// Charge the full simulated update cost before the scheduler checks its deadline.
        fn process_depth(&mut self, input: DepthInput, queue: &ReaderQueue) -> Result<(), ()> {
            assert_eq!(queue.source(), input.source());
            assert!(!input.belongs_to(queue.rebuild_cutoff().unwrap()));
            self.remaining.push(queue.evidence().unwrap());
            self.clock.set(self.clock.get() + self.cost);
            self.applied
                .push((input.source().slot_index, input.payload()[0]));
            Ok(())
        }

        fn invalidate_source(&mut self, _: Source, _: Loss) -> Result<(), ()> {
            Err(())
        }

        fn shutdown(&mut self) {}
    }

    /// Give each reader its own message limit and share one simulated clock with the writer.
    fn setup(limits: &[u8]) -> Pipeline<Feed, Sink> {
        let clock = Rc::new(Cell::new(Instant::now()));
        let config = ReaderConfig::new(
            1,
            Limits {
                items: 4,
                retained_bytes: 4,
            },
        )
        .unwrap();
        let readers = limits
            .iter()
            .map(|&limit| {
                (
                    config,
                    Feed {
                        clock: Rc::clone(&clock),
                        cost: TICK,
                        sent: 0,
                        limit,
                    },
                )
            })
            .collect();
        let writer = Sink {
            clock,
            cost: TICK,
            control_cost: Duration::ZERO,
            control_backlog: vec![],
            remaining: vec![],
            applied: vec![],
        };
        Pipeline::new(
            Limits {
                items: 4 * limits.len(),
                retained_bytes: 4 * limits.len(),
            },
            readers,
            writer,
        )
        .unwrap()
    }

    #[test]
    fn stop_during_control_prevents_the_next_depth_phase() {
        let budget = TurnBudget {
            receive: PhaseBudget::new(8, 10 * TICK).unwrap(),
            ..TurnBudget::default()
        };
        for (stop_after, queued) in [(TICK, 0), (6 * TICK, 4)] {
            let mut scheduler = Scheduler::new(budget, |_, _, _| {});
            let mut pipeline = setup(&[5, 1]);
            pipeline.writer.control_cost = TICK;
            let clock = Rc::clone(&pipeline.writer.clock);
            // Stop at the first control or after four receives fill the FIFO and control runs again.
            let stop_at = clock.get() + stop_after;
            scheduler
                .run_round(&mut pipeline, || clock.get() >= stop_at, || clock.get())
                .unwrap();
            assert_eq!(pipeline.slots[0].queue().depth(), queued);
            assert_eq!(
                pipeline.writer.control_backlog.len(),
                if queued == 0 { 1 } else { 2 }
            );
            assert_eq!(pipeline.slots[1].queue().depth(), 0);
            assert!(pipeline.writer.applied.is_empty());
        }
    }

    #[test]
    fn full_fifo_skips_receive_timing_but_still_drains_after_control() {
        let mut pipeline = setup(&[5]);
        let clock = Rc::clone(&pipeline.writer.clock);
        let mut scheduler = Scheduler::new(
            TurnBudget {
                receive: PhaseBudget::new(4, 10 * TICK).unwrap(),
                process: PhaseBudget::new(1, 10 * TICK).unwrap(),
            },
            |_, _, _| unreachable!(),
        );
        // End the first round with a full FIFO before processing starts.
        let filled_at = clock.get() + 4 * TICK;
        scheduler
            .run_round(&mut pipeline, || clock.get() >= filled_at, || clock.get())
            .unwrap();
        assert!(!pipeline.slots[0].queue().can_receive());

        let reads = Cell::new(0);
        pipeline.writer.control_backlog.clear();
        scheduler
            .run_round(
                &mut pipeline,
                || false,
                || {
                    reads.set(reads.get() + 1);
                    clock.get()
                },
            )
            .unwrap();
        assert_eq!(
            reads.get(),
            2,
            "only the process phase should read the clock"
        );
        assert_eq!(pipeline.writer.control_backlog.len(), 2);
        assert_eq!(pipeline.writer.applied, [(0, 1)]);
    }

    #[test]
    fn writer_observes_each_source_before_drain_and_only_pending_receipts_after_dequeue() {
        use QueueEvidence::{Empty, OldestReceivedAt};
        let mut pipeline = setup(&[2, 0]);
        let clock = Rc::clone(&pipeline.writer.clock);
        let start = clock.get();
        let active = pipeline.slots[0].queue().source();
        let idle = pipeline.slots[1].queue().source();
        Scheduler::new(TurnBudget::default(), |_, _, _| {})
            .run_round(&mut pipeline, || false, || clock.get())
            .unwrap();

        assert_eq!(
            pipeline.writer.control_backlog,
            [
                (active, Empty),
                (active, OldestReceivedAt(start + TICK)),
                (idle, Empty)
            ]
        );
        assert_eq!(
            pipeline.writer.remaining,
            [OldestReceivedAt(start + 2 * TICK), Empty]
        );
    }

    #[test]
    fn rotates_flooded_sources_and_drains_an_idle_socket_in_order() {
        let mut pipeline = setup(&[20, 3, 20, 0]);
        let clock = Rc::clone(&pipeline.writer.clock);
        let mut scheduler = Scheduler::new(
            TurnBudget {
                receive: PhaseBudget::new(3, 10 * TICK).unwrap(),
                process: PhaseBudget::new(2, 10 * TICK).unwrap(),
            },
            |_, _, _| {},
        );
        for first_slot in [0, 3, 2] {
            assert_eq!(scheduler.first_slot, first_slot);
            scheduler
                .run_round(&mut pipeline, || false, || clock.get())
                .unwrap();
        }
        assert_eq!(
            pipeline.writer.applied,
            [
                (0, 1),
                (0, 2),
                (1, 1),
                (1, 2),
                (2, 1),
                (2, 2),
                (0, 3),
                (0, 4),
                (1, 3),
                (2, 3),
                (2, 4),
                (2, 5),
                (2, 6),
                (0, 5),
                (0, 6),
            ]
        );
        assert_eq!(
            pipeline
                .queues()
                .map(|queue| queue.depth())
                .collect::<Vec<_>>(),
            [1, 0, 1, 0]
        );
    }

    #[test]
    fn independent_time_limits_yield_after_a_complete_update_then_catch_up() {
        assert!(PhaseBudget::new(0, TICK).is_none());
        assert!(PhaseBudget::new(1, Duration::ZERO).is_none());
        let mut pipeline = setup(&[10]);
        let clock = Rc::clone(&pipeline.writer.clock);
        let source = pipeline.slots[0].queue().source();
        let mut overruns = Vec::new();
        let mut scheduler = Scheduler::new(
            TurnBudget {
                receive: PhaseBudget::new(4, 2 * TICK).unwrap(),
                process: PhaseBudget::new(4, 3 * TICK).unwrap(),
            },
            |source, phase, excess| overruns.push((source, phase, excess)),
        );
        pipeline.writer.cost = 5 * TICK;
        scheduler
            .run_round(&mut pipeline, || false, || clock.get())
            .unwrap();
        assert_eq!(pipeline.writer.applied, [(0, 1)]);
        assert_eq!(pipeline.slots[0].queue().depth(), 1);

        pipeline.writer.cost = TICK;
        scheduler
            .run_round(&mut pipeline, || false, || clock.get())
            .unwrap();
        assert_eq!(pipeline.writer.applied, [(0, 1), (0, 2), (0, 3)]);
        assert_eq!(pipeline.slots[0].queue().depth(), 0);

        // The first receive phase hit its limit exactly. Only the final receive exceeds it.
        scheduler.budget.receive = PhaseBudget::new(4, TICK / 2).unwrap();
        let stop_at = clock.get() + TICK;
        scheduler
            .run_round(&mut pipeline, || clock.get() >= stop_at, || clock.get())
            .unwrap();
        assert_eq!(pipeline.slots[0].queue().depth(), 1);
        assert_eq!(pipeline.writer.applied.len(), 3);
        assert_eq!(
            overruns,
            [
                (source, Phase::Process, 2 * TICK),
                (source, Phase::Receive, TICK / 2)
            ]
        );
    }
}
