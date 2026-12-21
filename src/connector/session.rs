//! Transport-independent, single-attempt WebSocket session foundations.
//!
//! Single-attempt transport is available; no automatic retries, book mutation, or freshness claims.
//! See the connector README for ownership and integration boundaries.

pub mod execution;
mod payload;
pub mod transport;
pub use payload::{Payload, PayloadError};
mod queue;
pub use queue::{
    InputReceiver, InputSender, QueueError, QueueLimits, QueueMonitor, QueueSnapshot, SessionInput,
    queue,
};

use std::num::NonZeroU64;
use tokio::sync::watch;

/// Assigned by the lifecycle owner; never reused for a replacement session.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Generation(NonZeroU64);

impl Generation {
    pub const fn get(self) -> u64 {
        self.0.get()
    }
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    /// Exhaustion is terminal; generation IDs never wrap.
    pub fn successor(self) -> Option<Self> {
        self.0
            .get()
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .map(Self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    QueueCount,
    QueueBytes,
    Oversized,
    ReceiverGone,
    ProducerGone,
    InvalidTime,
    CounterExhausted,
    Transport,
    Deadline,
    ChildExited,
    SupervisorGone,
    Cancelled,
    PeerClosed,
    Protocol,
    Authentication,
    RateLimited,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Dialing,
    Established,
    Subscribing,
    Active,
    Stopping,
    Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Status {
    pub generation: Generation,
    pub phase: Phase,
    /// Sticky even after shutdown completes. A non-None cause fences data delivery.
    pub failure: Option<Failure>,
}

/// Observation only. It cannot clear failure or advance lifecycle state.
pub struct StatusReceiver(watch::Receiver<Status>);

impl StatusReceiver {
    /// Closure of the sole lifecycle owner is a failure unless already stopped.
    pub fn current(&self) -> Status {
        let mut status = *self.0.borrow();
        if self.0.has_changed().is_err() && status.phase != Phase::Stopped {
            status.failure.get_or_insert(Failure::SupervisorGone);
        }
        status
    }

    /// Terminal state stays observable even when intermediate states are conflated.
    pub async fn changed(&mut self) -> Status {
        let _ = self.0.changed().await;
        self.current()
    }
}

/// One logical lifecycle owner, for one attempt. It does not spawn child tasks yet.
pub struct Lifecycle {
    status: watch::Sender<Status>,
}

impl Lifecycle {
    pub fn new(generation: Generation) -> (Self, StatusReceiver) {
        let (status, receiver) = watch::channel(Status {
            generation,
            phase: Phase::Dialing,
            failure: None,
        });
        (Self { status }, StatusReceiver(receiver))
    }

    pub fn current(&self) -> Status {
        *self.status.borrow()
    }

    /// Only normal forward edges and stop/complete-stop are allowed.
    pub fn advance(&mut self, next: Phase) -> Result<(), InvalidTransition> {
        let current = self.current();
        let allowed = matches!(
            (current.phase, next),
            (Phase::Dialing, Phase::Established)
                | (Phase::Established, Phase::Subscribing)
                | (Phase::Subscribing, Phase::Active)
                | (Phase::Stopping, Phase::Stopped)
        ) || (next == Phase::Stopping
            && !matches!(current.phase, Phase::Stopping | Phase::Stopped));
        if !allowed || (current.failure.is_some() && next != Phase::Stopped) {
            return Err(InvalidTransition);
        }
        self.status.send_replace(Status {
            phase: next,
            ..current
        });
        Ok(())
    }

    /// Fences the generation before teardown; first failure wins.
    pub fn fail(&mut self, cause: Failure) {
        let current = self.current();
        if current.phase != Phase::Stopped && current.failure.is_none() {
            self.status.send_replace(Status {
                phase: Phase::Stopping,
                failure: Some(cause),
                ..current
            });
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid session lifecycle transition")]
pub struct InvalidTransition;

#[cfg(test)]
mod tests {
    use super::*;

    fn generation() -> Generation {
        Generation::new(NonZeroU64::new(1).unwrap())
    }

    #[test]
    fn lifecycle_fences_and_preserves_first_failure() {
        let (mut owner, observer) = Lifecycle::new(generation());
        assert!(owner.advance(Phase::Active).is_err());
        for phase in [Phase::Established, Phase::Subscribing, Phase::Active] {
            owner.advance(phase).unwrap();
        }
        owner.fail(Failure::Transport);
        owner.fail(Failure::Deadline);
        assert!(owner.advance(Phase::Active).is_err());
        owner.advance(Phase::Stopped).unwrap();
        assert_eq!(observer.current().failure, Some(Failure::Transport));
        assert!(owner.advance(Phase::Dialing).is_err());
    }

    #[test]
    fn owner_loss_and_generation_exhaustion() {
        let (owner, observer) = Lifecycle::new(generation());
        drop(owner);
        assert_eq!(observer.current().failure, Some(Failure::SupervisorGone));
        assert!(
            Generation::new(NonZeroU64::new(u64::MAX).unwrap())
                .successor()
                .is_none()
        );
    }
}

/// Queue health only; neither WithinLimit nor Empty establishes feed freshness.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Backlog {
    Empty,
    WithinLimit,
    OverLimit,
    /// Sampling contended; do not interpret missing timing as healthy.
    Unknown,
}

impl QueueMonitor {
    /// Deterministic observation boundary; callers may inject monotonic times in tests.
    pub fn backlog_at(
        &self,
        now: std::time::Instant,
        max_age: std::time::Duration,
    ) -> Result<Backlog, QueueError> {
        Ok(match self.snapshot(now)? {
            None => Backlog::Unknown,
            Some(QueueSnapshot {
                oldest_age: None, ..
            }) => Backlog::Empty,
            Some(QueueSnapshot {
                oldest_age: Some(age),
                ..
            }) if age > max_age => Backlog::OverLimit,
            Some(_) => Backlog::WithinLimit,
        })
    }
}

/// Driven by the owning supervisor; no detached background task is spawned.
/// Construct inside a Tokio runtime. Missed ticks are skipped, not replayed in a burst.
pub struct QueueWatchdog {
    monitor: QueueMonitor,
    timer: tokio::time::Interval,
    max_age: std::time::Duration,
}

impl QueueWatchdog {
    pub fn new(
        monitor: QueueMonitor,
        interval: std::time::Duration,
        max_age: std::time::Duration,
    ) -> Result<Self, QueueError> {
        if interval.is_zero() || max_age.is_zero() {
            return Err(QueueError::Configuration);
        }
        let first = tokio::time::Instant::now()
            .checked_add(interval)
            .ok_or(QueueError::Configuration)?;
        let mut timer = tokio::time::interval_at(first, interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Ok(Self {
            monitor,
            timer,
            max_age,
        })
    }

    /// Failure bypasses the periodic sampling wait. OverLimit is a policy signal;
    /// it does not drop increments or automatically reconnect.
    pub async fn observe(&mut self) -> Result<Backlog, QueueError> {
        tokio::select! {
            biased;
            cause = self.monitor.wait_failure() => Err(QueueError::Retired(cause)),
            _ = self.timer.tick() => self.monitor.backlog_at(std::time::Instant::now(), self.max_age),
        }
    }
}

#[cfg(test)]
mod watchdog_tests {
    use super::*;
    use std::{
        num::NonZeroU64,
        time::{Duration, Instant},
    };

    #[tokio::test]
    async fn watchdog_observes_backlog_without_new_input_and_failure_wakes_it() {
        let generation = Generation::new(NonZeroU64::new(1).unwrap());
        let (mut tx, _rx, monitor) = queue(
            generation,
            QueueLimits {
                messages: 1,
                retained_bytes: 4,
                message_bytes: 4,
            },
        )
        .unwrap();
        let start = Instant::now();
        tx.push(SessionInput {
            generation,
            received_at: start,
            payload: vec![0; 4].into(),
        })
        .await
        .unwrap();
        assert_eq!(
            monitor
                .backlog_at(start + Duration::from_secs(1), Duration::from_secs(1))
                .unwrap(),
            Backlog::WithinLimit
        );
        assert_eq!(
            monitor
                .backlog_at(start + Duration::from_secs(2), Duration::from_secs(1))
                .unwrap(),
            Backlog::OverLimit
        );
        let mut watchdog = QueueWatchdog::new(
            monitor.clone(),
            Duration::from_millis(1),
            Duration::from_nanos(1),
        )
        .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), watchdog.observe())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, Backlog::OverLimit);
        // Queue is still full; no message was consumed or dropped by monitoring.
        assert_eq!(
            monitor.snapshot(Instant::now()).unwrap().unwrap().messages,
            1
        );
        monitor.retire();
        assert_eq!(
            watchdog.observe().await,
            Err(QueueError::Retired(Failure::Transport))
        );
    }
}
