//! Local monotonic freshness policy. No exchange-age guarantee or book publication.
use std::time::{Duration, Instant};

/// Local freshness policy: soft data-age thresholds, hard recovery deadlines,
/// and watchdog/evidence timing. All timestamps use the local monotonic clock.
///
/// Required relationships: `backlog_age < Config::max_update_age`,
/// `inactivity < inactivity_timeout`, and `check_interval <= observation_timeout`.
/// Watchdog deadlines are detected when sampled, not by exact-deadline timers.
/// The hard input-age limit may invalidate an update before catch-up times out.
#[derive(Clone, Copy, Debug)]
pub struct FreshnessLimits {
    /// Maximum age of the oldest unprocessed update in the queue or recovery buffer,
    /// measured from its local receive time. Exceeding it marks freshness Stale.
    /// Unlike `inactivity`, this checks pending work; no pending input means no backlog.
    pub backlog_age: Duration,
    /// Soft inactivity threshold: marks freshness Stale without invalidating the writer.
    /// Measured from the local receive time of the last successfully applied update,
    /// not its application time. Later progress may restore freshness.
    /// Unlike `backlog_age`, this checks applied-data progress and can expire even
    /// when the queue and recovery buffer are empty because no new updates arrive.
    pub inactivity: Duration,
    /// Maximum age of `checked_at` evidence accepted by an observer at use time.
    /// Expiry marks freshness Stale even if the evidence previously said Fresh;
    /// this detects stopped watchdog progress, rather than old market data.
    pub observation_timeout: Duration,
    /// Maximum continuous catch-up period after the watchdog first observes
    /// backlog exceeding `backlog_age`. Confirmed recovery clears the timer;
    /// unknown queue timing does not. Expiry invalidates the writer even if
    /// updates are still being applied. This is not an individual message age.
    pub catch_up_timeout: Duration,
    /// Hard inactivity threshold, greater than `inactivity`: the watchdog fails the
    /// writer so outer supervision can recover; it does not reconnect by itself.
    /// Uses the same receive-time anchor as `inactivity`, or watchdog startup time
    /// before any update has been applied. This is not a connection-attempt timeout.
    pub inactivity_timeout: Duration,
    /// Writer watchdog sampling period, independent of depth arrivals.
    pub check_interval: Duration,
}
impl FreshnessLimits {
    pub(crate) fn valid(&self, now: Instant, hard_update_age: Duration) -> bool {
        let durations = [
            self.backlog_age,
            self.inactivity,
            self.catch_up_timeout,
            self.inactivity_timeout,
            self.check_interval,
            self.observation_timeout,
        ];
        durations
            .iter()
            .all(|d| !d.is_zero() && now.checked_add(*d).is_some())
            && self.backlog_age < hard_update_age
            && self.inactivity_timeout > self.inactivity
            && self.observation_timeout >= self.check_interval
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Freshness {
    Unknown,
    Fresh,
    Stale,
}
/// Reason freshness is Unknown or Stale.
/// This describes freshness status; hard watchdog failures use WriterError.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreshnessReason {
    /// Unknown: the writer is not following synchronized depth updates.
    Syncing,
    /// Unknown: required receive-time information is unavailable.
    MissingTiming,
    /// Stale: the writer has been invalidated.
    Invalid,
    /// Unknown: the consumer use time precedes the evidence check time.
    Clock,
    /// Stale: the freshness evidence exceeded its observation timeout.
    Watchdog,
    /// Stale: the oldest pending update exceeded the soft backlog-age limit.
    Backlog,
    /// Stale: the last applied update's receive time exceeded the soft inactivity limit.
    Inactivity,
}
/// Immutable use-time lease. Thresholds are resolved once by the producer.
/// Expiry is strict (`now > deadline`); an old sample never recovers by itself.
#[derive(Clone, Copy, Debug)]
pub struct FreshnessEvidence {
    /// Local monotonic check time; an earlier use time yields Unknown / Clock.
    pub checked_at: Instant,
    /// Timing evidence used by at() to determine freshness at use time.
    assessment: FreshnessAssessment,
}

/// Timing evidence, rather than a precomputed freshness status.
#[derive(Clone, Copy, Debug)]
enum FreshnessAssessment {
    /// Incomplete timing evidence; the observation deadline still applies.
    MissingTiming { observation_deadline: Instant },
    /// Complete timing; the earliest deadline determines use-time freshness.
    ValidTiming { deadline: FreshnessDeadline },
}

/// A validity deadline paired with the condition that expires it.
#[derive(Clone, Copy, Debug)]
struct FreshnessDeadline {
    until: Instant,
    cause: ExpiryCause,
}

/// Only these conditions can expire a freshness deadline.
#[derive(Clone, Copy, Debug)]
enum ExpiryCause {
    Watchdog,
    Backlog,
    Inactivity,
}
impl ExpiryCause {
    fn reason(self) -> FreshnessReason {
        match self {
            Self::Watchdog => FreshnessReason::Watchdog,
            Self::Backlog => FreshnessReason::Backlog,
            Self::Inactivity => FreshnessReason::Inactivity,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FreshnessStatus {
    pub state: Freshness,
    pub reason: Option<FreshnessReason>,
}
/// Observation of depth updates waiting to be processed by the writer.
/// Backlog includes all pending updates; it does not imply they exceeded an age limit.
/// The watchdog uses the oldest local receive time to detect over-age backlog,
/// including updates in the input queue and, after merging, the recovery buffer.
///
/// `Unknown` means missing evidence, whereas `Empty` confirms no pending work.
/// Keeping them distinct prevents a failed observation from being treated as an
/// empty queue and incorrectly establishing freshness or clearing a backlog episode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BacklogObservation {
    /// No consistent timing observation was available. Pending updates may exist;
    /// this observation cannot establish freshness or confirm backlog recovery.
    Unknown,
    /// A consistent observation confirmed no pending updates in the observed storage.
    /// This rules out backlog there, but inactivity can still make the data stale.
    Empty,
    /// Earliest local monotonic receive time among the observed pending updates.
    /// Its age (`now - received_at`) is compared with `FreshnessLimits::backlog_age`;
    /// this is neither exchange event time nor the last applied update's time.
    OldestReceivedAt(Instant),
}
impl BacklogObservation {
    /// Extract a known oldest receive time. `None` alone does not distinguish
    /// missing evidence from confirmed emptiness; callers must retain that distinction.
    fn oldest(self) -> Option<Instant> {
        match self {
            Self::OldestReceivedAt(time) => Some(time),
            Self::Unknown | Self::Empty => None,
        }
    }
    /// Merge an input-queue observation with the recovery buffer's oldest receive time.
    /// `oldest_recovery_buffer_received_at == None` means the writer-owned recovery buffer has no pending updates.
    /// When both contain updates, the earlier receive time determines backlog age.
    /// Unknown queue timing remains Unknown: a known buffer time cannot establish
    /// the oldest update across both stores. The watchdog separately checks known
    /// buffered work for backlog timeout even when this merged evidence is Unknown.
    fn merge_recovery_buffer(self, oldest_recovery_buffer_received_at: Option<Instant>) -> Self {
        match (self, oldest_recovery_buffer_received_at) {
            (Self::Unknown, _) => Self::Unknown,
            (Self::Empty, None) => Self::Empty,
            (Self::Empty, Some(time)) => Self::OldestReceivedAt(time),
            (Self::OldestReceivedAt(time), None) => Self::OldestReceivedAt(time),
            (Self::OldestReceivedAt(time), Some(recovery_received_at)) => {
                Self::OldestReceivedAt(time.min(recovery_received_at))
            }
        }
    }
}

impl FreshnessLimits {
    /// Resolve local receive-time anchors into a bounded validity deadline.
    /// Missing timing yields Unknown evidence.
    /// Returns WriterError::Age for future anchors or deadline overflow.
    pub fn evidence(
        &self,
        checked_at: Instant,
        last_applied_received_at: Option<Instant>,
        backlog_observation: BacklogObservation,
    ) -> Result<FreshnessEvidence, super::WriterError> {
        let oldest_pending_received_at = backlog_observation.oldest();
        let evidence = |assessment| FreshnessEvidence {
            checked_at,
            assessment,
        };
        let observation_deadline = checked_at
            .checked_add(self.observation_timeout)
            .ok_or(super::WriterError::Age)?;
        if last_applied_received_at.is_some_and(|time| time > checked_at)
            || oldest_pending_received_at.is_some_and(|time| time > checked_at)
        {
            return Err(super::WriterError::Age);
        }
        if backlog_observation == BacklogObservation::Unknown || last_applied_received_at.is_none()
        {
            return Ok(evidence(FreshnessAssessment::MissingTiming {
                observation_deadline,
            }));
        }
        let mut deadline = FreshnessDeadline {
            until: observation_deadline,
            cause: ExpiryCause::Watchdog,
        };
        let last_applied_received_at = last_applied_received_at.unwrap();
        // Equal deadlines retain priority: watchdog, then backlog, then inactivity.
        for (anchor, age, cause) in [
            (
                oldest_pending_received_at,
                self.backlog_age,
                ExpiryCause::Backlog,
            ),
            (
                Some(last_applied_received_at),
                self.inactivity,
                ExpiryCause::Inactivity,
            ),
        ] {
            if let Some(anchor) = anchor {
                let until = anchor.checked_add(age).ok_or(super::WriterError::Age)?;
                if until < deadline.until {
                    deadline = FreshnessDeadline { until, cause };
                }
            }
        }
        Ok(evidence(FreshnessAssessment::ValidTiming { deadline }))
    }
}

impl FreshnessEvidence {
    /// Evaluate this evidence at the local monotonic use time `used_at`.
    ///
    /// `is_following` means sequence synchronization is complete; it does not
    /// establish freshness. `is_invalid` indicates failure or stopped operation
    /// and takes priority even when `is_following` is true.
    /// A use time before `checked_at` yields Unknown / Clock unless invalid or
    /// syncing status has already determined the result.
    pub fn at(self, used_at: Instant, is_following: bool, is_invalid: bool) -> FreshnessStatus {
        let result = |state, reason| FreshnessStatus {
            state,
            reason: Some(reason),
        };
        if is_invalid {
            return result(Freshness::Stale, FreshnessReason::Invalid);
        }
        if !is_following {
            return result(Freshness::Unknown, FreshnessReason::Syncing);
        }
        if used_at < self.checked_at {
            return result(Freshness::Unknown, FreshnessReason::Clock);
        }
        let (deadline, unexpired) = match self.assessment {
            FreshnessAssessment::MissingTiming {
                observation_deadline,
            } => (
                FreshnessDeadline {
                    until: observation_deadline,
                    cause: ExpiryCause::Watchdog,
                },
                result(Freshness::Unknown, FreshnessReason::MissingTiming),
            ),
            FreshnessAssessment::ValidTiming { deadline } => (
                deadline,
                FreshnessStatus {
                    state: Freshness::Fresh,
                    reason: None,
                },
            ),
        };
        // Expiry is strict; an expired sample never recovers by itself.
        if used_at > deadline.until {
            return result(Freshness::Stale, deadline.cause.reason());
        }
        unexpired
    }
}
/// Writer-local watchdog. Sampling and publication have bounded work and no heap growth.
pub(crate) struct Watchdog {
    /// Fixed freshness policy: sampling interval, recovery deadlines, and evidence limits.
    limits: FreshnessLimits,
    /// Startup anchor for `inactivity_timeout` until the first update is applied.
    /// Set at construction and never advanced.
    started: Instant,
    /// Last check time; None makes the first check immediately due.
    /// Updated by `check`, used for sampling cadence and clock-regression detection.
    checked: Option<Instant>,
    /// First detection time of the current over-age backlog episode.
    /// Kept while backlog persists or timing is unknown; cleared on confirmed recovery.
    /// Its elapsed age is compared with `catch_up_timeout`.
    backlog_since: Option<Instant>,
}
impl Watchdog {
    pub fn new(limits: FreshnessLimits, started: Instant) -> Self {
        Self {
            limits,
            started,
            checked: None,
            backlog_since: None,
        }
    }
    pub fn due(&self, now: Instant) -> bool {
        self.checked.is_none_or(|last| {
            now.checked_duration_since(last)
                .is_none_or(|age| age >= self.limits.check_interval)
        })
    }
    pub fn check(
        &mut self,
        now: Instant,
        last_applied_received_at: Option<Instant>,
        queue_backlog: BacklogObservation,
        oldest_recovery_buffer_received_at: Option<Instant>,
    ) -> Result<FreshnessEvidence, super::WriterError> {
        if now < self.started
            || self
                .checked
                .is_some_and(|previous_check| now < previous_check)
        {
            return Err(super::WriterError::Age);
        }
        self.checked = Some(now);
        let anchor = last_applied_received_at.unwrap_or(self.started);
        if now
            .checked_duration_since(anchor)
            .is_none_or(|age| age > self.limits.inactivity_timeout)
        {
            return Err(super::WriterError::Age);
        }
        // Buffered work remains observable even when queue sampling is unknown.
        let oldest_pending_received_at =
            match (queue_backlog.oldest(), oldest_recovery_buffer_received_at) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        let stale = match oldest_pending_received_at {
            Some(oldest_pending_received_at) => {
                now.checked_duration_since(oldest_pending_received_at)
                    .ok_or(super::WriterError::Age)?
                    > self.limits.backlog_age
            }
            None => false,
        };
        if stale {
            self.backlog_since.get_or_insert(now);
        } else if queue_backlog != BacklogObservation::Unknown {
            self.backlog_since = None;
        }
        if self
            .backlog_since
            .is_some_and(|since| now.duration_since(since) > self.limits.catch_up_timeout)
        {
            return Err(super::WriterError::Age);
        }
        self.limits.evidence(
            now,
            last_applied_received_at,
            queue_backlog.merge_recovery_buffer(oldest_recovery_buffer_received_at),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn limits() -> FreshnessLimits {
        FreshnessLimits {
            backlog_age: Duration::from_millis(10),
            inactivity: Duration::from_millis(20),
            observation_timeout: Duration::from_millis(5),
            catch_up_timeout: Duration::from_millis(30),
            inactivity_timeout: Duration::from_millis(100),
            check_interval: Duration::from_millis(1),
        }
    }
    #[test]
    fn use_time_age_unknown_clock_and_failure() {
        let now = Instant::now();
        let e = limits()
            .evidence(
                now,
                Some(now - Duration::from_millis(18)),
                BacklogObservation::Empty,
            )
            .unwrap();
        assert_eq!(e.at(now, true, false).state, Freshness::Fresh);
        assert_eq!(
            e.at(now + Duration::from_millis(3), true, false).reason,
            Some(FreshnessReason::Inactivity)
        );
        assert_eq!(
            e.at(now + Duration::from_millis(6), true, false).reason,
            Some(FreshnessReason::Inactivity)
        );
        assert_eq!(
            e.at(now - Duration::from_nanos(1), true, false).reason,
            Some(FreshnessReason::Clock)
        );
        assert_eq!(e.at(now, true, true).reason, Some(FreshnessReason::Invalid));
        assert_eq!(e.at(now, false, false).state, Freshness::Unknown);
        assert_eq!(
            limits()
                .evidence(now, Some(now), BacklogObservation::Unknown)
                .unwrap()
                .at(now, true, false)
                .state,
            Freshness::Unknown
        );
        assert_eq!(
            limits()
                .evidence(now, None, BacklogObservation::Empty)
                .unwrap()
                .at(now, true, false)
                .state,
            Freshness::Unknown
        );
    }
    #[test]
    fn lease_deadlines_boundaries_and_unknown_inputs() {
        let now = Instant::now();
        let mut config = limits();
        config.observation_timeout = Duration::from_millis(50);
        // Backlog expires before inactivity; the exact deadline is still usable.
        let evidence = config
            .evidence(now, Some(now), BacklogObservation::OldestReceivedAt(now))
            .unwrap();
        assert_eq!(
            evidence.at(now + config.backlog_age, true, false).state,
            Freshness::Fresh
        );
        assert_eq!(
            evidence
                .at(
                    now + config.backlog_age + Duration::from_nanos(1),
                    true,
                    false
                )
                .reason,
            Some(FreshnessReason::Backlog)
        );
        // A stale sample cannot restore freshness without a new sample.
        assert_eq!(
            evidence
                .at(now + Duration::from_secs(1), true, false)
                .reason,
            Some(FreshnessReason::Backlog)
        );
        let fresh = limits()
            .evidence(now, Some(now), BacklogObservation::Empty)
            .unwrap();
        assert_eq!(
            fresh.at(now + Duration::from_millis(6), true, false).reason,
            Some(FreshnessReason::Watchdog)
        );
        let unknown = limits()
            .evidence(now, Some(now), BacklogObservation::Unknown)
            .unwrap();
        assert_eq!(unknown.at(now, true, false).state, Freshness::Unknown);
        assert_eq!(
            unknown
                .at(now + Duration::from_millis(6), true, false)
                .reason,
            Some(FreshnessReason::Watchdog)
        );
    }

    #[test]
    fn producer_clock_errors_fail_without_evidence() {
        let now = Instant::now();
        let future = now + Duration::from_nanos(1);
        for pending in [
            BacklogObservation::Unknown,
            BacklogObservation::Empty,
            BacklogObservation::OldestReceivedAt(now),
        ] {
            assert!(matches!(
                limits().evidence(now, Some(future), pending),
                Err(super::super::WriterError::Age)
            ));
        }
        assert!(matches!(
            limits().evidence(now, None, BacklogObservation::OldestReceivedAt(future)),
            Err(super::super::WriterError::Age)
        ));
        for field in 0..3 {
            let mut config = limits();
            match field {
                0 => config.observation_timeout = Duration::MAX,
                1 => config.backlog_age = Duration::MAX,
                _ => config.inactivity = Duration::MAX,
            }
            assert!(matches!(
                config.evidence(now, Some(now), BacklogObservation::OldestReceivedAt(now)),
                Err(super::super::WriterError::Age)
            ));
            let mut watchdog = Watchdog::new(config, now);
            assert!(matches!(
                watchdog.check(
                    now,
                    Some(now),
                    BacklogObservation::OldestReceivedAt(now),
                    None
                ),
                Err(super::super::WriterError::Age)
            ));
        }
    }

    #[test]
    fn backlog_catches_up_without_invalidating_then_persistent_backlog_expires() {
        let start = Instant::now();
        let mut w = Watchdog::new(limits(), start);
        let at = |n| start + Duration::from_millis(n);
        let e = w
            .check(
                at(11),
                Some(at(10)),
                BacklogObservation::OldestReceivedAt(start),
                None,
            )
            .unwrap();
        assert_eq!(
            e.at(at(11), true, false).reason,
            Some(FreshnessReason::Backlog)
        );
        let e = w
            .check(at(20), Some(at(20)), BacklogObservation::Empty, None)
            .unwrap();
        assert_eq!(e.at(at(20), true, false).state, Freshness::Fresh);
        w.check(
            at(30),
            Some(at(30)),
            BacklogObservation::OldestReceivedAt(start),
            None,
        )
        .unwrap();
        // An unstable queue observation must not reset a known stale episode.
        w.check(at(45), Some(at(45)), BacklogObservation::Unknown, None)
            .unwrap();
        assert_eq!(
            w.check(
                at(61),
                Some(at(61)),
                BacklogObservation::OldestReceivedAt(start),
                None
            )
            .unwrap_err(),
            super::super::WriterError::Age
        );
    }
    #[test]
    fn unknown_queue_preserves_buffered_backlog_timeout() {
        let start = Instant::now();
        let mut watchdog = Watchdog::new(limits(), start);
        let now = start + Duration::from_millis(11);
        let evidence = watchdog
            .check(now, Some(now), BacklogObservation::Unknown, Some(start))
            .unwrap();
        assert_eq!(
            evidence.at(now, true, false).reason,
            Some(FreshnessReason::MissingTiming)
        );
        let later = start + Duration::from_millis(42);
        assert!(matches!(
            watchdog.check(later, Some(later), BacklogObservation::Unknown, Some(start)),
            Err(super::super::WriterError::Age)
        ));
    }

    #[test]
    fn idle_checks_expire_without_messages_and_limits_are_checked() {
        let start = Instant::now();
        let mut w = Watchdog::new(limits(), start);
        assert!(w.due(start));
        w.check(start, None, BacklogObservation::Empty, None)
            .unwrap();
        assert!(!w.due(start));
        assert!(w.due(start + Duration::from_millis(1)));
        assert!(
            w.check(
                start + Duration::from_millis(101),
                None,
                BacklogObservation::Empty,
                None
            )
            .is_err()
        );
        assert!(
            !FreshnessLimits {
                inactivity_timeout: Duration::from_millis(1),
                ..limits()
            }
            .valid(start, Duration::from_secs(1))
        );
        assert!(
            !FreshnessLimits {
                check_interval: Duration::ZERO,
                ..limits()
            }
            .valid(start, Duration::from_secs(1))
        );
        assert!(!limits().valid(start, limits().backlog_age));
    }
}
