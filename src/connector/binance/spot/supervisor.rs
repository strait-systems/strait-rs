//! Management-plane, single-instrument supervisor. Poll/join never run on a reader
//! or writer. No data messages, book actions or consumer callbacks pass through it.
use super::{
    bootstrap::{self, Admission, Bootstrap, Requests},
    retry::{self, EntropyJitter, Jitter, Policy},
    snapshot_session::Budget,
    sync::{CycleToken, SyncCycle, SyncError},
    writer::{WriterError, WriterPhase, WriterThread},
};
use crate::book::l2::BookError;
use crate::connector::session::{Failure, Generation};
use std::{
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Idle,
    Starting,
    Following,
    Joining,
    Backoff,
    Stopped,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    Network(Failure),
    Gap,
    UpdateOrder,
    Age,
    Overload,
    Admission,
    Factory,
    Configuration,
    Authentication,
    Protocol,
    RateLimited,
    ChildExited,
    Cancelled,
    RetryExhausted,
    IdentityExhausted,
    JoinTimeout,
    WriterWatchdog,
    Clock,
    Jitter,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disposition {
    Retry(Cause),
    Stop(Cause),
}
#[derive(Clone, Copy, Debug)]
pub struct Status {
    pub phase: Phase,
    pub token: CycleToken,
    pub attempts: u64,
    pub failures: u32,
    pub cause: Option<Cause>,
    pub next_attempt: Option<Instant>,
    pub join_overdue: bool,
}
#[derive(Clone, Copy, Debug)]
pub struct Summary {
    pub token: CycleToken,
    pub failure: Failure,
    pub writer_failure: Option<WriterError>,
    pub received: u64,
}
#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum BuildError {
    #[error("permanent request construction failure")]
    Permanent,
    #[error("temporary request construction failure")]
    Transient,
}
pub fn classify_failure(failure: Failure) -> Disposition {
    match failure {
        Failure::Transport | Failure::PeerClosed | Failure::Deadline => {
            Disposition::Retry(Cause::Network(failure))
        }
        Failure::QueueCount | Failure::QueueBytes => Disposition::Retry(Cause::Overload),
        Failure::Authentication => Disposition::Stop(Cause::Authentication),
        Failure::RateLimited => Disposition::Stop(Cause::RateLimited),
        Failure::Cancelled => Disposition::Stop(Cause::Cancelled),
        Failure::Protocol | Failure::Oversized => Disposition::Stop(Cause::Protocol),
        Failure::InvalidTime => Disposition::Stop(Cause::Clock),
        _ => Disposition::Stop(Cause::ChildExited),
    }
}
pub fn classify(report: &bootstrap::Report) -> Disposition {
    if report.io.snapshot.as_ref().is_some_and(|r| r.rate_limited) {
        return Disposition::Stop(Cause::RateLimited);
    }
    match report.writer.recovery.writer().failure() {
        Some(WriterError::Sync(SyncError::Gap)) => Disposition::Retry(Cause::Gap),
        // A rejected increment breaks continuity. Rebuild under the normal retry budget.
        Some(WriterError::Book(BookError::UpdateOrder)) => Disposition::Retry(Cause::UpdateOrder),
        Some(WriterError::Age) => Disposition::Retry(Cause::Age),
        Some(WriterError::RecoveryLimit) => Disposition::Retry(Cause::Overload),
        Some(
            WriterError::Decode(_)
            | WriterError::Sync(_)
            | WriterError::SnapshotRejected
            | WriterError::SnapshotMissing,
        ) => Disposition::Stop(Cause::Protocol),
        Some(WriterError::Book(_) | WriterError::Configuration) => {
            Disposition::Stop(Cause::Configuration)
        }
        Some(WriterError::Exited) => Disposition::Stop(Cause::ChildExited),
        _ => classify_failure(report.io.failure),
    }
}
/// Own this on a management thread/runtime. `poll` does only zero-time joins; it
/// never sleeps. Call at a configured bounded cadence and at `next_attempt`.
/// Request construction runs here, once per attempt, never on a data thread.
pub struct Supervisor<F, J = EntropyJitter> {
    base: bootstrap::Config,
    policy: Policy,
    factory: F,
    jitter: J,
    budget: Arc<Budget>,
    admission: Arc<Admission>,
    active: Option<Bootstrap>,
    partial: Option<WriterThread>,
    status: Status,
    last: Option<Summary>,
    pending: Option<Disposition>,
    join_deadline: Option<Instant>,
    last_poll: Option<Instant>,
    writer_started: Option<Instant>,
    advance: bool,
    stopped: bool,
    stable_since: Option<Instant>,
    last_progress: Option<Instant>,
    progress: u64,
    made_progress: bool,
}
impl<F> Supervisor<F, EntropyJitter>
where
    F: FnMut(CycleToken) -> Result<Requests, BuildError>,
{
    pub fn new(
        base: bootstrap::Config,
        config: retry::Config,
        factory: F,
        budget: Arc<Budget>,
        admission: Arc<Admission>,
    ) -> Result<Self, retry::Error> {
        Self::with_jitter(
            base,
            config,
            factory,
            budget,
            admission,
            EntropyJitter::new()?,
        )
    }
}
impl<F, J> Supervisor<F, J>
where
    F: FnMut(CycleToken) -> Result<Requests, BuildError>,
    J: Jitter,
{
    pub fn with_jitter(
        base: bootstrap::Config,
        config: retry::Config,
        factory: F,
        budget: Arc<Budget>,
        admission: Arc<Admission>,
        jitter: J,
    ) -> Result<Self, retry::Error> {
        if base.writer.symbol.is_empty()
            || base.writer.symbol.len() > base.writer.decode.max_symbol_bytes
        {
            return Err(retry::Error::Configuration);
        }
        let policy = Policy::new(config, Instant::now())?;
        let token = base.writer.token();
        Ok(Self {
            base,
            policy,
            factory,
            jitter,
            budget,
            admission,
            active: None,
            partial: None,
            status: Status {
                phase: Phase::Idle,
                token,
                attempts: 0,
                failures: 0,
                cause: None,
                next_attempt: None,
                join_overdue: false,
            },
            last: None,
            pending: None,
            join_deadline: None,
            last_poll: None,
            writer_started: None,
            advance: false,
            stopped: false,
            stable_since: None,
            last_progress: None,
            progress: 0,
            made_progress: false,
        })
    }
    pub fn status(&self) -> Status {
        self.status
    }
    pub fn last_attempt(&self) -> Option<Summary> {
        self.last
    }
    /// Active phase/failure remains independently fenced even between manager polls.
    pub fn writer_status(&self) -> Option<super::writer::WriterStatus> {
        self.active.as_ref().map(Bootstrap::status)
    }
    pub fn received(&self) -> u64 {
        self.active.as_ref().map_or(0, Bootstrap::received)
    }
    pub fn request_stop(&mut self) {
        if self.status.phase == Phase::Stopped {
            return;
        }
        self.stopped = true;
        self.pending = Some(Disposition::Stop(Cause::Cancelled));
        self.status.next_attempt = None;
        if let Some(owner) = &self.active {
            owner.request_stop();
        }
        if let Some(owner) = &self.partial {
            owner.request_stop();
        }
        if self.active.is_some() || self.partial.is_some() {
            self.status.phase = Phase::Joining;
        } else {
            self.terminal(Cause::Cancelled);
        }
    }
    fn terminal(&mut self, cause: Cause) {
        self.status.phase = Phase::Stopped;
        self.status.cause = Some(cause);
        self.status.next_attempt = None;
    }
    fn begin_join(&mut self, now: Instant, pending: Option<Disposition>) {
        self.status.phase = Phase::Joining;
        self.pending = pending;
        if let Some(owner) = &self.active {
            owner.request_stop();
        }
        if let Some(owner) = &self.partial {
            owner.request_stop();
        }
        self.join_deadline = now.checked_add(self.policy.config().join_timeout);
        if self.join_deadline.is_none() {
            self.pending = Some(Disposition::Stop(Cause::Clock));
        }
    }
    fn completed(&mut self, now: Instant, disposition: Disposition) {
        self.join_deadline = None;
        self.stable_since = None;
        self.last_progress = None;
        self.made_progress = false;
        let disposition = resolve_watchdog(self.pending.take(), disposition);
        let disposition = if self.status.join_overdue {
            Disposition::Stop(Cause::JoinTimeout)
        } else if self.stopped {
            Disposition::Stop(Cause::Cancelled)
        } else {
            disposition
        };
        match disposition {
            Disposition::Stop(cause) => {
                if cause == Cause::RateLimited {
                    self.admission.halt();
                    self.budget.halt();
                }
                self.terminal(cause);
            }
            Disposition::Retry(cause) => {
                self.status.cause = Some(cause);
                let minimum = if cause == Cause::Admission {
                    match self
                        .admission
                        .retry_at()
                        .filter(|at| *at > now)
                        .or_else(|| now.checked_add(self.policy.config().initial_delay))
                    {
                        Some(at) => at,
                        None => {
                            self.terminal(Cause::Clock);
                            return;
                        }
                    }
                } else {
                    now
                };
                match self.policy.failed(now, minimum, &mut self.jitter) {
                    Ok(at) => {
                        self.status.phase = Phase::Backoff;
                        self.status.next_attempt = Some(at);
                        self.advance = true;
                    }
                    Err(error) => self.terminal(match error {
                        retry::Error::Exhausted => Cause::RetryExhausted,
                        retry::Error::Jitter => Cause::Jitter,
                        _ => Cause::Clock,
                    }),
                }
                self.status.failures = self.policy.failures();
            }
        }
    }
    fn drain(&mut self, now: Instant) {
        if self.join_deadline.is_none() {
            self.join_deadline = now.checked_add(self.policy.config().join_timeout);
        }
        if self.join_deadline.is_none_or(|at| now >= at) {
            self.status.join_overdue = true;
            self.status.cause = Some(Cause::JoinTimeout);
        }
        if let Some(owner) = &mut self.active {
            match owner.join(Duration::ZERO) {
                Ok(report) => {
                    let disposition = classify(&report);
                    self.last = Some(Summary {
                        token: self.status.token,
                        failure: report.io.failure,
                        writer_failure: report.writer.recovery.writer().failure(),
                        received: report.writer.received,
                    });
                    drop(report); // Release old book/decoder before any replacement setup.
                    self.active.take();
                    self.completed(now, disposition);
                }
                Err(bootstrap::Error::Timeout) => {}
                Err(_) => {
                    if owner.joined() {
                        self.active.take();
                        if !matches!(self.pending, Some(Disposition::Stop(_))) {
                            self.pending = Some(Disposition::Stop(Cause::ChildExited));
                        }
                        self.completed(now, Disposition::Stop(Cause::ChildExited));
                    } else {
                        self.pending = Some(Disposition::Stop(Cause::ChildExited));
                    }
                }
            }
        } else if let Some(owner) = &mut self.partial {
            match owner.join(Duration::ZERO) {
                Ok(report) => {
                    drop(report);
                    self.partial.take();
                    self.completed(now, Disposition::Stop(Cause::Configuration));
                }
                Err(super::writer::ThreadError::Timeout) => {}
                Err(_) => {
                    if owner.joined() {
                        self.partial.take();
                        if !matches!(self.pending, Some(Disposition::Stop(_))) {
                            self.pending = Some(Disposition::Stop(Cause::ChildExited));
                        }
                        self.completed(now, Disposition::Stop(Cause::ChildExited));
                    }
                }
            }
        }
    }
    fn start(&mut self, now: Instant) {
        if self.budget.is_halted() || self.admission.is_halted() {
            self.terminal(Cause::RateLimited);
            return;
        }
        if self.advance {
            let Some(generation) = self.base.writer.generation.successor() else {
                self.terminal(Cause::IdentityExhausted);
                return;
            };
            let Some(cycle) = self.base.writer.sync_cycle.successor() else {
                self.terminal(Cause::IdentityExhausted);
                return;
            };
            self.base.writer.generation = generation;
            self.base.writer.sync_cycle = cycle;
            self.status.token = self.base.writer.token();
            self.advance = false;
        }
        if self.policy.admit(now).is_err() {
            self.terminal(Cause::RetryExhausted);
            return;
        }
        let Some(attempts) = self.status.attempts.checked_add(1) else {
            self.terminal(Cause::IdentityExhausted);
            return;
        };
        self.status.attempts = attempts;
        let requests = match (self.factory)(self.status.token) {
            Ok(requests) => requests,
            Err(error) => {
                self.completed(
                    now,
                    match error {
                        BuildError::Permanent => Disposition::Stop(Cause::Configuration),
                        BuildError::Transient => Disposition::Retry(Cause::Factory),
                    },
                );
                return;
            }
        };
        self.status.next_attempt = None;
        self.status.phase = Phase::Starting;
        self.writer_started = Some(now);
        self.progress = 0;
        self.stable_since = None;
        self.last_progress = None;
        self.made_progress = false;
        match Bootstrap::start(
            self.base.clone(),
            requests,
            self.budget.clone(),
            self.admission.clone(),
        ) {
            Ok(owner) => self.active = Some(owner),
            Err(error) => {
                let disposition = match error.cause {
                    bootstrap::Error::Admission => Disposition::Retry(Cause::Admission),
                    bootstrap::Error::RateLimited => Disposition::Stop(Cause::RateLimited),
                    _ => Disposition::Stop(Cause::Configuration),
                };
                self.partial = error.writer;
                if self.partial.is_some() {
                    self.begin_join(now, Some(disposition));
                } else {
                    self.completed(now, disposition);
                }
            }
        }
    }
    fn observe(&mut self, now: Instant) {
        let Some(owner) = &self.active else {
            return;
        };
        let status = owner.status();
        if status.failure.is_some() {
            self.begin_join(now, None);
            return;
        }
        if writer_watchdog_expired(
            status.freshness.map(|evidence| evidence.checked_at),
            self.writer_started,
            self.base.writer.freshness.observation_timeout,
            now,
        ) {
            owner.retire(Failure::Deadline);
            self.status.cause = Some(Cause::WriterWatchdog);
            self.begin_join(now, Some(Disposition::Retry(Cause::WriterWatchdog)));
            return;
        }
        if status.phase != WriterPhase::Following {
            self.stable_since = None;
            self.last_progress = None;
            return;
        }
        self.status.phase = Phase::Following;
        if status.freshness_at(now).state != super::writer::Freshness::Fresh {
            self.stable_since = None;
            self.last_progress = None;
            self.made_progress = false;
            return;
        }
        let since = *self.stable_since.get_or_insert(now);
        let progress = owner.received();
        if progress != self.progress {
            self.progress = progress;
            self.last_progress = Some(now);
            if now > since {
                self.made_progress = true;
            }
        }
        if self
            .last_progress
            .is_none_or(|at| now.duration_since(at) > self.policy.config().progress_timeout)
        {
            self.stable_since = Some(now);
            self.made_progress = false;
        }
        if self.made_progress && now.duration_since(since) >= self.policy.config().stable_interval {
            self.policy.reset_failures();
            self.status.failures = 0;
            self.stable_since = Some(now);
            self.made_progress = false;
        }
    }
    /// One bounded management turn; at most one new attempt. Continue polling Joining
    /// even after an overdue join. No replacement is ever started while it owns handles.
    pub fn poll(&mut self, now: Instant) -> Status {
        if self.status.phase == Phase::Stopped {
            return self.status;
        }
        if self.status.phase == Phase::Backoff
            && (self.budget.is_halted() || self.admission.is_halted())
        {
            self.terminal(Cause::RateLimited);
            return self.status;
        }
        if self.last_poll.is_some_and(|last| {
            now.checked_duration_since(last)
                .is_some_and(|age| age > self.policy.config().progress_timeout)
        }) {
            self.stable_since = None;
            self.last_progress = None;
            self.made_progress = false;
        }
        if self.last_poll.is_some_and(|last| now < last) {
            if self.active.is_some() || self.partial.is_some() {
                self.begin_join(now, Some(Disposition::Stop(Cause::Clock)));
            } else {
                self.terminal(Cause::Clock);
            }
        }
        self.last_poll = Some(now);
        match self.status.phase {
            Phase::Idle => self.start(now),
            Phase::Backoff if self.status.next_attempt.is_some_and(|at| now >= at) => {
                self.start(now)
            }
            Phase::Starting | Phase::Following => self.observe(now),
            Phase::Joining => self.drain(now),
            _ => {}
        }
        self.status
    }
}
impl<F, J> Drop for Supervisor<F, J> {
    fn drop(&mut self) {
        if let Some(owner) = &self.active {
            owner.request_stop();
        }
        if let Some(owner) = &self.partial {
            owner.request_stop();
        }
    }
}
/// Checked bridge for persisted identity restoration; zero generation/cycle is invalid.
pub fn identity(generation: u64, sync_cycle: u64) -> Option<CycleToken> {
    let generation = Generation::new(NonZeroU64::new(generation)?);
    let sync_cycle = SyncCycle::new(NonZeroU64::new(sync_cycle)?);
    Some(CycleToken {
        connection_generation: generation,
        sync_cycle,
    })
}

// A concurrent writer sample may be newer than the caller's poll timestamp.
// Global manager clock regression is handled by poll; do not mistake this race for a stall.
fn writer_watchdog_expired(
    checked: Option<Instant>,
    started: Option<Instant>,
    timeout: Duration,
    now: Instant,
) -> bool {
    checked
        .or(started)
        .is_none_or(|at| now.saturating_duration_since(at) > timeout)
}

// A watchdog-initiated cancellation is expected. A concurrently discovered permanent
// protocol/authentication/child failure must still stop rather than be retried.
fn resolve_watchdog(pending: Option<Disposition>, actual: Disposition) -> Disposition {
    match (pending, actual) {
        (Some(Disposition::Retry(Cause::WriterWatchdog)), Disposition::Stop(cause))
            if cause != Cause::Cancelled =>
        {
            actual
        }
        (Some(pending), _) => pending,
        (None, _) => actual,
    }
}

#[cfg(test)]
mod watchdog_tests {
    use super::*;
    #[test]
    fn concurrent_permanent_failure_wins_over_watchdog_retry() {
        let expected = Disposition::Retry(Cause::WriterWatchdog);
        let pending = Some(expected);
        for cause in [
            Cause::Protocol,
            Cause::Authentication,
            Cause::RateLimited,
            Cause::ChildExited,
            Cause::Configuration,
        ] {
            assert_eq!(
                resolve_watchdog(pending, Disposition::Stop(cause)),
                Disposition::Stop(cause)
            );
        }
        assert_eq!(
            resolve_watchdog(pending, Disposition::Stop(Cause::Cancelled)),
            expected
        );
        assert_eq!(
            resolve_watchdog(
                pending,
                Disposition::Retry(Cause::Network(Failure::Deadline))
            ),
            expected
        );
    }
    #[test]
    fn initial_silence_boundary_and_concurrent_newer_sample() {
        let start = Instant::now();
        let timeout = Duration::from_millis(10);
        assert!(!writer_watchdog_expired(
            None,
            Some(start),
            timeout,
            start + timeout
        ));
        assert!(writer_watchdog_expired(
            None,
            Some(start),
            timeout,
            start + timeout + Duration::from_nanos(1)
        ));
        assert!(!writer_watchdog_expired(
            Some(start + Duration::from_nanos(1)),
            Some(start),
            timeout,
            start
        ));
        let now = start + Duration::from_secs(1);
        assert!(!writer_watchdog_expired(
            Some(now),
            Some(start),
            timeout,
            now
        ));
        assert!(writer_watchdog_expired(
            Some(start),
            Some(now),
            timeout,
            now
        ));
        assert!(writer_watchdog_expired(None, None, timeout, now));
    }
}
