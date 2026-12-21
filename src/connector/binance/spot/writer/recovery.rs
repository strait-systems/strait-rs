//! Writer-owned initial synchronization. No networking, blocking, or async channel.
use super::*;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub struct RecoveryLimits {
    pub messages: usize,
    pub retained_bytes: usize,
    pub max_attempts: u64,
    pub retry_interval: Duration,
    pub timeout: Duration,
    pub replay_per_turn: usize,
}
/// Local correlation, in addition to the wire request ID in `Seed`.
/// A snapshot scheduler must bind this ticket to its instrument and wire request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotTicket {
    pub cycle: CycleToken,
    pub attempt: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryOutcome {
    Buffered,
    Applied,
    Duplicate,
    Stale,
    Retry,
    Accepted,
}

pub struct Recovery {
    writer: Writer,
    limits: RecoveryLimits,
    buffer: VecDeque<SessionInput>,
    bytes: usize,
    started: Instant,
    next_request: Instant,
    attempt: u64,
    outstanding: Option<SnapshotTicket>,
    // One early snapshot may wait for the first stream range. Never replace it.
    pending: Option<Seed>,
    first: Option<i64>,
    last: Option<i64>,
    last_received: Option<Instant>,
}
impl Recovery {
    pub fn new(config: Config, limits: RecoveryLimits, now: Instant) -> Result<Self, WriterError> {
        if limits.messages == 0
            || limits.retained_bytes == 0
            || limits.max_attempts == 0
            || limits.retry_interval.is_zero()
            || limits.timeout.is_zero()
            || limits.replay_per_turn == 0
            || now.checked_add(limits.timeout).is_none()
            || now.checked_add(limits.retry_interval).is_none()
        {
            return Err(WriterError::Configuration);
        }
        let mut buffer = VecDeque::new();
        buffer
            .try_reserve_exact(limits.messages)
            .map_err(|_| WriterError::Configuration)?;
        Ok(Self {
            writer: Writer::new(config)?,
            limits,
            buffer,
            bytes: 0,
            started: now,
            next_request: now,
            attempt: 0,
            outstanding: None,
            pending: None,
            first: None,
            last: None,
            last_received: None,
        })
    }
    pub fn writer(&self) -> &Writer {
        &self.writer
    }
    pub(crate) fn oldest_pending_at(&self) -> Option<Instant> {
        self.buffer.front().map(|input| input.received_at)
    }
    pub fn buffered(&self) -> (usize, usize) {
        (self.buffer.len(), self.bytes)
    }
    pub fn invalidate(&mut self, cause: WriterError) {
        self.writer.invalidate(cause);
        self.outstanding = None;
        self.pending = None;
        self.buffer.clear();
        self.bytes = 0;
    }
    fn finish<T>(&mut self, result: Result<T, WriterError>) -> Result<T, WriterError> {
        if let Err(cause) = result {
            self.invalidate(cause);
        }
        result
    }
    /// Call on idle turns too. The execution owner supplies timers and source failure
    /// delivery independently of the depth queue. No timer task is created here.
    pub fn tick(&mut self, now: Instant) -> Result<(), WriterError> {
        let result = (|| {
            if let Some(cause) = self.writer.failure() {
                return Err(cause);
            }
            if self.writer.state() == SequenceState::AwaitingSnapshot
                && now
                    .checked_duration_since(self.started)
                    .is_none_or(|age| age > self.limits.timeout)
            {
                return Err(WriterError::Age);
            }
            if let Some(input) = self.buffer.front()
                && input
                    .age_at(now)
                    .is_none_or(|age| age > self.writer.config.max_update_age)
            {
                return Err(WriterError::Age);
            }
            Ok(())
        })();
        self.finish(result)
    }
    /// At most one request is outstanding. Retries keep the same cycle and buffer.
    /// The caller must apply global venue admission/rate limits before sending.
    pub fn request(&mut self, now: Instant) -> Result<Option<SnapshotTicket>, WriterError> {
        self.tick(now)?;
        if self.writer.state() != SequenceState::AwaitingSnapshot
            || self.outstanding.is_some()
            || self.pending.is_some()
            || now < self.next_request
        {
            return Ok(None);
        }
        if self.attempt >= self.limits.max_attempts {
            return self.finish(Err(WriterError::RecoveryLimit));
        }
        self.attempt += 1; // bounded by max_attempts, including u64::MAX
        let ticket = SnapshotTicket {
            cycle: self.writer.token(),
            attempt: self.attempt,
        };
        self.outstanding = Some(ticket);
        Ok(Some(ticket))
    }
    pub fn depth(
        &mut self,
        input: SessionInput,
        now: Instant,
    ) -> Result<RecoveryOutcome, WriterError> {
        if input.generation != self.writer.token().connection_generation {
            return Ok(RecoveryOutcome::Stale);
        }
        self.tick(now)?;
        let result = self.depth_inner(input, now);
        self.finish(result)
    }
    fn depth_inner(
        &mut self,
        input: SessionInput,
        now: Instant,
    ) -> Result<RecoveryOutcome, WriterError> {
        if self
            .last_received
            .is_some_and(|previous| input.received_at < previous)
        {
            return Err(WriterError::Source(
                crate::connector::session::Failure::InvalidTime,
            ));
        }
        self.last_received = Some(input.received_at);
        if self.writer.state() != SequenceState::AwaitingSnapshot && self.buffer.is_empty() {
            return self.writer.depth(&input, now).map(|o| match o {
                Outcome::Applied => RecoveryOutcome::Applied,
                Outcome::Duplicate => RecoveryOutcome::Duplicate,
                Outcome::Stale => RecoveryOutcome::Stale,
            });
        }
        if input
            .age_at(now)
            .is_none_or(|age| age > self.writer.config.max_update_age)
        {
            return Err(WriterError::Age);
        }
        let update = self.writer.decoder.decode_depth(
            &input.payload,
            &self.writer.config.symbol,
            self.writer.config.scales,
        )?;
        let (first, last) = (update.first_update_id, update.last_update_id);
        if first < 0 || first > last {
            return Err(SyncError::InvalidRange.into());
        }
        if let Some(previous) = self.last {
            if last <= previous {
                return Ok(RecoveryOutcome::Duplicate);
            }
            if first > previous.checked_add(1).ok_or(SyncError::Exhausted)? {
                return Err(SyncError::Gap.into());
            }
        }
        let bytes = self
            .bytes
            .checked_add(input.payload.retained_bytes())
            .ok_or(WriterError::RecoveryLimit)?;
        if self.buffer.len() >= self.limits.messages || bytes > self.limits.retained_bytes {
            return Err(WriterError::RecoveryLimit);
        }
        self.first.get_or_insert(first);
        self.last = Some(last);
        self.bytes = bytes;
        self.buffer.push_back(input);
        if let Some(seed) = self.pending.take() {
            return self.accept(seed, now);
        }
        Ok(RecoveryOutcome::Buffered)
    }
    /// Consumes the result without cloning its payload. Stale tickets are discarded
    /// before parsing. This synchronous ingress itself is not an async mailbox.
    pub fn snapshot(
        &mut self,
        ticket: SnapshotTicket,
        seed: Seed,
        now: Instant,
    ) -> Result<RecoveryOutcome, WriterError> {
        if self.outstanding != Some(ticket) || seed.token != self.writer.token() {
            return Ok(RecoveryOutcome::Stale);
        }
        self.tick(now)?;
        let result = (|| {
            if seed.payload.retained_bytes() > self.writer.config.max_seed_retained_bytes
                || seed.request_id.is_empty()
                || seed.request_id.capacity() > self.writer.config.decode.max_message_bytes
            {
                return Err(WriterError::Configuration);
            }
            self.outstanding = None;
            if self.first.is_none() {
                // Validate before retaining a snapshot that arrives ahead of data.
                let response = self.writer.decoder.decode_snapshot(
                    &seed.payload,
                    &seed.request_id,
                    self.writer.config.scales,
                )?;
                if !matches!(response.result, SnapshotResult::Depth(_)) {
                    return Err(WriterError::SnapshotRejected);
                }
                self.pending = Some(seed);
                return Ok(RecoveryOutcome::Accepted);
            }
            self.accept(seed, now)
        })();
        self.finish(result)
    }
    fn accept(&mut self, seed: Seed, now: Instant) -> Result<RecoveryOutcome, WriterError> {
        let response = self.writer.decoder.decode_snapshot(
            &seed.payload,
            &seed.request_id,
            self.writer.config.scales,
        )?;
        let SnapshotResult::Depth(snapshot) = response.result else {
            return Err(WriterError::SnapshotRejected);
        };
        // Official Spot initialization: S < first buffered U => request again.
        // This is distinct from the later U <= previous+1 continuity rule.
        if snapshot.last_update_id < self.first.ok_or(WriterError::SnapshotMissing)? {
            self.next_request = now
                .checked_add(self.limits.retry_interval)
                .ok_or(WriterError::Configuration)?;
            return Ok(RecoveryOutcome::Retry);
        }
        let Decision::Apply(commit) = self
            .writer
            .gate
            .snapshot(seed.token, snapshot.last_update_id)?
        else {
            return Err(WriterError::SnapshotMissing);
        };
        self.writer
            .book
            .replace(snapshot.scales, snapshot.bids, snapshot.asks)?;
        self.writer.gate.commit(commit)?;
        Ok(RecoveryOutcome::Accepted)
    }
    /// Bounded replay; the execution owner checks cancellation/control between turns.
    /// Arrivals during replay must continue through `depth`, preserving FIFO order.
    pub fn replay(&mut self, now: Instant) -> Result<usize, WriterError> {
        self.tick(now)?;
        if self.writer.state() == SequenceState::AwaitingSnapshot {
            return Ok(0);
        }
        let result = (|| {
            let mut processed = 0;
            while processed < self.limits.replay_per_turn {
                let Some(input) = self.buffer.pop_front() else {
                    break;
                };
                self.bytes -= input.payload.retained_bytes();
                self.writer.depth(&input, now)?;
                processed += 1;
            }
            Ok(processed)
        })();
        self.finish(result)
    }
}
