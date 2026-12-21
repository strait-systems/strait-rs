//! One instrument, one writer; snapshot control is independent of the depth SPSC.
use super::*;
use crate::connector::binance::spot::{
    sync::SequenceState,
    writer::{Recovery, RecoveryLimits, SnapshotTicket},
};
use rtrb::{Producer, RingBuffer};

pub struct SnapshotPort {
    requests: watch::Receiver<Option<SnapshotTicket>>,
    replies: Producer<(SnapshotTicket, Seed)>,
    monitor: QueueMonitor,
    max_bytes: usize,
    max_id_bytes: usize,
    symbol: Box<str>,
    decode: crate::connector::binance::spot::sbe::DecodeLimits,
}
impl SnapshotPort {
    pub(crate) fn decode_limits(&self) -> crate::connector::binance::spot::sbe::DecodeLimits {
        self.decode
    }
    pub(crate) fn source(&self) -> QueueMonitor {
        self.monitor.clone()
    }
    pub(crate) fn symbol(&self) -> &str {
        &self.symbol
    }
    pub(crate) fn max_payload_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Sticky intent, safe to poll. Bind ticket to the instrument and a unique wire ID.
    pub fn request(&self) -> Option<SnapshotTicket> {
        *self.requests.borrow()
    }
    pub async fn changed(&mut self) -> Result<(), WriterError> {
        self.requests
            .changed()
            .await
            .map_err(|_| WriterError::Exited)
    }
    /// Single-producer, capacity-one result mailbox; never waits for the writer.
    /// Stale tickets are ignored. Duplicate/current overflow fails the cycle.
    pub fn reply(&mut self, ticket: SnapshotTicket, seed: Seed) -> Result<(), WriterError> {
        if self.request() != Some(ticket) {
            return Ok(());
        }
        let result = if seed.payload.retained_bytes() > self.max_bytes
            || seed.request_id.capacity() > self.max_id_bytes
            || seed.request_id.is_empty()
        {
            Err(WriterError::Configuration)
        } else {
            self.replies
                .push((ticket, seed))
                .map_err(|_| WriterError::RecoveryLimit)
        };
        if result.is_err() {
            self.monitor.retire_with(Failure::Transport);
        }
        result
    }
}
impl Drop for SnapshotPort {
    fn drop(&mut self) {
        self.monitor.retire_with(Failure::SupervisorGone);
    }
}
pub struct WriterReport {
    pub recovery: Recovery,
    /// Inputs dequeued, including duplicates and buffered inputs.
    pub received: u64,
    /// Buffered inputs replayed, including snapshot-covered duplicates.
    pub replayed: u64,
}
pub struct WriterThread {
    owner: ThreadOwner<WriterReport>,
}
impl WriterThread {
    pub fn start(
        config: Config,
        limits: RecoveryLimits,
        mut input: InputReceiver,
        placement: Placement,
    ) -> Result<(Self, WriterObserver, SnapshotPort), ThreadError> {
        let monitor = input.monitor();
        if monitor.generation() != config.generation {
            return Err(WriterError::Configuration.into());
        }
        let max_bytes = config.max_seed_retained_bytes;
        let max_id_bytes = config.decode.max_message_bytes;
        let symbol = config.symbol.clone();
        let decode = config.decode;
        let mut watchdog = super::super::freshness::Watchdog::new(config.freshness, Instant::now());
        let recovery = Recovery::new(config, limits, Instant::now())?;
        let (requests, request_rx) = watch::channel(None);
        let (replies, mut reply_rx) = RingBuffer::new(1);
        let port = SnapshotPort {
            requests: request_rx,
            replies,
            monitor: monitor.clone(),
            max_bytes,
            max_id_bytes,
            symbol,
            decode,
        };
        let (owner, observer) = ThreadOwner::spawn(
            "strait-spot-recovery",
            monitor,
            move |mut guard, signal, progress| {
                let mut report = WriterReport {
                    recovery,
                    received: 0,
                    replayed: 0,
                };
                let result = (|| -> Result<(), WriterError> {
                    place_writer(placement).map_err(|_| WriterError::Configuration)?;
                    let mut phase = WriterPhase::Initializing;
                    let mut published = 0;
                    loop {
                        if let Some(cause) = guard.monitor.failure() {
                            return Err(WriterError::Source(cause));
                        }
                        if signal.load(Ordering::Acquire) {
                            return Err(WriterError::Source(Failure::Cancelled));
                        }
                        let now = Instant::now();
                        if watchdog.due(now) {
                            guard.check_freshness(
                                &mut watchdog,
                                now,
                                report.recovery.writer().last_applied_received_at(),
                                report.recovery.oldest_pending_at(),
                            )?;
                        }
                        report.recovery.tick(now)?;
                        if let Some(ticket) = report.recovery.request(now)? {
                            requests.send_replace(Some(ticket));
                        }
                        match reply_rx.pop() {
                            Ok((ticket, seed)) => {
                                let outcome = report.recovery.snapshot(ticket, seed, now)?;
                                // Retire the sticky request after consuming its one result.
                                let consumed = outcome != crate::connector::binance::spot::writer::RecoveryOutcome::Stale
                                    && *requests.borrow() == Some(ticket);
                                if consumed {
                                    requests.send_replace(None);
                                }
                            }
                            Err(_) if reply_rx.is_abandoned() => {
                                return Err(WriterError::Source(Failure::SupervisorGone));
                            }
                            Err(_) => {}
                        }
                        match input.try_pop() {
                            Ok(Some(value)) => {
                                report.received = report
                                    .received
                                    .checked_add(1)
                                    .ok_or(WriterError::RecoveryLimit)?;
                                report.recovery.depth(value, Instant::now())?;
                                if report.received.is_multiple_of(32) {
                                    progress.store(report.received, Ordering::Release);
                                    published = report.received;
                                }
                            }
                            Ok(None) => {
                                if published != report.received {
                                    progress.store(report.received, Ordering::Release);
                                    published = report.received;
                                }
                            }
                            Err(QueueError::Retired(cause)) => {
                                return Err(WriterError::Source(cause));
                            }
                            Err(_) => return Err(WriterError::Exited),
                        }
                        report.replayed = report
                            .replayed
                            .checked_add(report.recovery.replay(Instant::now())? as u64)
                            .ok_or(WriterError::RecoveryLimit)?;
                        let next = match report.recovery.writer().state() {
                            SequenceState::AwaitingSnapshot => WriterPhase::Initializing,
                            SequenceState::Bridging { .. } => WriterPhase::Bridging,
                            // Buffered work has not all committed yet.
                            SequenceState::Following { .. }
                                if report.recovery.buffered().0 == 0 =>
                            {
                                WriterPhase::Following
                            }
                            SequenceState::Following { .. } => WriterPhase::Bridging,
                            SequenceState::Invalid => return Err(WriterError::Exited),
                        };
                        if next != phase {
                            guard.status.send_modify(|status| status.phase = next);
                            phase = next;
                        }
                        std::hint::spin_loop();
                    }
                })();
                let cause = result.err().unwrap_or(WriterError::Exited);
                progress.store(report.received, Ordering::Release);
                report.recovery.invalidate(cause);
                guard.fail(cause);
                guard.done = true;
                drop(guard);
                report
            },
        )?;
        Ok((Self { owner }, observer, port))
    }
    pub(crate) fn joined(&self) -> bool {
        self.owner.joined()
    }
    /// Diagnostic dequeued-input count, batched every 32 or upon idle/exit.
    /// Buffered inputs may not yet have committed. Not a book version or freshness.
    pub fn received(&self) -> u64 {
        self.owner.progress()
    }
    pub fn request_stop(&self) {
        self.owner.request_stop();
    }
    pub fn join(&mut self, timeout: Duration) -> Result<WriterReport, ThreadError> {
        self.owner.join(timeout)
    }
}
