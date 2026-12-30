//! One local FIFO per reader, used serially by the pipeline thread.
//! The depth budget excludes snapshot and writer-owned recovery storage.

use crate::market_data::QueueEvidence;
use std::{collections::VecDeque, time::Instant};

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub items: usize,
    /// Sum of payload capacities, including unused space. Slots are bounded by items.
    pub retained_bytes: usize,
}

/// A reader's FIFO could not be initialized.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SetupError {
    /// The reader has a zero item or byte limit.
    #[error("FIFO item and byte limits must both be nonzero")]
    Empty,
    /// Reserving a reader's message slots failed.
    #[error("cannot reserve FIFO storage")]
    Allocation,
}

/// A supervisor generation paired with a nonempty share of the depth budget.
#[derive(Debug, Clone, Copy)]
pub struct ReaderConfig {
    generation: u64,
    limits: Limits,
}

impl ReaderConfig {
    pub fn new(generation: u64, limits: Limits) -> Result<Self, SetupError> {
        if limits.items == 0 || limits.retained_bytes == 0 {
            return Err(SetupError::Empty);
        }
        Ok(Self { generation, limits })
    }

    pub(super) fn limits(self) -> Limits {
        self.limits
    }
}

/// Stable reader slot and supervisor-assigned connection generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Source {
    /// Zero-based position in pipeline configuration order, stable across reconnects.
    pub slot_index: usize,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Loss {
    Disconnected,
    ItemLimit,
    ByteLimit,
    ReceiptOrderExhausted,
}

/// Tells the slot whether a received message requires source retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(super) enum ReceiveOutcome {
    Enqueued,
    /// The source differs or its continuity was already lost.
    Ignored,
    /// This message broke continuity. Retire the source once.
    Lost(Loss),
}

/// A source was rejected or the active connection lost delivery continuity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DeliveryError {
    /// The sender is inactive or the proposed generation is not newer.
    /// The queue remains unchanged.
    #[error("inactive source {0:?}")]
    Inactive(Source),
    /// The queue records the loss outside the FIFO and blocks both enqueue
    /// and dequeue until [`ReaderQueue::reconnect`] installs a newer generation.
    #[error("lost continuity for {0:?} due to {1:?}")]
    Lost(Source, Loss),
}

/// Writer-owned boundary for one instrument. Capture at rebuild and check after routing.
#[derive(Debug, Clone, Copy)]
pub struct Cutoff {
    source: Source,
    next_receipt: u64,
}

#[derive(Debug)]
pub struct DepthInput {
    source: Source,
    receipt: u64,
    received_at: Instant,
    payload: Vec<u8>,
}

impl DepthInput {
    pub fn source(&self) -> Source {
        self.source
    }

    pub fn received_at(&self) -> Instant {
        self.received_at
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Consume the input to recover its original buffer without copying.
    pub fn into_payload(self) -> Vec<u8> {
        self.payload
    }

    pub fn belongs_to(&self, cutoff: Cutoff) -> bool {
        self.source == cutoff.source && self.receipt >= cutoff.next_receipt
    }
}

#[derive(Debug)]
pub struct ReaderQueue {
    boundary: Cutoff,
    limits: Limits,
    pending: VecDeque<DepthInput>,
    retained_bytes: usize,
    loss: Option<Loss>,
}

impl ReaderQueue {
    /// Reserve one reader's slots using its assigned source and limits.
    pub fn new(source: Source, limits: Limits) -> Result<Self, SetupError> {
        Self::reserve(
            source.slot_index,
            ReaderConfig::new(source.generation, limits)?,
        )
    }

    /// Preallocate the FIFO for a validated reader configuration at its assigned slot.
    pub(super) fn reserve(slot_index: usize, config: ReaderConfig) -> Result<Self, SetupError> {
        let ReaderConfig { generation, limits } = config;
        let source = Source {
            slot_index,
            generation,
        };
        let mut pending = VecDeque::new();
        pending
            .try_reserve_exact(limits.items)
            .map_err(|_| SetupError::Allocation)?;
        Ok(Self {
            boundary: Cutoff {
                source,
                next_receipt: 0,
            },
            limits,
            pending,
            retained_bytes: 0,
            loss: None,
        })
    }

    pub fn source(&self) -> Source {
        self.boundary.source
    }

    /// Capture the first receipt eligible for a same-connection rebuild.
    /// Return the recorded loss until a newer generation restores continuity.
    pub fn rebuild_cutoff(&self) -> Result<Cutoff, DeliveryError> {
        self.check_continuity()?;
        Ok(self.boundary)
    }

    pub fn depth(&self) -> usize {
        self.pending.len()
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    /// Return freshness evidence only while delivery continuity is intact.
    pub fn evidence(&self) -> Result<QueueEvidence, DeliveryError> {
        self.check_continuity()?;
        Ok(match self.pending.front() {
            Some(input) => QueueEvidence::OldestReceivedAt(input.received_at()),
            None => QueueEvidence::Empty,
        })
    }

    /// Pause reads when full. An already received message may still exceed free bytes.
    pub fn can_receive(&self) -> bool {
        self.loss.is_none()
            && self.depth() < self.limits.items
            && self.retained_bytes < self.limits.retained_bytes
    }

    /// Return `Ok(())` only when the message enters the FIFO. A mismatched
    /// source leaves the queue unchanged. A delivery failure for the active
    /// source blocks further enqueue and dequeue until replacement.
    pub fn enqueue(
        &mut self,
        source: Source,
        received_at: Instant,
        payload: Vec<u8>,
    ) -> Result<(), DeliveryError> {
        if source != self.source() {
            return Err(DeliveryError::Inactive(source));
        }
        self.check_continuity()?;
        self.push_active(received_at, payload)
            .map_err(|loss| DeliveryError::Lost(source, loss))
    }

    /// Ignore late messages and report a new loss only once so the slot can retire the source.
    pub(super) fn receive(
        &mut self,
        source: Source,
        received_at: Instant,
        payload: Vec<u8>,
    ) -> ReceiveOutcome {
        if self.source() != source || self.loss.is_some() {
            return ReceiveOutcome::Ignored;
        }
        match self.push_active(received_at, payload) {
            Ok(()) => ReceiveOutcome::Enqueued,
            Err(loss) => ReceiveOutcome::Lost(loss),
        }
    }

    /// After the caller verifies continuity, assign receipt order and charge buffer capacity.
    /// Record any failure outside the FIFO so a full queue cannot hide a loss.
    #[inline]
    fn push_active(&mut self, received_at: Instant, payload: Vec<u8>) -> Result<(), Loss> {
        let source = self.source();
        let receipt = self.boundary.next_receipt;
        let loss = if self.depth() == self.limits.items {
            Loss::ItemLimit
        } else if payload.capacity() > self.limits.retained_bytes - self.retained_bytes {
            Loss::ByteLimit
        } else if let Some(next_receipt) = receipt.checked_add(1) {
            self.boundary.next_receipt = next_receipt;
            self.retained_bytes += payload.capacity();
            self.pending.push_back(DepthInput {
                source,
                receipt,
                received_at,
                payload,
            });
            return Ok(());
        } else {
            Loss::ReceiptOrderExhausted
        };
        self.loss = Some(loss);
        Err(loss)
    }

    /// Return the loss only if this disconnect breaks continuity for the active source.
    pub(super) fn disconnect(&mut self, source: Source) -> Option<Loss> {
        if self.source() != source || self.loss.is_some() {
            return None;
        }
        self.loss = Some(Loss::Disconnected);
        self.loss
    }

    /// Return true only when a newer generation replaces the matching retired source.
    pub(super) fn replace_retired(&mut self, retired: Source, generation: u64) -> bool {
        if self.source() == retired && self.loss.is_some() && generation > retired.generation {
            self.install(Source {
                slot_index: retired.slot_index,
                generation,
            });
            return true;
        }
        false
    }

    pub fn check_continuity(&self) -> Result<(), DeliveryError> {
        match self.loss {
            Some(loss) => Err(DeliveryError::Lost(self.source(), loss)),
            None => Ok(()),
        }
    }

    /// Ownership, including the byte charge, passes to the writer.
    pub fn dequeue(&mut self) -> Result<Option<DepthInput>, DeliveryError> {
        self.check_continuity()?;
        let input = self.pending.pop_front();
        if let Some(input) = &input {
            self.retained_bytes -= input.payload.capacity();
        }
        Ok(input)
    }

    /// After invalidation and producer retirement, reuse slots for a newer generation.
    pub fn reconnect(&mut self, generation: u64) -> Result<Source, DeliveryError> {
        let replacement = Source {
            slot_index: self.source().slot_index,
            generation,
        };
        if generation <= self.source().generation {
            return Err(DeliveryError::Inactive(replacement));
        }
        self.install(replacement);
        Ok(replacement)
    }

    /// Discard the old backlog and reset byte accounting and receipt order for the new source.
    fn install(&mut self, replacement: Source) {
        self.pending.clear();
        self.retained_bytes = 0;
        self.loss = None;
        self.boundary = Cutoff {
            source: replacement,
            next_receipt: 0,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn limits(items: usize, retained_bytes: usize) -> Limits {
        Limits {
            items,
            retained_bytes,
        }
    }

    #[test]
    fn rejects_invalid_limits_before_reserving_slots() {
        let source = Source {
            slot_index: 0,
            generation: 1,
        };
        for invalid in [limits(0, 4), limits(usize::MAX, 0)] {
            assert_eq!(
                ReaderQueue::new(source, invalid).unwrap_err(),
                SetupError::Empty
            );
        }
        assert_eq!(
            ReaderQueue::new(source, limits(usize::MAX, usize::MAX)).unwrap_err(),
            SetupError::Allocation
        );
    }

    #[test]
    fn full_is_reversible_but_lost_input_stops_only_its_source() {
        let share = limits(1, 8);
        let mut busy = ReaderQueue::new(
            Source {
                slot_index: 0,
                generation: 7,
            },
            share,
        )
        .unwrap();
        let mut peer = ReaderQueue::new(
            Source {
                slot_index: 1,
                generation: 7,
            },
            share,
        )
        .unwrap();
        let now = Instant::now();
        let source = busy.source();
        busy.enqueue(source, now, vec![1]).unwrap();
        peer.enqueue(peer.source(), now, vec![2; 8]).unwrap();
        assert!(!busy.can_receive());
        assert_eq!(busy.dequeue().unwrap().unwrap().payload(), [1]);
        assert!(busy.can_receive());
        busy.enqueue(source, now, vec![3]).unwrap();
        let loss = DeliveryError::Lost(source, Loss::ItemLimit);
        assert_eq!(busy.enqueue(source, now, vec![4]), Err(loss));
        assert_eq!(busy.check_continuity(), Err(loss));
        assert_eq!(busy.evidence(), Err(loss));
        assert_eq!(busy.dequeue().unwrap_err(), loss);
        assert_eq!(peer.dequeue().unwrap().unwrap().payload(), [2; 8]);
        assert_eq!(peer.evidence(), Ok(QueueEvidence::Empty));
    }

    #[test]
    fn loss_on_first_input_blocks_empty_evidence_until_reconnect() {
        let source = Source {
            slot_index: 0,
            generation: 1,
        };
        let mut queue = ReaderQueue::new(source, limits(1, 1)).unwrap();
        let loss = DeliveryError::Lost(source, Loss::ByteLimit);
        let now = Instant::now();
        assert_eq!(
            queue.receive(source, now, vec![0; 2]),
            ReceiveOutcome::Lost(Loss::ByteLimit)
        );
        assert_eq!(queue.receive(source, now, vec![1]), ReceiveOutcome::Ignored);
        assert_eq!(queue.depth(), 0);
        assert_eq!(queue.evidence(), Err(loss));
        assert_eq!(queue.rebuild_cutoff().unwrap_err(), loss);
        let replacement = queue.reconnect(2).unwrap();
        assert_eq!(queue.receive(source, now, vec![2]), ReceiveOutcome::Ignored);
        assert_eq!(queue.evidence(), Ok(QueueEvidence::Empty));
        assert_eq!(
            queue.receive(replacement, now, vec![3]),
            ReceiveOutcome::Enqueued
        );
        assert_eq!(queue.dequeue().unwrap().unwrap().payload(), [3]);
    }

    #[test]
    fn charges_spare_capacity_and_retires_backlog_on_reconnect() {
        let budget = limits(3, 8);
        let mut queue = ReaderQueue::new(
            Source {
                slot_index: 0,
                generation: 3,
            },
            budget,
        )
        .unwrap();
        let now = Instant::now();
        let old = queue.source();
        queue.enqueue(old, now, vec![0; 8]).unwrap();
        assert!(!queue.can_receive());
        let held = queue.dequeue().unwrap().unwrap();
        queue.enqueue(old, now, vec![1; 4]).unwrap();
        let mut oversized = Vec::with_capacity(5);
        oversized.push(2);
        let loss = DeliveryError::Lost(old, Loss::ByteLimit);
        assert_eq!(queue.enqueue(old, now, oversized), Err(loss));
        assert_eq!(queue.retained_bytes(), 4);
        assert!(!queue.can_receive());
        assert!(queue.reconnect(3).is_err());
        assert_eq!(queue.enqueue(old, now, vec![3]), Err(loss));
        assert_eq!(queue.rebuild_cutoff().unwrap_err(), loss);
        let current = queue.reconnect(4).unwrap();
        assert_eq!((queue.depth(), queue.retained_bytes()), (0, 0));
        let cutoff = queue.rebuild_cutoff().unwrap();
        assert!(!held.belongs_to(cutoff));
        assert_eq!(
            queue.enqueue(old, now, vec![4]),
            Err(DeliveryError::Inactive(old))
        );
        queue.enqueue(current, now, vec![5; 8]).unwrap();
        let accepted = queue.dequeue().unwrap().unwrap();
        assert!(accepted.belongs_to(cutoff));
        assert_eq!(accepted.payload(), [5; 8]);
        assert_eq!(held.payload(), [0; 8]);
    }

    #[test]
    fn routed_rebuild_preserves_peer_and_uses_order_even_at_equal_times() {
        let budget = limits(3, 3);
        let mut queue = ReaderQueue::new(
            Source {
                slot_index: 0,
                generation: 1,
            },
            budget,
        )
        .unwrap();
        let source = queue.source();
        let first = Instant::now();
        let later = first + Duration::from_micros(3);
        let peer = queue.rebuild_cutoff().unwrap();
        queue.enqueue(source, first, vec![1]).unwrap();
        queue.enqueue(source, later, vec![2]).unwrap();
        let rebuilt = queue.rebuild_cutoff().unwrap();
        let payload = vec![3];
        let storage = payload.as_ptr();
        queue.enqueue(source, later, payload).unwrap();
        assert_eq!(queue.evidence(), Ok(QueueEvidence::OldestReceivedAt(first)));
        let retired = queue.dequeue().unwrap().unwrap();
        assert!(!retired.belongs_to(rebuilt));
        assert_eq!(queue.evidence(), Ok(QueueEvidence::OldestReceivedAt(later)));
        let unaffected = queue.dequeue().unwrap().unwrap();
        assert_eq!(unaffected.payload(), [2]);
        assert!(unaffected.belongs_to(peer));
        assert!(!unaffected.belongs_to(rebuilt));
        let accepted = queue.dequeue().unwrap().unwrap();
        assert!(accepted.belongs_to(rebuilt));
        assert_eq!(accepted.received_at(), later);
        let recovered_payload = accepted.into_payload();
        assert_eq!(recovered_payload.as_ptr(), storage);
        assert!(queue.dequeue().unwrap().is_none());
        queue.boundary.next_receipt = u64::MAX;
        assert_eq!(
            queue.enqueue(source, later, vec![4]),
            Err(DeliveryError::Lost(source, Loss::ReceiptOrderExhausted))
        );
    }
}
