//! Local delivery and coordination within one pipeline. Product code owns protocol and recovery decisions.
//!
//! Pipeline setup validates the depth budget before reserving local FIFOs. The worker drives one bounded operation at a time.

mod execution;
pub mod queue;
mod reader;
mod slot;
mod writer;

pub use execution::{IdleStrategy, Phase, PhaseBudget, TurnBudget};
pub use reader::{DepthMessage, Reader, ReaderEvent};
use slot::ReaderSlot;
pub use writer::Writer;

use queue::{Limits, ReaderConfig, ReaderQueue};
use std::time::Instant;

/// Result of one control poll outside the depth FIFO.
///
/// A reader returns a [`ReaderEvent`] for its slot to handle. The slot and
/// writer return `Control<()>` because the worker only needs scheduling information.
///
/// Before reporting idle, register wakeups and recheck readiness. Signal
/// the worker with unpark when input or control work becomes ready.
#[derive(Debug)]
pub enum Control<Event> {
    /// One operation completed. The worker skips parking at the end of this round.
    Ready(Event),
    /// No work is ready and this poll contributes no deadline.
    Idle,
    /// No work is ready. Request another poll at this deadline or on an earlier wakeup.
    IdleUntil(Instant),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SetupError {
    #[error("a pipeline requires at least one depth reader")]
    NoReaders,
    #[error("reader {slot_index} exceeds the pipeline depth item budget")]
    ItemBudget { slot_index: usize },
    #[error("reader {slot_index} exceeds the pipeline depth byte budget")]
    ByteBudget { slot_index: usize },
    #[error("cannot reserve pipeline reader slots")]
    Allocation,
    #[error("cannot initialize reader {slot_index}: {source}")]
    Queue {
        slot_index: usize,
        #[source]
        source: queue::SetupError,
    },
}

/// Owns the local readers, their FIFOs and one writer. Configuration order fixes reader slots.
#[derive(Debug)]
pub struct Pipeline<R, W> {
    slots: Vec<ReaderSlot<R>>,
    writer: W,
    idle_strategy: IdleStrategy,
}

impl<R, W> Pipeline<R, W> {
    /// Call inside worker initialization, before starting reception. Failure drops
    /// all partially reserved queues without starting any readers.
    pub fn new(
        depth_budget: Limits,
        readers: Vec<(ReaderConfig, R)>,
        writer: W,
    ) -> Result<Self, SetupError> {
        if readers.is_empty() {
            return Err(SetupError::NoReaders);
        }
        // Subtract before reserving storage so even unrepresentable totals fail admission.
        let mut remaining = depth_budget;
        for (slot_index, (config, _)) in readers.iter().enumerate() {
            let share = config.limits();
            remaining.items = remaining
                .items
                .checked_sub(share.items)
                .ok_or(SetupError::ItemBudget { slot_index })?;
            remaining.retained_bytes = remaining
                .retained_bytes
                .checked_sub(share.retained_bytes)
                .ok_or(SetupError::ByteBudget { slot_index })?;
        }

        let mut slots = Vec::new();
        slots
            .try_reserve_exact(readers.len())
            .map_err(|_| SetupError::Allocation)?;
        for (slot_index, (config, reader)) in readers.into_iter().enumerate() {
            slots.push(ReaderSlot::reserve(slot_index, config, reader)?);
        }
        Ok(Self {
            slots,
            writer,
            idle_strategy: IdleStrategy::default(),
        })
    }

    /// Choose how every run entry point waits after an idle round. Defaults to parking.
    #[must_use]
    pub fn with_idle_strategy(mut self, strategy: IdleStrategy) -> Self {
        self.idle_strategy = strategy;
        self
    }

    /// Inspect admitted queues in slot order without replacing their shares.
    pub fn queues(&self) -> impl ExactSizeIterator<Item = &ReaderQueue> {
        self.slots.iter().map(ReaderSlot::queue)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(items: usize, retained_bytes: usize) -> Limits {
        Limits {
            items,
            retained_bytes,
        }
    }

    #[test]
    fn rejects_overcommit_before_reserving_any_fifo() {
        let maximum = usize::MAX;
        assert_eq!(
            Pipeline::<(), ()>::new(limits(1, 1), vec![], ()).unwrap_err(),
            SetupError::NoReaders
        );
        for (budget, first_share, expected) in [
            (
                limits(1, 2),
                limits(1, 1),
                SetupError::ItemBudget { slot_index: 1 },
            ),
            (
                limits(2, 1),
                limits(1, 1),
                SetupError::ByteBudget { slot_index: 1 },
            ),
            (
                limits(maximum, 2),
                limits(maximum, 1),
                SetupError::ItemBudget { slot_index: 1 },
            ),
            (
                limits(2, maximum),
                limits(1, maximum),
                SetupError::ByteBudget { slot_index: 1 },
            ),
        ] {
            let readers = [
                ReaderConfig::new(1, first_share).unwrap(),
                ReaderConfig::new(1, limits(1, 1)).unwrap(),
            ];
            assert_eq!(
                Pipeline::new(budget, readers.map(|config| (config, ())).into(), ()).unwrap_err(),
                expected
            );
        }
    }
}
