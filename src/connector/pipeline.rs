//! Local delivery and coordination within one pipeline. Product code owns protocol and recovery decisions.
//!
//! Pipeline setup validates the depth budget before reserving local FIFOs. Pipeline execution remains planned.

mod buffer;
mod control;
mod execution;
pub mod queue;

use queue::{Limits, ReaderConfig, ReaderQueue};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SetupError {
    #[error("a pipeline requires at least one depth reader")]
    NoReaders,
    #[error("reader {reader} exceeds the pipeline depth item budget")]
    ItemBudget { reader: usize },
    #[error("reader {reader} exceeds the pipeline depth byte budget")]
    ByteBudget { reader: usize },
    #[error("cannot reserve pipeline reader slots")]
    Allocation,
    #[error("cannot initialize reader {reader}: {source}")]
    Queue {
        reader: usize,
        #[source]
        source: queue::SetupError,
    },
}

/// Owns the local depth queues for one worker. Configuration order fixes reader slots.
#[derive(Debug)]
pub struct Pipeline {
    queues: Vec<ReaderQueue>,
}

impl Pipeline {
    /// Call inside worker initialization, before starting reception. Failure drops
    /// all partially reserved queues without starting any readers.
    pub fn new(depth_budget: Limits, readers: &[ReaderConfig]) -> Result<Self, SetupError> {
        if readers.is_empty() {
            return Err(SetupError::NoReaders);
        }
        // Subtract before reserving storage so even unrepresentable totals fail admission.
        let mut remaining = depth_budget;
        for (reader, config) in readers.iter().enumerate() {
            let share = config.limits();
            remaining.items = remaining
                .items
                .checked_sub(share.items)
                .ok_or(SetupError::ItemBudget { reader })?;
            remaining.retained_bytes = remaining
                .retained_bytes
                .checked_sub(share.retained_bytes)
                .ok_or(SetupError::ByteBudget { reader })?;
        }

        let mut queues = Vec::new();
        queues
            .try_reserve_exact(readers.len())
            .map_err(|_| SetupError::Allocation)?;
        for (reader, config) in readers.iter().enumerate() {
            queues.push(
                ReaderQueue::reserve(reader, *config)
                    .map_err(|source| SetupError::Queue { reader, source })?,
            );
        }
        Ok(Self { queues })
    }

    /// Inspect queues in slot order without allowing replacement of admitted shares.
    pub fn queues(&self) -> &[ReaderQueue] {
        &self.queues
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use queue::Source;

    fn limits(items: usize, retained_bytes: usize) -> Limits {
        Limits {
            items,
            retained_bytes,
        }
    }

    #[test]
    fn exact_fit_preserves_slots_generations_and_individual_shares() {
        let readers = [
            ReaderConfig::new(17, limits(1, 4)).unwrap(),
            ReaderConfig::new(3, limits(2, 5)).unwrap(),
        ];
        let mut pipeline = Pipeline::new(limits(3, 9), &readers).unwrap();
        let now = std::time::Instant::now();
        for (reader, generation, bytes) in [(0, 17, 1), (1, 3, 5)] {
            let source = Source { reader, generation };
            let queue = &mut pipeline.queues[reader];
            queue.enqueue(source, now, vec![0; bytes]).unwrap();
            assert!(!queue.can_receive());
        }
        assert_eq!(pipeline.queues().len(), 2);
    }

    #[test]
    fn rejects_overcommit_before_reserving_any_fifo() {
        let maximum = usize::MAX;
        assert_eq!(
            Pipeline::new(limits(1, 1), &[]).unwrap_err(),
            SetupError::NoReaders
        );
        for (budget, first_share, expected) in [
            (
                limits(1, 2),
                limits(1, 1),
                SetupError::ItemBudget { reader: 1 },
            ),
            (
                limits(2, 1),
                limits(1, 1),
                SetupError::ByteBudget { reader: 1 },
            ),
            (
                limits(maximum, 2),
                limits(maximum, 1),
                SetupError::ItemBudget { reader: 1 },
            ),
            (
                limits(2, maximum),
                limits(1, maximum),
                SetupError::ByteBudget { reader: 1 },
            ),
        ] {
            let readers = [
                ReaderConfig::new(1, first_share).unwrap(),
                ReaderConfig::new(1, limits(1, 1)).unwrap(),
            ];
            assert_eq!(Pipeline::new(budget, &readers).unwrap_err(), expected);
        }
    }
}
