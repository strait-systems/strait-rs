//! Reusable contiguous storage for preflighted, bounded level batches.

use super::{Level, Price, Quantity};
use std::collections::TryReserveError;
use std::fmt;

pub(crate) struct LevelBuffer {
    levels: Vec<Level>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum BufferError {
    Capacity,
    Incomplete,
}

/// Only the buffer can create a writer or inspect the initialized batch.
pub(crate) struct LevelWriter<'a>(std::slice::IterMut<'a, Level>);

impl LevelWriter<'_> {
    #[inline]
    pub(crate) fn push(&mut self, level: Level) -> Result<(), BufferError> {
        *self.0.next().ok_or(BufferError::Capacity)? = level;
        Ok(())
    }
}

impl fmt::Debug for LevelBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LevelBuffer")
            .field("capacity", &self.levels.len())
            .finish()
    }
}

impl LevelBuffer {
    const PREFILL: Level = Level {
        price: Price::MIN_POSITIVE,
        quantity: Quantity::ZERO,
    };

    pub(crate) fn new(max_levels: usize) -> Result<Self, TryReserveError> {
        let mut levels = Vec::new();
        levels.try_reserve_exact(max_levels)?;

        // Best-effort write prefault without assuming a page size or a valid
        // all-zero Level. Expose the initialized slice to the optimizer barrier
        // so the setup writes are observable. Only the used prefix is exposed.
        levels.resize(max_levels, Self::PREFILL);
        std::hint::black_box(levels.as_slice());
        Ok(Self { levels })
    }

    /// Counts are in wire order. A failed batch leaves no readable prefix.
    /// Every successful reuse overwrites all returned slots, including after an error.
    #[inline(always)]
    pub(crate) fn build<E: From<BufferError>>(
        &mut self,
        [bid_count, ask_count]: [usize; 2],
        decode: impl FnOnce(&mut LevelWriter<'_>, &mut LevelWriter<'_>) -> Result<(), E>,
    ) -> Result<(&[Level], &[Level]), E> {
        let (bids, rest) = self
            .levels
            .split_at_mut_checked(bid_count)
            .ok_or(BufferError::Capacity)?;
        let asks = rest.get_mut(..ask_count).ok_or(BufferError::Capacity)?;
        let mut bid_writer = LevelWriter(bids.iter_mut());
        let mut ask_writer = LevelWriter(asks.iter_mut());
        decode(&mut bid_writer, &mut ask_writer)?;
        if bid_writer.0.len() != 0 || ask_writer.0.len() != 0 {
            return Err(BufferError::Incomplete.into());
        }
        Ok((bids, asks))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pre_touched_storage_reuses_its_allocation() {
        for count in [0, 1, 10_000] {
            let mut buffer = LevelBuffer::new(count).unwrap();
            let ptr = buffer.levels.as_ptr();
            let capacity = buffer.levels.capacity();
            for counts in [[count, 0], [0, count]] {
                let (bids, asks) = buffer
                    .build(counts, |bids, asks| {
                        for _ in 0..counts[0] {
                            bids.push(LevelBuffer::PREFILL)?;
                        }
                        for _ in 0..counts[1] {
                            asks.push(LevelBuffer::PREFILL)?;
                        }
                        Ok::<_, BufferError>(())
                    })
                    .unwrap();
                assert_eq!([bids.len(), asks.len()], counts);
                assert_eq!(buffer.levels.as_ptr(), ptr);
                assert_eq!(buffer.levels.capacity(), capacity);
            }
            assert!(!format!("{buffer:?}").contains("Level {"));
        }
    }

    #[test]
    fn failed_batches_cannot_expose_stale_slots_or_spill_into_the_other_side() {
        let mut buffer = LevelBuffer::new(2).unwrap();
        let level = LevelBuffer::PREFILL;
        for counts in [[usize::MAX, 1], [1, usize::MAX]] {
            assert_eq!(
                buffer.build(counts, |_, _| Ok::<_, BufferError>(())),
                Err(BufferError::Capacity)
            );
        }
        assert_eq!(
            buffer.build([1, 1], |bids, _| {
                bids.push(level)?;
                bids.push(level)
            }),
            Err(BufferError::Capacity)
        );
        assert_eq!(
            buffer.build([1, 1], |_, asks| asks.push(level)),
            Err(BufferError::Incomplete)
        );
        assert_eq!(
            buffer.build([1, 1], |bids, _| bids.push(level)),
            Err(BufferError::Incomplete)
        );
        let (bids, asks) = buffer.build([0, 1], |_, asks| asks.push(level)).unwrap();
        assert!(bids.is_empty());
        assert_eq!(asks, &[level]);
    }

    #[test]
    fn impossible_capacity_fails_before_touching_storage() {
        assert!(LevelBuffer::new(usize::MAX).is_err());
    }
}
