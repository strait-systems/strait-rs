//! Local level-2 order book state, aggregated by price level.
//!
//! Bounded bid/ask storage for snapshots and absolute updates after connector
//! sequence validation. No transport, sequence ownership or consumer publication.

use crate::market_data::{Level, Scales};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BookError {
    #[error("book capacity exceeded")]
    Capacity,
    #[error("normalization scales differ")]
    Scales,
    #[error("duplicate snapshot price")]
    Duplicate,
    #[error("snapshot prices must strictly descend for bids and ascend for asks")]
    SnapshotOrder,
    #[error("incremental prices must strictly descend for bids and ascend for asks")]
    UpdateOrder,
}

/// Bounded sorted-vector baseline, all admitted levels retained, no silent eviction.
/// Both sides ascend by price. Only the owner may borrow these slices.
#[derive(Debug)]
pub struct Book {
    scales: Scales,
    max_levels_per_side: usize,
    bids: Vec<Level>,
    asks: Vec<Level>,
}
impl Book {
    /// Preallocates and first-touches both sides. For NUMA locality, construct
    /// on the owning writer thread after setting its CPU affinity.
    pub fn new(scales: Scales, max_levels_per_side: usize) -> Result<Self, BookError> {
        if max_levels_per_side == 0 {
            return Err(BookError::Capacity);
        }
        fn allocate_and_prefault(n: usize) -> Result<Vec<Level>, BookError> {
            let mut v = Vec::new();
            v.try_reserve_exact(n).map_err(|_| BookError::Capacity)?;

            // Touch the backing pages without adding levels. Keep the writes
            // observable to the optimizer as a best-effort prefault, not a pin.
            let spare = v.spare_capacity_mut();
            spare.fill_with(std::mem::MaybeUninit::zeroed);
            std::hint::black_box(spare);
            Ok(v)
        }
        Ok(Self {
            scales,
            max_levels_per_side,
            bids: allocate_and_prefault(max_levels_per_side)?,
            asks: allocate_and_prefault(max_levels_per_side)?,
        })
    }
    pub fn bids(&self) -> &[Level] {
        &self.bids
    }
    pub fn asks(&self) -> &[Level] {
        &self.asks
    }
    pub fn best_bid(&self) -> Option<Level> {
        self.bids.last().copied()
    }
    pub fn best_ask(&self) -> Option<Level> {
        self.asks.first().copied()
    }

    /// Replace both sides from best-to-worst slices, as in [Self::update].
    /// Validate all prices, including zero-quantity entries, before clearing either side.
    pub fn replace(
        &mut self,
        scales: Scales,
        bids: &[Level],
        asks: &[Level],
    ) -> Result<(), BookError> {
        self.check_scales(scales)?;
        if bids.len() > self.max_levels_per_side || asks.len() > self.max_levels_per_side {
            return Err(BookError::Capacity);
        }
        check_order(bids, asks).map_err(|violation| match violation {
            OrderViolation::Repeated => BookError::Duplicate,
            OrderViolation::Reversed => BookError::SnapshotOrder,
        })?;

        // Both sides fit their reserved capacities. Only bids need reversing
        // to store both sides in ascending price order.
        self.bids.clear();
        self.bids.extend(
            bids.iter()
                .rev()
                .filter(|l| l.quantity.units() != 0)
                .copied(),
        );
        self.asks.clear();
        self.asks
            .extend(asks.iter().filter(|l| l.quantity.units() != 0).copied());
        Ok(())
    }

    /// Apply absolute quantities in best-to-worst order on each side.
    /// Strict order is a local admission rule. It excludes repeated prices, so
    /// each change contributes at most once to the final size of its side.
    /// The connector bounds the total input count, including deletions.
    /// The book checks both final side sizes before mutating either side.
    pub fn update(
        &mut self,
        scales: Scales,
        bids: &[Level],
        asks: &[Level],
    ) -> Result<(), BookError> {
        self.check_scales(scales)?;
        check_order(bids, asks).map_err(|_| BookError::UpdateOrder)?;
        for (side, changes) in [(&self.bids, bids), (&self.asks, asks)] {
            let mut count = side.len();
            for level in changes {
                let exists = find(side, level).is_ok();
                match (exists, level.quantity.units() == 0) {
                    (false, false) => count += 1,
                    (true, true) => count -= 1,
                    _ => {}
                }
            }
            if count > self.max_levels_per_side {
                return Err(BookError::Capacity);
            }
        }
        apply(&mut self.bids, bids);
        apply(&mut self.asks, asks);
        Ok(())
    }
    fn check_scales(&self, scales: Scales) -> Result<(), BookError> {
        if self.scales != scales {
            Err(BookError::Scales)
        } else {
            Ok(())
        }
    }
}
fn find(side: &[Level], value: &Level) -> Result<usize, usize> {
    side.binary_search_by_key(&value.price.units(), |l| l.price.units())
}

enum OrderViolation {
    Repeated,
    Reversed,
}

fn check_order(bids: &[Level], asks: &[Level]) -> Result<(), OrderViolation> {
    let invalid = bids
        .windows(2)
        .find(|pair| pair[0].price.units() <= pair[1].price.units())
        .or_else(|| {
            asks.windows(2)
                .find(|pair| pair[0].price.units() >= pair[1].price.units())
        });
    match invalid {
        None => Ok(()),
        Some(pair) if pair[0].price == pair[1].price => Err(OrderViolation::Repeated),
        Some(_) => Err(OrderViolation::Reversed),
    }
}

fn apply(side: &mut Vec<Level>, changes: &[Level]) {
    // Delete first: final-size admission also bounds temporary storage.
    for level in changes.iter().filter(|l| l.quantity.units() == 0) {
        if let Ok(index) = find(side, level) {
            side.remove(index);
        }
    }
    for level in changes.iter().filter(|l| l.quantity.units() != 0) {
        match find(side, level) {
            Ok(index) => side[index] = *level,
            Err(index) => side.insert(index, *level),
        }
    }
}
