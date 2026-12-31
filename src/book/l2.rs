//! Bounded L2 storage for one instrument. The writer owns sequence and recovery.

use crate::market_data::{BookAction, BookActionKind, InstrumentId, Level, Price, Scales};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BookError {
    #[error("expected 1 <= depth <= max_levels_per_side <= {MAX_LEVELS_PER_SIDE}")]
    InvalidConfig,
    #[error("unavailable per-side storage")]
    Reservation,
    #[error("instrument mismatch")]
    Instrument,
    #[error("normalization scales mismatch")]
    Scales,
    #[error("a replacement snapshot is required")]
    SnapshotRequired,
    #[error("per-side level limit exceeded")]
    Capacity,
    #[error("insufficient snapshot coverage for the configured depth")]
    InsufficientDepth,
    #[error("final spread is locked or crossed")]
    LockedOrCrossed,
}

/// Per-side allocation ceiling for one book, independent of venue limits.
const MAX_LEVELS_PER_SIDE: usize = 5_000;

/// Storage and view sizes validated once by [`Book::new`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BookConfig {
    /// Number of best levels required and exposed on each side.
    pub depth: usize,
    /// Per-side reservation and insertion limit, from `depth` through 5,000.
    pub max_levels_per_side: usize,
}

impl Default for BookConfig {
    fn default() -> Self {
        Self {
            depth: 50,
            max_levels_per_side: 2_048,
        }
    }
}

/// Prices covered by the last replacement, independent of later deletions.
#[derive(Debug)]
struct SnapshotBounds {
    bid_floor: Price,
    ask_ceiling: Price,
}

/// Writer-local borrow of the configured depth per side, valid until the next mutation.
/// The writer must copy any levels that cross a publication boundary.
pub struct TopLevels<'book> {
    bids: &'book [Level],
    asks: &'book [Level],
}

impl TopLevels<'_> {
    /// Iterate from highest bid to lowest.
    pub fn bids(&self) -> impl ExactSizeIterator<Item = &Level> {
        self.bids.iter().rev()
    }

    /// Iterate from lowest ask to highest.
    pub fn asks(&self) -> impl ExactSizeIterator<Item = &Level> {
        self.asks.iter().rev()
    }
}

/// Writer-local storage. Each side runs worst to best so changes near the
/// spread move fewer levels. Only snapshot-covered prices are retained.
#[derive(Debug)]
pub struct Book {
    instrument: InstrumentId,
    scales: Scales,
    config: BookConfig,
    bids: Vec<Level>,
    asks: Vec<Level>,
    /// Absent until a replacement succeeds, and cleared on invalidation.
    bounds: Option<SnapshotBounds>,
}

impl Book {
    /// Validate fixed limits before reserving both sides. The writer must
    /// supply a contiguous best-first snapshot and sequence subsequent updates.
    pub fn new(
        instrument: InstrumentId,
        scales: Scales,
        config: BookConfig,
    ) -> Result<Self, BookError> {
        if config.depth == 0
            || config.depth > config.max_levels_per_side
            || config.max_levels_per_side > MAX_LEVELS_PER_SIDE
        {
            return Err(BookError::InvalidConfig);
        }
        let reserve = || {
            let mut levels = Vec::new();
            levels
                .try_reserve_exact(config.max_levels_per_side)
                .map_err(|_| BookError::Reservation)?;
            Ok(levels)
        };
        Ok(Self {
            instrument,
            scales,
            config,
            bids: reserve()?,
            asks: reserve()?,
            bounds: None,
        })
    }

    /// Discard continuity on a writer reset, retaining both allocations.
    pub fn invalidate(&mut self) {
        self.bounds = None;
        self.bids.clear();
        self.asks.clear();
    }

    /// Apply one borrowed action synchronously. Any failure discards both
    /// sides and requires a new snapshot before further updates.
    pub fn apply(&mut self, action: BookAction<'_>) -> Result<(), BookError> {
        let result = self.apply_inner(action);
        if result.is_err() {
            self.invalidate();
        }
        result
    }

    /// Check context before touching levels. Only updates need a spread
    /// check here because snapshot construction already proved it.
    fn apply_inner(&mut self, action: BookAction<'_>) -> Result<(), BookError> {
        if action.instrument() != self.instrument {
            return Err(BookError::Instrument);
        }
        if action.scales() != self.scales {
            return Err(BookError::Scales);
        }
        let BookConfig {
            depth,
            max_levels_per_side,
        } = self.config;
        match action.kind() {
            BookActionKind::Replace => {
                if action.bids().len() > max_levels_per_side
                    || action.asks().len() > max_levels_per_side
                {
                    return Err(BookError::Capacity);
                }
                self.bounds = Some(SnapshotBounds {
                    bid_floor: snapshot_boundary(action.bids(), depth)?,
                    ask_ceiling: snapshot_boundary(action.asks(), depth)?,
                });
                self.bids.clear();
                self.asks.clear();
                self.bids.extend(action.bids().iter().rev().copied());
                self.asks.extend(action.asks().iter().rev().copied());
            }
            BookActionKind::Update => {
                let bounds = self.bounds.as_ref().ok_or(BookError::SnapshotRequired)?;
                let bids = action
                    .bids()
                    .iter()
                    .filter(|change| change.price.units() >= bounds.bid_floor.units());
                let asks = action
                    .asks()
                    .iter()
                    .filter(|change| change.price.units() <= bounds.ask_ceiling.units());
                update_side(&mut self.bids, bids, max_levels_per_side, |price| price)?;
                update_side(&mut self.asks, asks, max_levels_per_side, std::cmp::Reverse)?;
                // Temporary depth loss within an ordered batch is allowed.
                if self.bids.len().min(self.asks.len()) < depth {
                    return Err(BookError::InsufficientDepth);
                }
                if let (Some(bid), Some(ask)) = (self.best_bid(), self.best_ask())
                    && bid.price.units() >= ask.price.units()
                {
                    return Err(BookError::LockedOrCrossed);
                }
            }
        }
        Ok(())
    }

    /// Storage initialization only. The writer determines validity and freshness.
    pub fn has_snapshot(&self) -> bool {
        self.bounds.is_some()
    }

    /// Borrow both covered prefixes in constant time after initialization.
    pub fn top_levels(&self) -> Option<TopLevels<'_>> {
        let depth = self.config.depth;
        Some(TopLevels {
            bids: self.bids.get(self.bids.len().checked_sub(depth)?..)?,
            asks: self.asks.get(self.asks.len().checked_sub(depth)?..)?,
        })
    }

    /// Borrow retained bids in best-first order.
    pub fn bids(&self) -> impl ExactSizeIterator<Item = &Level> {
        self.bids.iter().rev()
    }

    /// Borrow retained asks in best-first order.
    pub fn asks(&self) -> impl ExactSizeIterator<Item = &Level> {
        self.asks.iter().rev()
    }

    pub fn best_bid(&self) -> Option<Level> {
        self.bids.last().copied()
    }

    pub fn best_ask(&self) -> Option<Level> {
        self.asks.last().copied()
    }
}

/// The worst snapshot price bounds coverage even after its level disappears.
fn snapshot_boundary(side: &[Level], depth: usize) -> Result<Price, BookError> {
    if side.len() < depth {
        return Err(BookError::InsufficientDepth);
    }

    side.last()
        .map(|level| level.price)
        .ok_or(BookError::InsufficientDepth)
}

/// Search once per change, preserving repeated prices and missing deletes.
/// Search indices remain valid until the immediately following mutation.
fn update_side<'input, Key: Ord>(
    levels: &mut Vec<Level>,
    changes: impl IntoIterator<Item = &'input Level>,
    max_levels_per_side: usize,
    key: impl Fn(u128) -> Key,
) -> Result<(), BookError> {
    for change in changes {
        let index = levels
            .binary_search_by_key(&key(change.price.units()), |level| key(level.price.units()));
        match (index, change.quantity.units() == 0) {
            (Ok(position), true) => {
                levels.remove(position);
            }
            (Ok(position), false) => levels[position] = *change,
            (Err(_), true) => {}
            (Err(_), false) if levels.len() >= max_levels_per_side => {
                return Err(BookError::Capacity);
            }
            (Err(position), false) => levels.insert(position, *change),
        }
    }
    Ok(())
}
