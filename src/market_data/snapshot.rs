//! Validation of borrowed order book snapshots.

use super::{Level, Scales};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot contains zero quantity")]
    ZeroQuantity,
    #[error("snapshot bids must strictly descend and asks strictly ascend")]
    PriceOrder,
    #[error("snapshot best bid must be below best ask")]
    LockedOrCrossed,
}

/// Best-first levels and their normalization scales, borrowed as one unit.
#[derive(Clone, Copy, Debug)]
pub struct ValidatedSnapshot<'a> {
    scales: Scales,
    bids: &'a [Level],
    asks: &'a [Level],
}

impl<'a> ValidatedSnapshot<'a> {
    /// Check both sides without sorting or copying. Empty sides are valid.
    pub fn new(
        scales: Scales,
        bids: &'a [Level],
        asks: &'a [Level],
    ) -> Result<Self, SnapshotError> {
        validate_side(bids, |prev, next| prev > next)?;
        validate_side(asks, |prev, next| prev < next)?;
        if let (Some(bid), Some(ask)) = (bids.first(), asks.first())
            && bid.price.units() >= ask.price.units()
        {
            return Err(SnapshotError::LockedOrCrossed);
        }
        Ok(Self { scales, bids, asks })
    }

    pub fn scales(&self) -> Scales {
        self.scales
    }

    pub fn bids(&self) -> &'a [Level] {
        self.bids
    }

    pub fn asks(&self) -> &'a [Level] {
        self.asks
    }
}

fn validate_side(
    side: &[Level],
    ordered: impl Fn(u128, u128) -> bool,
) -> Result<(), SnapshotError> {
    let Some((first, rest)) = side.split_first() else {
        return Ok(());
    };
    if first.quantity.units() == 0 {
        return Err(SnapshotError::ZeroQuantity);
    }
    let mut previous = first.price.units();
    for level in rest {
        if level.quantity.units() == 0 {
            return Err(SnapshotError::ZeroQuantity);
        }
        let price = level.price.units();
        if !ordered(previous, price) {
            return Err(SnapshotError::PriceOrder);
        }
        previous = price;
    }
    Ok(())
}
