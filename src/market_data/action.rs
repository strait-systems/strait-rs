//! Borrowed input to one synchronous L2 operation.

use super::{InstrumentId, Level, Scales, ValidatedSnapshot};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BookActionKind {
    /// Replace both sides completely. A snapshot may encode empty sides.
    /// The receiving book enforces its configured minimum depth.
    Replace,
    /// Set absolute quantities in input order. Zero removes the price, even
    /// if already absent. Unmentioned prices retain their previous quantity.
    Update,
}

/// One complete batch for a catalog-local instrument. The connector bounds
/// input sizes and supplies the actual normalization scales. The receiving
/// book must check both ID and scales against its context before mutation.
/// Sequence, cycle and receipt timing stay with the instrument writer.
#[derive(Clone, Copy, Debug)]
pub struct BookAction<'a> {
    kind: BookActionKind,
    instrument: InstrumentId,
    scales: Scales,
    bids: &'a [Level],
    asks: &'a [Level],
}

impl<'a> BookAction<'a> {
    /// Bind an already validated snapshot to its instrument in constant time.
    pub fn snapshot(instrument: InstrumentId, snapshot: ValidatedSnapshot<'a>) -> Self {
        Self {
            kind: BookActionKind::Replace,
            instrument,
            scales: snapshot.scales(),
            bids: snapshot.bids(),
            asks: snapshot.asks(),
        }
    }

    /// Preserve each side's order, including repeated prices and deletions.
    /// Evaluate the resulting spread only after applying the entire batch.
    pub fn update(
        instrument: InstrumentId,
        scales: Scales,
        bids: &'a [Level],
        asks: &'a [Level],
    ) -> Self {
        Self {
            kind: BookActionKind::Update,
            instrument,
            scales,
            bids,
            asks,
        }
    }

    pub fn kind(&self) -> BookActionKind {
        self.kind
    }

    pub fn instrument(&self) -> InstrumentId {
        self.instrument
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
