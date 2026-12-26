//! Exchange-independent market data types shared by connectors and books.

mod action;
mod buffer;
mod instrument;
mod numeric;
mod snapshot;
mod view;

pub use action::{BookAction, BookActionKind};
pub(crate) use buffer::{BufferError, LevelBuffer, LevelWriter};
pub use instrument::{
    Instrument, InstrumentCatalog, InstrumentError, InstrumentId, InstrumentKey, Precision,
    Product, QuantityUnit, Venue,
};
pub(crate) use numeric::ScaleConversion;
pub use numeric::{Level, NumericError, Price, Quantity, Scale, Scales};
pub use snapshot::{SnapshotError, ValidatedSnapshot};
pub use view::{
    Freshness, FreshnessLimits, QueueEvidence, StaleReason, UnknownReason, Validity, ViewMetadata,
    ViewVersions,
};

/// A connection generation and the instrument writer's synchronization cycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CycleToken {
    pub connection_generation: u64,
    pub sync_cycle: u64,
}
