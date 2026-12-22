//! Exchange-independent market data types shared by connectors and books.

mod numeric;

pub(crate) use numeric::ScaleConversion;
pub use numeric::{Level, NumericError, Price, Quantity, Scale, Scales};
