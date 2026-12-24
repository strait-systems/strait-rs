//! Setup-time identity resolution. Keep each catalog alive with its writers.

use super::{NumericError, Price, Quantity, Scales};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Venue {
    Binance,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Product {
    Spot,
    UsdmPerpetual,
}

/// Exact venue spelling. The connector verifies membership in the product listing.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct InstrumentKey<'a> {
    pub venue: Venue,
    pub product: Product,
    pub symbol: &'a str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuantityUnit {
    BaseAsset,
    Contracts,
}

/// Positive tick and step expressed in the enclosing scales.
/// Construct both from decimal inputs before discarding their source exponents.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Precision {
    scales: Scales,
    tick: Price,
    step: Quantity,
}

impl Precision {
    /// Each pair represents mantissa times ten raised to the exponent.
    pub fn new(scales: Scales, tick: (i64, i8), step: (i64, i8)) -> Result<Self, NumericError> {
        let tick = Price::from_sbe(tick.0, tick.1, scales.price)?;
        let step = Quantity::from_sbe(step.0, step.1, scales.quantity)?;
        if step.units() == 0 {
            return Err(NumericError::InvalidValue);
        }
        Ok(Self { scales, tick, step })
    }

    pub fn scales(self) -> Scales {
        self.scales
    }
    pub fn tick(self) -> Price {
        self.tick
    }
    pub fn step(self) -> Quantity {
        self.step
    }
}

/// Compact runtime identifier assigned in registration order.
///
/// Stable only within the issuing [`InstrumentCatalog`]. IDs may change or
/// be reused after a restart or rebuild. Persist the venue, product and symbol
/// from [`InstrumentKey`] and resolve them again in the new catalog.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct InstrumentId(u32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Instrument<'a> {
    pub key: InstrumentKey<'a>,
    pub quantity_unit: QuantityUnit,
    pub precision: Precision,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InstrumentError {
    #[error("invalid venue symbol")]
    InvalidSymbol,
    #[error("spot quantity must use base asset units")]
    InvalidUnit,
    #[error("instrument metadata changed, rebuild required")]
    MetadataConflict,
    #[error("instrument catalog entry limit reached")]
    Capacity,
    #[error("failed to reserve instrument catalog storage")]
    AllocationFailed,
}

/// Append-only setup table. Symbols borrow configuration storage. Linear key
/// lookup and vector growth occur only during setup. Retain IDs for updates.
pub struct InstrumentCatalog<'a> {
    entries: Vec<Instrument<'a>>,
    limit: u32,
}

impl<'a> InstrumentCatalog<'a> {
    pub fn new(limit: u32) -> Self {
        Self {
            entries: Vec::new(),
            limit,
        }
    }

    /// Resolve identical declarations idempotently, even at capacity.
    pub fn register(
        &mut self,
        instrument: Instrument<'a>,
    ) -> Result<InstrumentId, InstrumentError> {
        let key = instrument.key;
        if key.symbol.is_empty()
            || key.symbol.len() > 255
            || key
                .symbol
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(InstrumentError::InvalidSymbol);
        }
        if key.product == Product::Spot && instrument.quantity_unit != QuantityUnit::BaseAsset {
            return Err(InstrumentError::InvalidUnit);
        }
        if let Some(index) = self.entries.iter().position(|entry| entry.key == key) {
            if self.entries.get(index) != Some(&instrument) {
                return Err(InstrumentError::MetadataConflict);
            }
            return u32::try_from(index)
                .map(InstrumentId)
                .map_err(|_| InstrumentError::Capacity);
        }
        let id = u32::try_from(self.entries.len()).map_err(|_| InstrumentError::Capacity)?;
        if id >= self.limit {
            return Err(InstrumentError::Capacity);
        }
        if self.entries.len() == self.entries.capacity() {
            // Double storage on demand, capping the last request at the entry limit.
            let additional = id.max(1).min(self.limit - id);
            let additional =
                usize::try_from(additional).map_err(|_| InstrumentError::AllocationFailed)?;
            self.entries
                .try_reserve_exact(additional)
                .map_err(|_| InstrumentError::AllocationFailed)?;
        }
        self.entries.push(instrument);
        Ok(InstrumentId(id))
    }

    /// Only pass IDs issued by this catalog. The index carries no generation.
    pub fn get(&self, id: InstrumentId) -> Option<&Instrument<'a>> {
        self.entries.get(usize::try_from(id.0).ok()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_data::Scale;

    fn spot() -> Instrument<'static> {
        let scales = Scales {
            price: Scale::new(2).unwrap(),
            quantity: Scale::new(5).unwrap(),
        };
        Instrument {
            key: InstrumentKey {
                venue: Venue::Binance,
                product: Product::Spot,
                symbol: "BTCUSDT",
            },
            quantity_unit: QuantityUnit::BaseAsset,
            precision: Precision::new(scales, (1, -1), (1, -3)).unwrap(),
        }
    }

    #[test]
    fn catalog_preserves_distinct_keys_and_ids_at_capacity() {
        let mut catalog = InstrumentCatalog::new(3);
        let mut future = spot();
        future.key.product = Product::UsdmPerpetual;
        let mut eth = spot();
        eth.key.symbol = "ETHUSDT";
        let entries = [spot(), future, eth].map(|item| (catalog.register(item).unwrap(), item));

        future.key.symbol = "ETHUSDT";
        assert_eq!(catalog.register(future), Err(InstrumentError::Capacity));
        for (id, item) in entries {
            assert_eq!(catalog.get(id), Some(&item));
            assert_eq!(catalog.register(item), Ok(id));
        }
    }

    #[test]
    fn metadata_conflicts_preserve_the_original() {
        let mut catalog = InstrumentCatalog::new(1);
        let mut future = spot();
        future.key.product = Product::UsdmPerpetual;
        let id = catalog.register(future).unwrap();
        let scales = future.precision.scales();
        let finer = Scales {
            price: Scale::new(3).unwrap(),
            ..scales
        };
        for changed in [
            Instrument {
                precision: Precision::new(finer, (1, -2), (1, -3)).unwrap(),
                ..future
            },
            Instrument {
                precision: Precision::new(scales, (2, -1), (1, -3)).unwrap(),
                ..future
            },
            Instrument {
                precision: Precision::new(scales, (1, -1), (2, -3)).unwrap(),
                ..future
            },
            Instrument {
                quantity_unit: QuantityUnit::Contracts,
                ..future
            },
        ] {
            assert_eq!(
                catalog.register(changed),
                Err(InstrumentError::MetadataConflict)
            );
            assert_eq!(catalog.get(id), Some(&future));
        }
    }

    #[test]
    fn increments_must_be_positive_and_exact() {
        let scales = spot().precision.scales();
        assert_eq!(spot().precision.tick().units(), 10);
        assert_eq!(spot().precision.step().units(), 100);
        for (tick, step, error) in [
            ((0, 0), (1, 0), NumericError::InvalidValue),
            ((1, 0), (0, 0), NumericError::InvalidValue),
            ((1, -3), (1, 0), NumericError::PrecisionLoss),
            ((1, 0), (1, -6), NumericError::PrecisionLoss),
        ] {
            assert_eq!(Precision::new(scales, tick, step), Err(error));
        }
    }

    #[test]
    fn invalid_setup_does_not_consume_capacity() {
        assert_eq!(
            InstrumentCatalog::new(0).register(spot()),
            Err(InstrumentError::Capacity)
        );
        let oversized = "é".repeat(128);
        let longest = format!("{}A", "é".repeat(127));
        let mut catalog = InstrumentCatalog::new(1);
        for symbol in ["", "BTC USDT", "BTC\0", &oversized] {
            let mut invalid = spot();
            invalid.key.symbol = symbol;
            assert_eq!(
                catalog.register(invalid),
                Err(InstrumentError::InvalidSymbol)
            );
        }
        let invalid = Instrument {
            quantity_unit: QuantityUnit::Contracts,
            ..spot()
        };
        assert_eq!(catalog.register(invalid), Err(InstrumentError::InvalidUnit));
        let mut valid = spot();
        valid.key.symbol = &longest;
        assert!(catalog.register(valid).is_ok());
    }
}
