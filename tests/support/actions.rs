use strait::market_data::{
    Instrument, InstrumentCatalog, InstrumentId, InstrumentKey, Level, Precision, Price, Product,
    Quantity, QuantityUnit, Scale, Scales, Venue,
};

pub fn context() -> (InstrumentCatalog<'static>, InstrumentId, Scales) {
    let mut catalog = InstrumentCatalog::new(1);
    let scales = Scales {
        price: Scale::new(2).unwrap(),
        quantity: Scale::new(3).unwrap(),
    };
    let id = catalog
        .register(Instrument {
            key: InstrumentKey {
                venue: Venue::Binance,
                product: Product::Spot,
                symbol: "BTCUSDT",
            },
            precision: Precision::new(scales, (1, -2), (1, -3)).unwrap(),
            quantity_unit: QuantityUnit::BaseAsset,
        })
        .unwrap();
    (catalog, id, scales)
}

pub fn level(price: i64, quantity: i64, scales: Scales) -> Level {
    Level {
        price: Price::from_sbe(price, -2, scales.price).unwrap(),
        quantity: Quantity::from_sbe(quantity, -3, scales.quantity).unwrap(),
    }
}
