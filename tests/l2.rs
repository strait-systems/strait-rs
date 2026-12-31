#[path = "support/actions.rs"]
mod actions;

use actions::{context, level};
use std::collections::BTreeMap;
use strait::book::l2::{Book, BookConfig, BookError};
use strait::market_data::{
    BookAction, BookActionKind, InstrumentCatalog, Level, Price, Product, Quantity, Scale, Scales,
    ValidatedSnapshot,
};

/// Independent exact price-to-quantity model for admitted actions.
struct Reference {
    depth: usize,
    /// Inclusive bid floor and ask ceiling derived from the replacement maps.
    bounds: Option<(u128, u128)>,
    bids: BTreeMap<u128, u128>,
    asks: BTreeMap<u128, u128>,
}

fn units(level: &Level) -> (u128, u128) {
    (level.price.units(), level.quantity.units())
}

impl Reference {
    /// Start with no covered positive prices until the first snapshot.
    fn new(depth: usize) -> Self {
        Self {
            depth,
            bounds: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    /// Rebuild or update both maps and compare the entire best-first state.
    fn replay(&mut self, book: &mut Book, action: BookAction<'_>) {
        book.apply(action).unwrap();
        if action.kind() == BookActionKind::Replace {
            self.bids.clear();
            self.asks.clear();
        }
        for (side, changes) in [
            (&mut self.bids, action.bids()),
            (&mut self.asks, action.asks()),
        ] {
            for (price, quantity) in changes.iter().map(units) {
                if quantity == 0 {
                    side.remove(&price);
                } else {
                    side.insert(price, quantity);
                }
            }
        }
        // Apply every change before trimming the maps to the last snapshot.
        if action.kind() == BookActionKind::Replace {
            self.bounds = Some((
                *self.bids.keys().next().unwrap(),
                *self.asks.keys().next_back().unwrap(),
            ));
        } else {
            let (bid_floor, ask_ceiling) = self.bounds.unwrap();
            self.bids.retain(|price, _| *price >= bid_floor);
            self.asks.retain(|price, _| *price <= ask_ceiling);
        }
        assert!(book.has_snapshot());
        let view = book.top_levels().unwrap();
        let entry = |(&price, &quantity): (&u128, &u128)| (price, quantity);
        assert_eq!(
            book.best_bid().as_ref().map(units),
            self.bids.last_key_value().map(entry)
        );
        assert_eq!(
            book.best_ask().as_ref().map(units),
            self.asks.first_key_value().map(entry)
        );
        assert!(
            view.bids()
                .map(units)
                .eq(self.bids.iter().rev().take(self.depth).map(entry))
        );
        assert!(
            view.asks()
                .map(units)
                .eq(self.asks.iter().take(self.depth).map(entry))
        );
        assert!(book.bids().map(units).eq(self.bids.iter().rev().map(entry)));
        assert!(book.asks().map(units).eq(self.asks.iter().map(entry)));
    }
}

#[test]
fn replay_replacements_and_unordered_changes() {
    let (_catalog, instrument, scales) = context();
    let config = BookConfig::default();
    let mut book = Book::new(instrument, scales, config).unwrap();
    let mut reference = Reference::new(config.depth);
    let at = |price, quantity| level(price, quantity, scales);
    let bids: Vec<_> = (1..=99).rev().map(|price| at(price, 1)).collect();
    let asks: Vec<_> = (101..=220)
        .filter(|&price| price != 102)
        .map(|price| at(price, 2))
        .collect();
    let snapshot = BookAction::snapshot(
        instrument,
        ValidatedSnapshot::new(scales, &bids, &asks).unwrap(),
    );
    reference.replay(&mut book, snapshot);
    // The first bid crosses the old ask until the ask side is applied.
    reference.replay(
        &mut book,
        BookAction::update(
            instrument,
            scales,
            &[at(102, 3), at(99, 0), at(102, 0), at(102, i64::MAX)],
            &[at(105, 5), at(101, 0), at(101, 0)],
        ),
    );
    let narrower = BookAction::snapshot(
        instrument,
        ValidatedSnapshot::new(scales, &bids[..80], &asks[..80]).unwrap(),
    );
    // Only the wider snapshot covers 19 and 182. Delete and restore both
    // boundary levels to verify that losing a level never moves its limit.
    for replacement in [narrower, snapshot] {
        reference.replay(&mut book, replacement);
        reference.replay(
            &mut book,
            BookAction::update(
                instrument,
                scales,
                &[at(20, 0), at(19, 3)],
                &[at(181, 0), at(182, 4)],
            ),
        );
        reference.replay(
            &mut book,
            BookAction::update(instrument, scales, &[at(20, 7)], &[at(181, 8)]),
        );
    }
    let mut seed = 0x51a7_u64;
    let mut changes = |base| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (0..(seed >> 60))
            .map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                at(base + ((seed >> 32) % 64) as i64, (seed >> 61) as i64)
            })
            .collect::<Vec<_>>()
    };
    for iteration in 0..2048 {
        if iteration % 257 == 256 {
            let replacement = if iteration % 2 == 0 {
                narrower
            } else {
                snapshot
            };
            reference.replay(&mut book, replacement);
        }
        // Alternate changes near the spread with changes spanning the price limits.
        let (bid_base, ask_base) = if iteration % 2 == 0 {
            (36, 100)
        } else {
            (1, 160)
        };
        reference.replay(
            &mut book,
            BookAction::update(instrument, scales, &changes(bid_base), &changes(ask_base)),
        );
    }
}

#[test]
fn replay_full_snapshot_and_two_sided_burst_with_wide_units() {
    let (_catalog, instrument, scales) = context();
    let config = BookConfig {
        depth: 100,
        max_levels_per_side: 5000,
    };
    let mut book = Book::new(instrument, scales, config).unwrap();
    let mut reference = Reference::new(config.depth);
    let wide = |offset, quantity| Level {
        price: Price::from_sbe(i64::MAX - offset, 0, scales.price).unwrap(),
        quantity: Quantity::from_sbe(quantity, 0, scales.quantity).unwrap(),
    };
    let bids: Vec<_> = (5000..10000).map(|offset| wide(offset, 1)).collect();
    let asks: Vec<_> = (0..5000).rev().map(|offset| wide(offset, 1)).collect();
    reference.replay(
        &mut book,
        BookAction::snapshot(
            instrument,
            ValidatedSnapshot::new(scales, &bids, &asks).unwrap(),
        ),
    );
    let changes: Vec<_> = (4936..5064).map(|offset| wide(offset, i64::MAX)).collect();
    reference.replay(
        &mut book,
        BookAction::update(instrument, scales, &changes[64..], &changes[..64]),
    );
}

#[test]
fn failure_discards_both_sides_until_replacement() {
    let (catalog, instrument, scales) = context();
    let mut products = InstrumentCatalog::new(2);
    let mut definition = *catalog.get(instrument).unwrap();
    let spot = products.register(definition).unwrap();
    definition.key.product = Product::UsdmPerpetual;
    let perpetual = products.register(definition).unwrap();
    let mut book = Book::new(spot, scales, BookConfig::default()).unwrap();
    let bids: Vec<_> = (1..=50)
        .rev()
        .map(|price| level(price, 1, scales))
        .collect();
    let asks: Vec<_> = (100..=2148).map(|price| level(price, 2, scales)).collect();
    let snapshot = BookAction::snapshot(
        spot,
        ValidatedSnapshot::new(scales, &bids, &asks[..2048]).unwrap(),
    );
    let update = BookAction::update(spot, scales, &bids, &asks);
    assert_eq!(book.apply(update), Err(BookError::SnapshotRequired));
    let different = Scale::new(4).unwrap();
    let mut reject = |action: BookAction<'_>, error| {
        book.apply(snapshot).unwrap();
        assert_eq!(book.apply(action), Err(error));
        assert!(!book.has_snapshot());
        assert_eq!((book.bids().len(), book.asks().len()), (0, 0));
        assert_eq!(book.apply(update), Err(BookError::SnapshotRequired));
    };
    reject(
        BookAction::update(perpetual, scales, &[], &[]),
        BookError::Instrument,
    );
    for wrong in [
        Scales {
            price: different,
            ..scales
        },
        Scales {
            quantity: different,
            ..scales
        },
    ] {
        reject(BookAction::update(spot, wrong, &[], &[]), BookError::Scales);
    }
    reject(
        BookAction::snapshot(spot, ValidatedSnapshot::new(scales, &[], &[]).unwrap()),
        BookError::InsufficientDepth,
    );
    reject(
        BookAction::snapshot(spot, ValidatedSnapshot::new(scales, &bids, &asks).unwrap()),
        BookError::Capacity,
    );
    // An insertion at capacity fails even when a later deletion would free space.
    reject(
        BookAction::update(
            spot,
            scales,
            &[level(50, 3, scales)],
            &[level(99, 2, scales), level(100, 0, scales)],
        ),
        BookError::Capacity,
    );
    for price in [100, 101] {
        reject(
            BookAction::update(spot, scales, &[level(price, 1, scales)], &[]),
            BookError::LockedOrCrossed,
        );
    }
    book.apply(snapshot).unwrap();
    book.apply(BookAction::update(
        spot,
        scales,
        &[],
        &[level(100, 0, scales), level(99, 2, scales)],
    ))
    .unwrap();
    assert_eq!(book.best_ask(), Some(level(99, 2, scales)));
    book.invalidate();
    assert_eq!(book.apply(update), Err(BookError::SnapshotRequired));
}

#[test]
fn top_levels_use_fixed_inclusive_bounds_until_replacement() {
    let (_catalog, instrument, scales) = context();
    let mut book = Book::new(instrument, scales, BookConfig::default()).unwrap();
    let at = |price, quantity| level(price, quantity, scales);
    let bids: Vec<_> = (100..=150).rev().map(|price| at(price, 1)).collect();
    let asks: Vec<_> = (200..=250).map(|price| at(price, 2)).collect();
    let snapshot = BookAction::snapshot(
        instrument,
        ValidatedSnapshot::new(scales, &bids, &asks).unwrap(),
    );
    assert!(book.top_levels().is_none());
    book.apply(snapshot).unwrap();
    let view = book.top_levels().unwrap();
    assert!(view.bids().eq(&bids[..50]));
    assert!(view.asks().eq(&asks[..50]));

    // Removing a boundary level does not move the original price boundary.
    book.apply(BookAction::update(
        instrument,
        scales,
        &[at(100, 0), at(99, 3)],
        &[at(250, 0), at(251, 4)],
    ))
    .unwrap();
    assert_eq!((book.bids().len(), book.asks().len()), (50, 50));
    book.apply(BookAction::update(
        instrument,
        scales,
        &[at(150, 0), at(100, 7)],
        &[at(200, 0), at(250, 8)],
    ))
    .unwrap();
    let view = book.top_levels().unwrap();
    assert_eq!(view.bids().last(), Some(&at(100, 7)));
    assert_eq!(view.asks().last(), Some(&at(250, 8)));

    // Neither side can use out-of-range prices to fill a missing level.
    let bid_loss = [at(150, 0), at(149, 0), at(99, 3)];
    let ask_loss = [at(200, 0), at(201, 0), at(251, 4)];
    for (removed_bids, removed_asks) in [(&bid_loss[..], &[][..]), (&[][..], &ask_loss[..])] {
        book.apply(snapshot).unwrap();
        assert_eq!(
            book.apply(BookAction::update(
                instrument,
                scales,
                removed_bids,
                removed_asks
            )),
            Err(BookError::InsufficientDepth)
        );
        assert!(book.top_levels().is_none());
        assert_eq!((book.bids().len(), book.asks().len()), (0, 0));
        assert_eq!(
            book.apply(BookAction::update(instrument, scales, &[], &[])),
            Err(BookError::SnapshotRequired)
        );
    }
    assert_eq!(
        book.apply(BookAction::snapshot(
            instrument,
            ValidatedSnapshot::new(scales, &bids[..49], &asks).unwrap()
        )),
        Err(BookError::InsufficientDepth)
    );
    book.apply(BookAction::snapshot(
        instrument,
        ValidatedSnapshot::new(scales, &bids[..50], &asks[..50]).unwrap(),
    ))
    .unwrap();
    book.apply(BookAction::update(
        instrument,
        scales,
        &[at(100, 1)],
        &[at(250, 1)],
    ))
    .unwrap();
    assert_eq!((book.bids().len(), book.asks().len()), (50, 50));
    book.invalidate();
    assert!(book.top_levels().is_none());
}

#[test]
fn configured_depth_and_capacity_survive_recovery() {
    let (_catalog, instrument, scales) = context();
    let create = |depth, max_levels_per_side| {
        Book::new(
            instrument,
            scales,
            BookConfig {
                depth,
                max_levels_per_side,
            },
        )
    };
    for (depth, limit) in [(0, 1), (1, 0), (3, 2), (1, 5001), (1, usize::MAX)] {
        assert!(matches!(
            create(depth, limit),
            Err(BookError::InvalidConfig)
        ));
    }

    let at = |price| level(price, 1, scales);
    let bids = [at(99), at(97), at(96)];
    let asks = [at(101), at(102), at(103)];
    let snapshot = |count: usize| {
        BookAction::snapshot(
            instrument,
            ValidatedSnapshot::new(scales, &bids[..count], &asks[..count]).unwrap(),
        )
    };
    let mut book = create(2, 3).unwrap();
    assert_eq!(book.apply(snapshot(1)), Err(BookError::InsufficientDepth));
    book.apply(snapshot(3)).unwrap();
    let view = book.top_levels().unwrap();
    assert!(view.bids().eq(&bids[..2]));
    assert!(view.asks().eq(&asks[..2]));
    assert_eq!(
        book.apply(BookAction::update(instrument, scales, &[at(98)], &[])),
        Err(BookError::Capacity)
    );
    assert!(book.top_levels().is_none());
    book.apply(snapshot(2)).unwrap();
    assert_eq!(
        book.apply(BookAction::update(
            instrument,
            scales,
            &[],
            &[level(101, 0, scales)]
        )),
        Err(BookError::InsufficientDepth)
    );

    let mut bbo = create(1, 1).unwrap();
    assert_eq!(bbo.apply(snapshot(2)), Err(BookError::Capacity));
    bbo.apply(snapshot(1)).unwrap();
    assert!(bbo.top_levels().unwrap().bids().eq(&bids[..1]));
}
