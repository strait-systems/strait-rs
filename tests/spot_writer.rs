use std::collections::BTreeMap;
use strait::{
    book::l2::{Book, BookError},
    market_data::{Level, Price, Quantity, Scale, Scales},
};

fn level(p: u64, q: u64) -> Level {
    Level {
        price: Price::from_sbe(p as i64, 0, Scale::new(0).unwrap()).unwrap(),
        quantity: Quantity::from_sbe(q as i64, 0, Scale::new(0).unwrap()).unwrap(),
    }
}
#[test]
fn strict_increment_order_is_checked_before_either_side_changes() {
    let scales = Scales {
        price: Scale::new(0).unwrap(),
        quantity: Scale::new(0).unwrap(),
    };
    let mut book = Book::new(scales, 8).unwrap();
    let bids = [level(2, 1), level(1, 1)];
    let asks = [level(3, 1), level(4, 1)];
    book.update(scales, &bids, &asks).unwrap();
    book.update(scales, &[], &[]).unwrap();
    for invalid in [
        vec![level(3, 0), level(3, 2)],
        vec![level(4, 2), level(3, 0)],
        vec![level(3, 2), level(4, 2), level(3, 0)],
    ] {
        assert_eq!(
            book.update(scales, &[level(2, 0)], &invalid),
            Err(BookError::UpdateOrder)
        );
        assert_eq!(book.bids(), &[bids[1], bids[0]]);
        assert_eq!(book.asks(), asks);
    }
}

#[test]
fn snapshot_checks_both_sides_before_replacing_in_storage_order() {
    let scales = Scales {
        price: Scale::new(0).unwrap(),
        quantity: Scale::new(0).unwrap(),
    };
    let mut book = Book::new(scales, 3).unwrap();
    let bids = [level(3, 2), level(2, 0), level(1, 1)];
    let asks = [level(4, 1), level(5, 0), level(6, 2)];
    book.replace(scales, &bids, &asks).unwrap();
    assert_eq!(book.bids(), &[bids[2], bids[0]]);
    assert_eq!(book.asks(), &[asks[0], asks[2]]);

    for (bad_bids, bad_asks, error) in [
        (
            [level(1, 1), level(2, 1)],
            [asks[0], asks[2]],
            BookError::SnapshotOrder,
        ),
        (
            [level(3, 9), bids[2]],
            [asks[2], asks[0]],
            BookError::SnapshotOrder,
        ),
        (
            [level(3, 9), bids[2]],
            [asks[0], level(4, 0)],
            BookError::Duplicate,
        ),
    ] {
        assert_eq!(book.replace(scales, &bad_bids, &bad_asks), Err(error));
        assert_eq!(book.bids(), &[bids[2], bids[0]]);
        assert_eq!(book.asks(), &[asks[0], asks[2]]);
    }
    book.replace(scales, &[], &[level(7, 1)]).unwrap();
    assert!(book.bids().is_empty());
    assert_eq!(book.asks(), &[level(7, 1)]);
}

#[test]
fn bounded_book_matches_independent_btree_after_each_generated_action() {
    let scales = Scales {
        price: Scale::new(0).unwrap(),
        quantity: Scale::new(0).unwrap(),
    };
    let mut book = Book::new(scales, 64).unwrap();
    let mut bids = BTreeMap::new();
    let mut asks = BTreeMap::new();
    let mut rng = 0x535452414954_u64;
    for _ in 0..2000 {
        let mut batch = [BTreeMap::new(), BTreeMap::new()];
        for _ in 0..12 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1); // Retained deterministic test RNG, not domain arithmetic.
            let side = (rng >> 32) as usize % 2;
            let p = 1 + (rng >> 16) % 64;
            let q = (rng >> 8) % 5;
            batch[side].insert(p, level(p, q));
        }
        // Generate valid wire order independently of the book's storage order.
        let [bid_batch, ask_batch] = batch;
        let update = [
            bid_batch.into_values().rev().collect::<Vec<_>>(),
            ask_batch.into_values().collect::<Vec<_>>(),
        ];
        for (changes, reference) in update.iter().zip([&mut bids, &mut asks]) {
            for l in changes {
                if l.quantity.units() == 0 {
                    reference.remove(&l.price.units());
                } else {
                    reference.insert(l.price.units(), l.quantity.units());
                }
            }
        }
        book.update(scales, &update[0], &update[1]).unwrap();
        for (actual, reference) in [(book.bids(), &bids), (book.asks(), &asks)] {
            assert_eq!(
                actual
                    .iter()
                    .map(|l| (l.price.units(), l.quantity.units()))
                    .collect::<Vec<_>>(),
                reference.iter().map(|(p, q)| (*p, *q)).collect::<Vec<_>>()
            );
        }
        assert_eq!(
            book.best_bid().map(|l| l.price.units()),
            bids.last_key_value().map(|(p, _)| *p)
        );
        assert_eq!(
            book.best_ask().map(|l| l.price.units()),
            asks.first_key_value().map(|(p, _)| *p)
        );
    }
    let mut small = Book::new(scales, 1).unwrap();
    let original = book.bids().to_vec();
    assert_eq!(
        book.replace(scales, &[level(2, 1), level(2, 2)], &[]),
        Err(BookError::Duplicate)
    );
    assert_eq!(book.bids(), original);
    small
        .replace(scales, &[level(1, 1)], &[level(4, 1)])
        .unwrap();
    assert_eq!(
        small.update(scales, &[level(1, 2)], &[level(5, 1)]),
        Err(BookError::Capacity)
    );
    assert_eq!(small.best_bid().unwrap().quantity.units(), 1); // Ask failure cannot partially change bids.
    small
        .update(scales, &[level(2, 2), level(1, 0)], &[])
        .unwrap(); // Delete first, no temporary overflow.
    assert_eq!(small.best_bid().unwrap().price.units(), 2);
    assert_eq!(
        small.replace(scales, &[level(2, 1), level(2, 2)], &[]),
        Err(BookError::Capacity)
    );
}
