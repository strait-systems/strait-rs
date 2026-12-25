#[path = "../tests/support/actions.rs"]
mod actions;

use actions::{context, level};
use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use strait::market_data::{BookAction, ValidatedSnapshot};

fn batches(c: &mut Criterion) {
    let (_catalog, id, scales) = context();
    for count in [3, 128, 10000] {
        let mut bids: Vec<_> = (0..count / 2)
            .map(|i| level(6500000 - i, 1, scales))
            .collect();
        let asks: Vec<_> = (0..count - count / 2)
            .map(|i| level(6500100 + i, 2, scales))
            .collect();
        if count != 128 {
            c.bench_function(&format!("book_action/snapshot_{count}"), |b| {
                b.iter(|| {
                    let snapshot =
                        ValidatedSnapshot::new(scales, black_box(&bids), black_box(&asks)).unwrap();
                    BookAction::snapshot(id, snapshot)
                })
            });
        }
        if count == 10000 {
            let snapshot = ValidatedSnapshot::new(scales, &bids, &asks).unwrap();
            c.bench_function("book_action/snapshot_validated_10000", |b| {
                b.iter(|| BookAction::snapshot(id, black_box(snapshot)))
            });
        }
        if count != 10000 {
            bids[0] = level(6500000, 0, scales);
            c.bench_function(&format!("book_action/update_{count}"), |b| {
                b.iter(|| BookAction::update(id, scales, black_box(&bids), black_box(&asks)))
            });
        }
    }
}
criterion_group!(benches, batches);
criterion_main!(benches);
