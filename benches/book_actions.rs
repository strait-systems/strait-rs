#[path = "../tests/support/actions.rs"]
mod actions;

use actions::{context, level};
use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use strait::market_data::{BookAction, ValidatedSnapshot};

// Each batch contains `count` normalized levels across both sides.
// Fixture construction, wire decoding and book mutation are outside the timings.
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
            // Validate quantities, price ordering and spread, then build the action.
            c.bench_function(&format!("book_action/snapshot_{count}"), |b| {
                b.iter(|| {
                    let snapshot =
                        ValidatedSnapshot::new(scales, black_box(&bids), black_box(&asks)).unwrap();
                    BookAction::snapshot(id, snapshot)
                })
            });
        }
        if count == 10000 {
            // Validate once so each iteration only binds the snapshot to its instrument.
            let snapshot = ValidatedSnapshot::new(scales, &bids, &asks).unwrap();
            c.bench_function("book_action/snapshot_validated_10000", |b| {
                b.iter(|| BookAction::snapshot(id, black_box(snapshot)))
            });
        }
        if count != 10000 {
            // Time borrowing both slices. The zero-quantity bid represents a deletion.
            bids[0] = level(6500000, 0, scales);
            c.bench_function(&format!("book_action/update_{count}"), |b| {
                b.iter(|| BookAction::update(id, scales, black_box(&bids), black_box(&asks)))
            });
        }
    }
}

// Only check_with_clock includes the cost of a local clock read.
fn views(criterion: &mut Criterion) {
    if let Err(error) = measure_views(criterion) {
        eprintln!("view fixture failed: {error}");
        std::process::exit(1);
    }
}

fn measure_views(c: &mut Criterion) -> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, Instant};
    use strait::market_data::{
        CycleToken, FreshnessLimits, InstrumentCatalog, Product, QueueEvidence, Validity,
        ViewVersions,
    };

    let (catalog, id, _) = context();
    let cycle = CycleToken {
        connection_generation: 1,
        sync_cycle: 1,
    };
    let limits = FreshnessLimits {
        max_queue_age: Duration::from_millis(2),
        max_depth_age: Duration::from_millis(10),
        max_view_age: Duration::from_millis(5),
    };
    let mut versions = ViewVersions::new(id, limits);
    let now = Instant::now();
    let queue = QueueEvidence::OldestReceivedAt(now);
    // Writer cost per view includes advancing the version and computing the
    // freshness window. Delivery to consumers is outside this measurement.
    for (case, evidence) in [
        ("issue", queue),
        ("issue_empty_queue", QueueEvidence::Empty),
    ] {
        c.bench_function(&format!("view_metadata/{case}"), |bench| {
            bench.iter(|| {
                versions.next(
                    black_box(cycle),
                    black_box(Validity::Live),
                    black_box(Some(now)),
                    black_box(evidence),
                    black_box(now),
                )
            })
        });
    }
    let unknown = versions
        .next(
            cycle,
            Validity::Live,
            Some(now),
            QueueEvidence::Unknown,
            now,
        )
        .ok_or("version exhausted")?;
    c.bench_function("view_metadata/unknown", |bench| {
        bench.iter(|| black_box(&unknown).freshness_at(black_box(now)))
    });
    let mut clock_versions = ViewVersions::new(
        id,
        FreshnessLimits {
            max_depth_age: Duration::MAX,
            max_view_age: Duration::MAX,
            ..limits
        },
    );
    let clock_view = clock_versions
        .next(cycle, Validity::Live, Some(now), QueueEvidence::Empty, now)
        .ok_or("version exhausted")?;
    c.bench_function("view_metadata/check_with_clock", |bench| {
        bench.iter(|| black_box(&clock_view).is_live_and_fresh_at(Instant::now()))
    });
    // Consumers recheck the same live view at publication and 3 ms later.
    // Only the 2 ms queue limit has expired in the backlog case.
    let view = versions
        .next(cycle, Validity::Live, Some(now), queue, now)
        .ok_or("version exhausted")?;
    for (case, at) in [("fresh", now), ("backlog", now + Duration::from_millis(3))] {
        c.bench_function(&format!("view_metadata/{case}"), |b| {
            b.iter(|| black_box(&view).is_live_and_fresh_at(black_box(at)))
        });
    }
    c.bench_function("view_metadata/copy_owned", |bench| {
        bench.iter(|| *black_box(&view))
    });

    // Register the two products outside the timed loop. Each writer issues
    // one to four versions, with a mix of fresh and backlogged inputs.
    let template = *catalog.get(id).ok_or("missing instrument")?;
    let symbols: Vec<_> = (0..2048).map(|index| format!("PAIR{index}")).collect();
    let mut instruments = InstrumentCatalog::new(4096);
    let mut latest = Vec::with_capacity(4096);
    for (index, symbol) in symbols.iter().enumerate() {
        for product in [Product::Spot, Product::UsdmPerpetual] {
            let mut instrument = template;
            instrument.key.symbol = symbol;
            instrument.key.product = product;
            let instrument_id = instruments.register(instrument)?;
            let mut writer = ViewVersions::new(instrument_id, limits);
            let received_at = now + Duration::from_micros(index as u64);
            let mut latest_view = None;
            for _ in 0..=index % 4 {
                latest_view = writer.next(
                    cycle,
                    Validity::Live,
                    Some(received_at),
                    QueueEvidence::OldestReceivedAt(received_at),
                    received_at,
                );
            }
            latest.push(latest_view.ok_or("version exhausted")?);
        }
    }
    // Force the complete owned copy to escape before checking freshness.
    // An odd stride visits every slot of each power-of-two working set.
    let mut reads = c.benchmark_group("view_metadata/read_owned");
    let mut measure = |case: &str, slots: &[strait::market_data::ViewMetadata], at| {
        let count = slots.len();
        reads.throughput(criterion::Throughput::Elements(count as u64));
        reads.bench_function(case, |bench| {
            bench.iter(|| {
                let mut index = 0;
                let observed_at = black_box(at);
                for _ in 0..count {
                    let snapshot = black_box(slots[index]);
                    black_box(snapshot.is_live_and_fresh_at(observed_at));
                    index = (index + 7919) & (count - 1);
                }
            });
        });
    };
    for count in [128_usize, 4096, 131072] {
        measure(&count.to_string(), &vec![view; count], now);
    }
    measure("mixed_4096", &latest, now + Duration::from_millis(3));
    Ok(())
}
criterion_group!(benches, batches, views);
criterion_main!(benches);
