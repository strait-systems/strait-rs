use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use strait::connector::binance::spot::sbe::{DecodeLimits, Decoder, Scales};
use strait::market_data::Scale;

// Decode cases reuse decoder storage and in-memory SBE fixtures.
// Transport, sequencing and book mutation are outside those timings.
fn protocol(c: &mut Criterion) {
    let limits = DecodeLimits {
        max_message_bytes: 256 * 1024,
        max_levels: 10000,
        max_symbol_bytes: 32,
        max_rate_limits: 8,
    };
    let scales = Scales {
        price: Scale::new(2).unwrap(),
        quantity: Scale::new(3).unwrap(),
    };
    let mut storage = Decoder::new(limits).unwrap();
    // Construct and drop a decoder sized for 10,000 levels each iteration.
    c.bench_function("spot_sbe/setup_10000", |b| {
        b.iter(|| black_box(Decoder::new(black_box(limits)).unwrap()))
    });
    // Decode once, then time reading the first rate-limit entry from the response.
    c.bench_function("spot_sbe/rate_entry", |b| {
        let response = storage
            .decode_snapshot(
                include_bytes!("../tests/fixtures/binance/spot/snapshot.bin"),
                "snap1",
                scales,
            )
            .unwrap();
        b.iter(|| black_box(black_box(response.rate_limits).iter().next()))
    });
    // One iteration covers gate setup, a snapshot and 32 contiguous updates.
    // Decision assertions are timed. The callbacks skip book mutation.
    c.bench_function("spot_sbe/sequence_32", |b| {
        use strait::connector::binance::spot::sync::{
            CycleToken, Decision, SequenceGate, SyncError,
        };
        let token = CycleToken {
            connection_generation: 1,
            sync_cycle: 1,
        };
        b.iter(|| {
            let mut gate = SequenceGate::new(token);
            assert_eq!(
                gate.snapshot(token, 100, || Ok::<_, SyncError>(())),
                Ok(Decision::Applied)
            );
            for id in 101..=132 {
                let result = gate.update(black_box(token), black_box(id), id, || {
                    black_box(id);
                    Ok::<_, SyncError>(())
                });
                assert_eq!(result, Ok(Decision::Applied));
            }
            black_box(gate.state())
        })
    });
    // Compare depth decoding and normalization for 3 and 128 total levels.
    c.bench_function("spot_sbe/depth_3_levels", |b| {
        b.iter(|| {
            let update = storage
                .decode_depth(
                    black_box(include_bytes!("../tests/fixtures/binance/spot/depth.bin")),
                    "BTCUSDT",
                    scales,
                )
                .unwrap();
            black_box((update.last_update_id, update.bids, update.asks));
        })
    });
    // Decode the WebSocket API response and match the request ID on success.
    c.bench_function("spot_sbe/ws_snapshot_3_levels", |b| {
        b.iter(|| {
            let response = storage
                .decode_snapshot(
                    black_box(include_bytes!(
                        "../tests/fixtures/binance/spot/snapshot.bin"
                    )),
                    "snap1",
                    scales,
                )
                .unwrap();
            black_box(response);
        })
    });
    // Decode a 429 error response. No retry or cooldown wait runs here.
    c.bench_function("spot_sbe/ws_rate_limit", |b| {
        b.iter(|| {
            black_box(
                storage
                    .decode_snapshot(
                        black_box(include_bytes!(
                            "../tests/fixtures/binance/spot/rate-limit.bin"
                        )),
                        "snap1",
                        scales,
                    )
                    .unwrap(),
            );
        })
    });
    c.bench_function("spot_sbe/depth_128_levels", |b| {
        b.iter(|| {
            let update = storage
                .decode_depth(
                    black_box(include_bytes!(
                        "../tests/fixtures/binance/spot/depth-128.bin"
                    )),
                    "BTCUSDT",
                    scales,
                )
                .unwrap();
            black_box((update.last_update_id, update.bids, update.asks));
        })
    });
    // Decode the same full snapshot with matching scales and with one extra
    // decimal place for both price and quantity to exercise exact rescaling.
    let scaled = Scales {
        price: Scale::new(3).unwrap(),
        quantity: Scale::new(4).unwrap(),
    };
    for (name, target) in [
        ("spot_sbe/ws_snapshot_10000_levels", scales),
        ("spot_sbe/ws_snapshot_10000_scaled", scaled),
    ] {
        c.bench_function(name, |b| {
            b.iter(|| {
                black_box(
                    storage
                        .decode_snapshot(
                            black_box(include_bytes!(
                                "../tests/fixtures/binance/spot/snapshot-10000.bin"
                            )),
                            "snap1",
                            target,
                        )
                        .unwrap(),
                );
            })
        });
    }
}
criterion_group!(benches, protocol);
criterion_main!(benches);
