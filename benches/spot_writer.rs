#[path = "../examples/support/spot_bootstrap_fixture.rs"]
mod bootstrap_fixture;
#[path = "../examples/support/spot_writer_fixture.rs"]
mod fixture;
#[path = "../examples/support/spot_recovery_fixture.rs"]
mod recovery_fixture;
#[path = "../examples/support/spot_snapshot_fixture.rs"]
mod snapshot_fixture;
#[path = "../examples/support/spot_supervisor_fixture.rs"]
mod supervisor_fixture;
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use std::{hint::black_box, time::Instant};
use strait::connector::binance::spot::writer::{BacklogObservation, Outcome};
fn bench(c: &mut Criterion) {
    c.bench_function("spot_freshness/build_evidence", |b| {
        let (owner, _) = fixture::prepare(false, 1);
        let config = owner.config().freshness;
        let now = Instant::now();
        b.iter(|| {
            black_box(config).evidence(
                black_box(now),
                black_box(Some(now)),
                black_box(BacklogObservation::OldestReceivedAt(now)),
            )
        });
    });
    c.bench_function("spot_freshness/use_time_check", |b| {
        let (owner, _) = fixture::prepare(false, 1);
        let config = owner.config();
        let now = Instant::now();
        let evidence = config
            .freshness
            .evidence(now, Some(now), BacklogObservation::Empty)
            .unwrap();
        b.iter(|| black_box(evidence).at(black_box(now), true, false));
    });

    c.bench_function("spot_retry/full_jitter_16_failures", |b| {
        b.iter_batched(
            || {
                let mut config = supervisor_fixture::settings();
                config.max_retries = 64;
                let now = Instant::now();
                (
                    strait::connector::binance::spot::retry::Policy::new(config, now).unwrap(),
                    strait::connector::binance::spot::retry::EntropyJitter::new().unwrap(),
                    now,
                )
            },
            |(mut policy, mut jitter, now)| {
                for _ in 0..16 {
                    black_box(policy.failed(now, now, &mut jitter).unwrap());
                }
                black_box((policy, jitter))
            },
            BatchSize::PerIteration,
        );
    });

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for large in [false, true] {
        c.bench_function(
            if large {
                "spot_supervisor/large_503_reconnect_stable"
            } else {
                "spot_supervisor/small_503_reconnect_stable"
            },
            |b| {
                b.iter(|| {
                    let stats = runtime.block_on(supervisor_fixture::run(large, false));
                    assert_eq!(
                        (
                            stats.attempts,
                            stats.factory_calls,
                            stats.generation,
                            stats.cycle,
                            stats.requests,
                            stats.received
                        ),
                        (2, 2, 8, 43, 2, 64)
                    );
                    assert!(stats.reset);
                    assert_eq!(
                        stats.cause,
                        strait::connector::binance::spot::supervisor::Cause::Cancelled
                    );
                    black_box(stats.elapsed)
                });
            },
        );
    }
    for large in [false, true] {
        c.bench_function(
            if large {
                "spot_bootstrap/large_raw_depth_and_snapshot"
            } else {
                "spot_bootstrap/small_raw_depth_and_snapshot"
            },
            |b| {
                b.iter(|| {
                    let stats = runtime.block_on(bootstrap_fixture::run(
                        large,
                        bootstrap_fixture::Fault::None,
                    ));
                    assert_eq!(
                        (
                            stats.depth,
                            stats.inputs,
                            stats.requests,
                            stats.responses,
                            stats.child_exits
                        ),
                        (32, 32, 2, 2, 0)
                    );
                    assert_eq!(stats.best_bid, if large { 1000 } else { 1250 });
                    assert_eq!(
                        stats.failure,
                        strait::connector::session::Failure::Cancelled
                    );
                    black_box(stats.startup)
                });
            },
        );
    }
    for large in [false, true] {
        c.bench_function(
            if large {
                "spot_snapshot/large_loopback_cold_cycle"
            } else {
                "spot_snapshot/small_loopback_cold_cycle"
            },
            |b| {
                b.iter(|| {
                    let stats = runtime.block_on(snapshot_fixture::run(large));
                    assert_eq!(
                        (
                            stats.requests,
                            stats.responses,
                            stats.inputs,
                            stats.replayed
                        ),
                        (2, 2, 32, 32)
                    );
                    black_box(stats.catchup)
                });
            },
        );
    }

    for large in [false, true] {
        c.bench_function(
            if large {
                "spot_recovery/128_levels_buffer32_retry_replay"
            } else {
                "spot_recovery/3_levels_buffer32_retry_replay"
            },
            |b| {
                b.iter_batched(
                    || recovery_fixture::prepare(large, 32),
                    |fixture| black_box(recovery_fixture::run(fixture)),
                    BatchSize::PerIteration,
                );
            },
        );
        c.bench_function(
            if large {
                "spot_writer/128_levels_batch32"
            } else {
                "spot_writer/3_levels_batch32"
            },
            |b| {
                b.iter_batched(
                    || fixture::prepare(large, 32),
                    |(mut writer, mut inputs)| {
                        for input in &mut inputs {
                            input.received_at = Instant::now();
                            assert_eq!(
                                writer.depth(black_box(input), Instant::now()).unwrap(),
                                Outcome::Applied
                            );
                        }
                        black_box((writer, inputs))
                    },
                    BatchSize::PerIteration,
                );
            },
        );
    }
}
criterion_group!(benches, bench);
criterion_main!(benches);
