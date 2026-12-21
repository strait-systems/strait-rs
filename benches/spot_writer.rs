#[path = "../examples/support/spot_writer_fixture.rs"]
mod fixture;
#[path = "../examples/support/spot_recovery_fixture.rs"]
mod recovery_fixture;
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
