use criterion::{Criterion, criterion_group, criterion_main};
use std::{hint::black_box, num::NonZeroU64, time::Instant};
use strait::connector::session::{Failure, Generation, QueueLimits, SessionInput, queue};
#[path = "support/mutex_queue.rs"]
mod mutex_reference;

fn benchmark(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for size in [128, 4096] {
        let generation = Generation::new(NonZeroU64::new(1).unwrap());
        let (mut tx, mut rx, monitor) = queue(
            generation,
            QueueLimits {
                messages: 64,
                retained_bytes: 64 * 4096,
                message_bytes: 4096,
            },
        )
        .unwrap();
        let mut payload = Some(strait::connector::session::Payload::from(vec![7; size]));
        c.bench_function(&format!("session_queue/reuse_{size}_with_monitor"), |b| {
            b.iter(|| {
                runtime.block_on(async {
                    tx.push(SessionInput {
                        generation,
                        received_at: Instant::now(),
                        payload: payload.take().unwrap(),
                    })
                    .await
                    .unwrap();
                    black_box(monitor.snapshot(Instant::now()).unwrap());
                    payload = Some(black_box(rx.pop().await.unwrap().unwrap()).payload);
                })
            });
        });
    }
}
fn mutex_benchmark(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for size in [128, 4096] {
        let generation = Generation::new(NonZeroU64::new(1).unwrap());
        let (mut tx, mut rx, monitor) = mutex_reference::queue(
            generation,
            mutex_reference::QueueLimits {
                messages: 64,
                retained_bytes: 64 * 4096,
                message_bytes: 4096,
            },
        )
        .unwrap();
        let mut payload = Some(vec![7; size]);
        c.bench_function(
            &format!("session_queue/mutex_reuse_{size}_with_monitor"),
            |b| {
                b.iter(|| {
                    runtime.block_on(async {
                        tx.push(mutex_reference::SessionInput {
                            generation,
                            received_at: Instant::now(),
                            payload: payload.take().unwrap(),
                        })
                        .await
                        .unwrap();
                        black_box(monitor.snapshot(Instant::now()).unwrap());
                        payload = Some(black_box(rx.pop().await.unwrap().unwrap()).payload);
                    })
                });
            },
        );
    }
}
fn payload_conversion(c: &mut Criterion) {
    use criterion::BatchSize;
    use strait::connector::session::Payload;
    for size in [128, 4096] {
        c.bench_function(&format!("payload/move_vec_{size}"), |b| {
            b.iter_batched(
                || vec![7; size],
                |source| black_box(Payload::from(source)),
                BatchSize::SmallInput,
            )
        });
        c.bench_function(&format!("payload/move_spare_vec_{size}"), |b| {
            b.iter_batched(
                || {
                    let mut source = Vec::with_capacity(size + 64);
                    source.resize(size, 7);
                    source
                },
                |source| black_box(Payload::from(source)),
                BatchSize::SmallInput,
            )
        });
        let source = bytes::Bytes::from(vec![7; size + 64]);
        c.bench_function(&format!("payload/copy_unknown_bytes_{size}"), |b| {
            b.iter_batched(
                || source.slice(0..size),
                |view| black_box(Payload::copy_from_bytes(view, size).unwrap()),
                BatchSize::SmallInput,
            )
        });
    }
}
criterion_group!(benches, benchmark, mutex_benchmark, payload_conversion);
criterion_main!(benches);
