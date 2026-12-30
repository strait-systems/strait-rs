use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use std::{hint::black_box, time::Instant};
use strait::connector::pipeline::queue::{Limits, ReaderQueue, Source};

fn delivery(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("pipeline_fifo");
    // One iteration transfers a single message or a burst and returns its buffers.
    // Receipt time, storage setup, transport and decoding are outside the timing.
    for (fixture, burst) in [
        (
            include_bytes!("../tests/fixtures/binance/spot/depth.bin").as_slice(),
            1,
        ),
        (
            include_bytes!("../tests/fixtures/binance/spot/depth-128.bin").as_slice(),
            32,
        ),
    ] {
        let limits = Limits {
            items: burst,
            retained_bytes: burst * fixture.len(),
        };
        let mut queue = ReaderQueue::new(
            Source {
                slot_index: 0,
                generation: 1,
            },
            limits,
        )
        .unwrap();
        let source = queue.source();
        let received_at = Instant::now();
        let mut buffers = vec![fixture.to_vec(); burst];
        group.throughput(Throughput::Elements(burst as u64));
        group.bench_function(format!("{}x{}", burst, fixture.len()), |bencher| {
            bencher.iter(|| {
                for payload in buffers.drain(..) {
                    queue
                        .enqueue(black_box(source), received_at, payload)
                        .unwrap();
                }
                for _ in 0..burst {
                    buffers.push(black_box(queue.dequeue().unwrap().unwrap()).into_payload());
                }
            });
        });
    }
    group.finish();
}

criterion_group!(benches, delivery);
criterion_main!(benches);
