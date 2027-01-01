#[path = "../tests/support/websocket_load.rs"]
mod workload;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

fn loopback(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("websocket");
    for (count, bytes) in [(1, 98), (8, 2098)] {
        let mut burst = workload::Burst::new(count, bytes);
        group.throughput(Throughput::Elements(count.into()));
        group.bench_function(format!("{count}x{bytes}"), |bencher| {
            bencher.iter(|| burst.transfer())
        });
    }
    group.finish();
}

criterion_group!(benches, loopback);
criterion_main!(benches);
