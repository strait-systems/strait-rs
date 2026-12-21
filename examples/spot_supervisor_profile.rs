//! Whole local reconnect/stable-progress cycles. Synthetic servers and cleanup included.
#[path = "support/pair_allocations.rs"]
mod allocations;
#[allow(dead_code)]
#[path = "support/spot_bootstrap_fixture.rs"]
mod bootstrap_fixture;
#[path = "support/spot_writer_fixture.rs"]
mod fixture;
#[path = "support/spot_supervisor_fixture.rs"]
mod supervisor_fixture;
use std::time::Instant;
fn main() {
    let count: usize = std::env::args()
        .nth(1)
        .map_or(Ok(10), |s| s.parse())
        .unwrap();
    assert!((1..=100).contains(&count));
    allocations::start();
    let setup = Instant::now();
    let mut config = supervisor_fixture::settings();
    config.max_retries = 10000;
    let now = Instant::now();
    let mut policy = strait::connector::binance::spot::retry::Policy::new(config, now).unwrap();
    let mut jitter = strait::connector::binance::spot::retry::EntropyJitter::new().unwrap();
    allocations::report("retry_setup", 1, setup.elapsed());
    allocations::start();
    let start = Instant::now();
    for _ in 0..10000 {
        std::hint::black_box(policy.failed(now, now, &mut jitter).unwrap());
    }
    allocations::report("retry_full_jitter", 10000, start.elapsed());
    allocations::start();
    let cleanup = Instant::now();
    drop(policy);
    allocations::report("retry_cleanup", 1, cleanup.elapsed());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for large in [false, true] {
        runtime.block_on(supervisor_fixture::run(large, false));
        allocations::start();
        let start = Instant::now();
        let mut attempts = 0;
        let mut received = 0;
        let mut requests = 0;
        let mut elapsed = 0;
        for _ in 0..count {
            let stats = runtime.block_on(supervisor_fixture::run(large, false));
            assert_eq!(
                (stats.factory_calls, stats.generation, stats.cycle),
                (2, 8, 43)
            );
            assert!(stats.reset);
            assert_eq!(
                stats.cause,
                strait::connector::binance::spot::supervisor::Cause::Cancelled
            );
            attempts += stats.attempts;
            received += stats.received;
            requests += stats.requests;
            elapsed += stats.elapsed.as_nanos();
        }
        allocations::report(
            if large {
                "large_supervisor_cycles"
            } else {
                "small_supervisor_cycles"
            },
            count as u64,
            start.elapsed(),
        );
        println!(
            "attempts={attempts} final_epoch_received={received} snapshot_requests={requests} owner_elapsed_ns={elapsed}"
        );
    }
}
