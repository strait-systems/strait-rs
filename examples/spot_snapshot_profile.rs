//! Entire loopback startup/catch-up resource probe, including all teardown.
#[path = "support/pair_allocations.rs"]
mod allocations;
#[path = "support/spot_writer_fixture.rs"]
mod fixture;
#[path = "support/spot_snapshot_fixture.rs"]
mod snapshot_fixture;
use std::time::Instant;
fn main() {
    let repeats: usize = std::env::args()
        .nth(1)
        .map_or(Ok(10), |s| s.parse())
        .unwrap();
    assert!((1..=1000).contains(&repeats));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for large in [false, true] {
        // Warm runtime/library setup before this measured whole-cycle probe.
        runtime.block_on(snapshot_fixture::run(large));
        allocations::start();
        let start = Instant::now();
        let mut catchup = 0u128;
        let mut requests = 0;
        let mut responses = 0;
        let mut inputs = 0;
        let mut replayed = 0;
        for _ in 0..repeats {
            let stats = runtime.block_on(snapshot_fixture::run(large));
            catchup += stats.catchup.as_nanos();
            requests += stats.requests;
            responses += stats.responses;
            inputs += stats.inputs;
            replayed += stats.replayed;
        }
        allocations::report(
            if large {
                "large_snapshot_cycles"
            } else {
                "small_snapshot_cycles"
            },
            repeats as u64,
            start.elapsed(),
        );
        println!(
            "catchup_total_ns={catchup} requests={requests} responses={responses} inputs={inputs} replayed={replayed}"
        );
    }
}
