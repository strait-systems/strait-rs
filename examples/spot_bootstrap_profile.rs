//! Full cold-cycle local bootstrap probe. Both socket servers and teardown included.
#[path = "support/pair_allocations.rs"]
mod allocations;
#[path = "support/spot_bootstrap_fixture.rs"]
mod bootstrap_fixture;
#[path = "support/spot_writer_fixture.rs"]
mod fixture;
use std::time::Instant;
fn main() {
    let count: usize = std::env::args()
        .nth(1)
        .map_or(Ok(20), |s| s.parse())
        .unwrap();
    assert!((1..=1000).contains(&count));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    for large in [false, true] {
        runtime.block_on(bootstrap_fixture::run(
            large,
            bootstrap_fixture::Fault::None,
        ));
        allocations::start();
        let start = Instant::now();
        let mut startup = 0;
        let mut depth = 0;
        let mut inputs = 0;
        let mut requests = 0;
        let mut responses = 0;
        for _ in 0..count {
            let stats = runtime.block_on(bootstrap_fixture::run(
                large,
                bootstrap_fixture::Fault::None,
            ));
            assert_eq!(stats.child_exits, 0);
            assert_eq!(stats.best_bid, if large { 1000 } else { 1250 });
            assert_eq!(
                stats.failure,
                strait::connector::session::Failure::Cancelled
            );
            startup += stats.startup.as_nanos();
            depth += stats.depth;
            inputs += stats.inputs;
            requests += stats.requests;
            responses += stats.responses;
        }
        allocations::report(
            if large {
                "large_bootstrap_cycles"
            } else {
                "small_bootstrap_cycles"
            },
            count as u64,
            start.elapsed(),
        );
        println!(
            "startup_total_ns={startup} depth_admitted={depth} writer_received={inputs} snapshot_requests={requests} snapshot_responses={responses}"
        );
    }
}
