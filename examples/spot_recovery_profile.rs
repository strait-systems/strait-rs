//! Offline recovery resource probe; excludes fixture construction, includes payload frees.
#[path = "support/pair_allocations.rs"]
mod allocations;
#[path = "support/spot_writer_fixture.rs"]
mod fixture;
#[path = "support/spot_recovery_fixture.rs"]
mod recovery_fixture;
use std::time::Instant;
fn main() {
    for large in [false, true] {
        allocations::start();
        let start = Instant::now();
        let fixture = recovery_fixture::prepare(large, 32);
        allocations::report(
            if large { "large_setup" } else { "small_setup" },
            32,
            start.elapsed(),
        );
        allocations::start();
        let start = Instant::now();
        let core = recovery_fixture::run(fixture);
        allocations::report(
            if large {
                "large_buffer_retry_replay"
            } else {
                "small_buffer_retry_replay"
            },
            32,
            start.elapsed(),
        );
        println!(
            "state={:?} buffered={:?}",
            core.writer().state(),
            core.buffered()
        );
        allocations::start();
        let start = Instant::now();
        drop(core);
        allocations::report("cleanup", 1, start.elapsed());
    }
}
