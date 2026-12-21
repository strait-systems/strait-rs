#[path = "support/pair_allocations.rs"]
mod allocations;
// Synthetic open-loop paired reader/writer probe; not an exchange benchmark.
use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};
use strait::connector::session::{
    QueueLimits,
    execution::{Placement, ProbeConfig, start_probe},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let messages: usize = args.get(1).map_or(Ok(10000), |arg| arg.parse())?;
    let burst =
        NonZeroUsize::new(args.get(2).map_or(Ok(10), |arg| arg.parse())?).ok_or("zero burst")?;
    let placement = match (args.get(3), args.get(4)) {
        (None, None) => Placement::Unpinned,
        (Some(reader), Some(writer)) => Placement::LinuxCores {
            reader: reader.parse()?,
            writer: writer.parse()?,
        },
        _ => return Err("supply both reader and writer CPU IDs".into()),
    };
    let c = ProbeConfig {
        sources: 2,
        messages_per_source: messages,
        payload_bytes: 128,
        period: Duration::from_millis(1),
        burst,
        queue: QueueLimits {
            messages: 4096,
            retained_bytes: 4096 * 128,
            message_bytes: 128,
        },
        max_total_queue_bytes: 2 * 4096 * 128,
        messages_per_turn: NonZeroUsize::new(32).unwrap(),
        max_turn_time: Duration::from_micros(50),
        control_interval: Duration::from_micros(100),
        max_queue_age: Duration::from_millis(5),
        idle_after_input: Duration::from_millis(100),
        startup_timeout: Duration::from_secs(2),
        placement,
        fault: None,
    };
    let measure_allocations = std::env::var_os("STRAIT_PROBE_ALLOCATIONS").is_some();
    if measure_allocations {
        allocations::start();
    }
    let wall = Instant::now();
    let mut run = match start_probe(c) {
        Ok(run) => run,
        Err(mut error) => {
            if let Some(run) = error.run.as_mut() {
                run.request_stop();
                let _ = run.join(Duration::from_secs(2));
            }
            return Err(format!("startup failed: {:?}", error).into());
        }
    };
    let stop_after: Option<u64> = std::env::var("STRAIT_PROBE_STOP_AFTER_MS")
        .ok()
        .map(|v| v.parse())
        .transpose()?;
    let stopping = stop_after.map(|millis| {
        std::thread::sleep(Duration::from_millis(millis));
        let at = Instant::now();
        run.request_stop();
        at
    });
    let report = match run.join(Duration::from_secs(30)) {
        Ok(report) => report,
        Err(error) => {
            run.request_stop();
            let _ = run.join(Duration::from_secs(2));
            return Err(error.into());
        }
    };
    let elapsed = wall.elapsed();
    let shutdown = stopping.map(|at| at.elapsed());
    if measure_allocations {
        allocations::report("pair_lifecycle", run.attempted() as u64, wall.elapsed());
    }
    let mut residence: Vec<_> = report
        .samples
        .iter()
        .map(|s| s.residence.as_nanos())
        .collect();
    let mut arrival: Vec<_> = report
        .samples
        .iter()
        .map(|s| s.receive_lateness.as_nanos())
        .collect();
    let mut scheduled: Vec<_> = report
        .samples
        .iter()
        .map(|s| (s.receive_lateness + s.residence).as_nanos())
        .collect();
    for (name, values) in [
        ("receive_to_process", &mut residence),
        ("schedule_to_receive", &mut arrival),
        ("schedule_to_process", &mut scheduled),
    ] {
        values.sort_unstable();
        if !values.is_empty() {
            let percentile = |n: usize| values[((values.len() - 1) * n) / 1000];
            println!(
                "{name}: samples={} p50_ns={} p95_ns={} p99_ns={} p999_ns={}",
                values.len(),
                percentile(500),
                percentile(950),
                percentile(990),
                percentile(999)
            );
        }
    }
    println!(
        "placement={placement:?} planned={} attempted={} processed={} completed={} failure={:?} control_checks={} backlog_over={} backlog_unknown={} idle_rounds={} wall_ms={}",
        messages * 2,
        run.attempted(),
        report.samples.len(),
        report.completed,
        report.failure,
        report.control_checks,
        report.backlog_over_limit,
        report.backlog_unknown,
        report.idle_rounds,
        elapsed.as_millis()
    );
    println!(
        "thread_cpu_time reader={:?} writer={:?} (None means unavailable)",
        report.reader_cpu_time, report.writer_cpu_time
    );
    println!("requested_stop_to_join={shutdown:?}");
    if report.failure.is_some() || (!report.completed && stopping.is_none()) {
        return Err("probe did not complete successfully".into());
    }
    Ok(())
}
