//! Offline first writer baseline; not receipt→publication latency.
#[path = "support/pair_allocations.rs"]
mod allocations;
#[path = "support/spot_writer_fixture.rs"]
mod fixture;
use std::{
    hint::black_box,
    time::{Duration, Instant},
};
use strait::connector::binance::spot::writer::{BacklogObservation, Outcome};
use strait::connector::{
    binance::spot::writer::{RecoveryLimits, Seed, WriterPhase, WriterThread},
    session::{Payload, QueueLimits, execution::Placement, queue},
};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count: usize = std::env::args().nth(1).map_or(Ok(10000), |s| s.parse())?;
    if !(1..=100000).contains(&count) {
        return Err("count outside 1..100000".into());
    }
    let (owner, _) = fixture::prepare(false, 1);
    let now = Instant::now();
    let evidence = owner
        .config()
        .freshness
        .evidence(now, Some(now), BacklogObservation::Empty)
        .unwrap();
    allocations::start();
    let start = Instant::now();
    for _ in 0..count {
        black_box(black_box(evidence).at(black_box(now), true, false));
    }
    allocations::report("freshness_use_time", count as u64, start.elapsed());
    drop(owner);
    for (large, churn) in [(false, false), (true, false), (true, true)] {
        allocations::start();
        let setup = Instant::now();
        let (mut writer, mut inputs) = if churn {
            fixture::prepare_with_churn(large, count, true)
        } else {
            fixture::prepare(large, count)
        };
        allocations::report(
            if churn {
                "churn_setup"
            } else if large {
                "large_setup"
            } else {
                "small_setup"
            },
            count as u64,
            setup.elapsed(),
        );
        allocations::start();
        let start = Instant::now();
        for input in &mut inputs {
            input.received_at = Instant::now();
            assert_eq!(
                writer.depth(black_box(input), Instant::now())?,
                Outcome::Applied
            );
        }
        allocations::report(
            if churn {
                "churn_decode_sync_book"
            } else if large {
                "large_decode_sync_book"
            } else {
                "small_decode_sync_book"
            },
            count as u64,
            start.elapsed(),
        );
        println!(
            "state={:?} bids={} asks={} large={large} churn={churn}",
            writer.state(),
            writer.diagnostic_book().bids().len(),
            writer.diagnostic_book().asks().len()
        );
        allocations::start();
        let cleanup = Instant::now();
        drop(inputs);
        drop(writer);
        allocations::report(
            if churn {
                "churn_cleanup"
            } else if large {
                "large_cleanup"
            } else {
                "small_cleanup"
            },
            count as u64,
            cleanup.elapsed(),
        );
    }
    // Closed-loop resource probe on the same thread driver used by bootstrap.
    // Snapshot injection and the first bridge update are outside the sampled window.
    for large in [false, true] {
        let (core, inputs) = fixture::prepare(large, count + 1);
        let config = core.current_config();
        drop(core);
        let bytes: &'static [u8] = if large {
            include_bytes!("../tests/fixtures/binance/spot/snapshot-10000.bin")
        } else {
            include_bytes!("../tests/fixtures/binance/spot/snapshot.bin")
        };
        let seed = Seed {
            token: config.token(),
            request_id: "snap1".into(),
            payload: Payload::from_static(bytes),
        };
        let (mut tx, rx, monitor) = queue(
            config.generation,
            QueueLimits {
                messages: 128,
                retained_bytes: 128 * 4096,
                message_bytes: 4096,
            },
        )?;
        let limits = RecoveryLimits {
            messages: 128,
            retained_bytes: 128 * 4096,
            max_attempts: 1,
            retry_interval: Duration::from_millis(1),
            timeout: Duration::from_secs(15),
            replay_per_turn: 8,
        };
        let (mut writer, observer, mut snapshots) =
            WriterThread::start(config, limits, rx, Placement::Unpinned)?;
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut inputs = inputs.into_iter();
        let mut warmup = inputs.next().unwrap();
        // Snapshot S=100 must be at least the first buffered U. Keep u=101 to
        // bridge to Following, leaving measured updates 102..101+count contiguous.
        let mut payload = warmup.payload.as_ref().to_vec();
        payload[16..24].copy_from_slice(&100_i64.to_le_bytes());
        warmup.payload = payload.into();
        warmup.received_at = Instant::now();
        let setup = (|| -> Result<(), Box<dyn std::error::Error>> {
            tx.try_push(warmup)?;
            let ticket = loop {
                if let Some(ticket) = snapshots.request() {
                    break ticket;
                }
                if monitor.failure().is_some() || Instant::now() > deadline {
                    return Err("snapshot request unavailable".into());
                }
                std::thread::yield_now();
            };
            snapshots.reply(ticket, seed)?;
            while observer.current().phase != WriterPhase::Following || writer.received() < 1 {
                if observer.current().failure.is_some() || Instant::now() > deadline {
                    return Err("recovery startup failure".into());
                }
                std::thread::yield_now();
            }
            Ok(())
        })();
        if let Err(error) = setup {
            writer.request_stop();
            let _ = writer.join(Duration::from_secs(2));
            return Err(error);
        }
        allocations::start();
        let start = Instant::now();
        let delivery = (|| -> Result<Instant, Box<dyn std::error::Error>> {
            let mut last_received = None;
            for (index, mut input) in inputs.enumerate() {
                while index as u64 + 1 >= writer.received() + 64 {
                    if monitor.failure().is_some() || Instant::now() > deadline {
                        return Err("writer stalled".into());
                    }
                    std::hint::spin_loop();
                }
                input.received_at = Instant::now();
                last_received = Some(input.received_at);
                tx.try_push(input)?;
            }
            while writer.received() < count as u64 + 1 {
                if monitor.failure().is_some() || Instant::now() > deadline {
                    return Err("writer delivery failed".into());
                }
                std::hint::spin_loop();
            }
            // Dequeue progress is not an apply acknowledgement. Wait for a later
            // watchdog turn on this already-drained Following driver, then verify
            // the final committed receive timestamp in the joined report below.
            let dequeued_at = Instant::now();
            loop {
                let status = observer.current();
                if status.failure.is_some() || Instant::now() > deadline {
                    return Err("writer completion confirmation failed".into());
                }
                if status.phase == WriterPhase::Following
                    && status
                        .freshness
                        .is_some_and(|e| e.checked_at >= dequeued_at)
                {
                    break;
                }
                std::hint::spin_loop();
            }
            Ok(last_received.unwrap())
        })();
        allocations::report(
            if large {
                "large_recovery_thread_handoff_apply_release_confirm"
            } else {
                "small_recovery_thread_handoff_apply_release_confirm"
            },
            count as u64,
            start.elapsed(),
        );
        allocations::start();
        let cleanup = Instant::now();
        writer.request_stop();
        let report = writer.join(Duration::from_secs(2))?;
        let last_received = delivery?;
        assert_eq!(report.received, count as u64 + 1);
        assert_eq!(report.replayed, 1);
        assert_eq!(report.recovery.buffered(), (0, 0));
        assert_eq!(
            report.recovery.writer().last_applied_received_at(),
            Some(last_received)
        );
        assert_eq!(
            report.recovery.writer().failure(),
            Some(
                strait::connector::binance::spot::writer::WriterError::Source(
                    strait::connector::session::Failure::Cancelled
                )
            )
        );
        drop(report);
        drop(writer);
        drop(snapshots);
        drop(observer);
        drop(tx);
        drop(monitor);
        allocations::report(
            if large {
                "large_recovery_thread_cleanup"
            } else {
                "small_recovery_thread_cleanup"
            },
            count as u64,
            cleanup.elapsed(),
        );
    }
    Ok(())
}
