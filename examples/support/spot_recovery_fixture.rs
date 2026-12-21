//! Deterministic recovery workload: one obsolete snapshot, then catch-up/replay.
use super::fixture as writer_fixture;
use std::time::{Duration, Instant};
use strait::connector::{
    binance::spot::writer::{Recovery, RecoveryLimits, RecoveryOutcome, Seed},
    session::{Payload, SessionInput},
};
pub struct Fixture {
    pub recovery: Recovery,
    inputs: Vec<SessionInput>,
    old: Seed,
    current: Seed,
    now: Instant,
}
pub fn prepare(large: bool, count: usize) -> Fixture {
    let (writer, inputs) = writer_fixture::prepare(large, count);
    let config = writer.current_config();
    drop(writer);
    let bytes: &[u8] = if large {
        include_bytes!("../../tests/fixtures/binance/spot/snapshot-10000.bin")
    } else {
        include_bytes!("../../tests/fixtures/binance/spot/snapshot.bin")
    };
    let mut current = bytes.to_vec();
    current[52..60].copy_from_slice(&101_i64.to_le_bytes());
    let old = Seed {
        token: config.token(),
        request_id: "snap1".into(),
        payload: Payload::from_static(if large {
            include_bytes!("../../tests/fixtures/binance/spot/snapshot-10000.bin")
        } else {
            include_bytes!("../../tests/fixtures/binance/spot/snapshot.bin")
        }),
    };
    let current = Seed {
        token: config.token(),
        request_id: "snap1".into(),
        payload: current.into(),
    };
    let now = Instant::now();
    let recovery = Recovery::new(
        config,
        RecoveryLimits {
            messages: count,
            retained_bytes: count * 4096,
            max_attempts: 2,
            retry_interval: Duration::from_micros(1),
            timeout: Duration::from_secs(60),
            replay_per_turn: 8,
        },
        now,
    )
    .unwrap();
    Fixture {
        recovery,
        inputs,
        old,
        current,
        now,
    }
}
pub fn run(fixture: Fixture) -> Recovery {
    let Fixture {
        mut recovery,
        inputs,
        old,
        current,
        now,
    } = fixture;
    let first = recovery.request(now).unwrap().unwrap();
    for mut input in inputs {
        input.received_at = now;
        recovery.depth(input, now).unwrap();
    }
    assert_eq!(
        recovery.snapshot(first, old, now).unwrap(),
        RecoveryOutcome::Retry
    );
    let now = now + Duration::from_micros(1);
    let next = recovery.request(now).unwrap().unwrap();
    assert_eq!(
        recovery.snapshot(next, current, now).unwrap(),
        RecoveryOutcome::Accepted
    );
    while recovery.buffered().0 != 0 {
        recovery.replay(now).unwrap();
    }
    recovery
}
