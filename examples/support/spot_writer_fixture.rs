//! Deterministic benchmark fixture setup, excluded from steady-state measurements.
use std::{
    num::NonZeroU64,
    time::{Duration, Instant},
};
use strait::{
    connector::{
        binance::spot::{
            sbe::DecodeLimits,
            writer::{Config, Seed, Writer},
        },
        session::{Generation, Payload, SessionInput},
    },
    market_data::{Scale, Scales},
};

pub fn prepare(large: bool, count: usize) -> (Writer, Vec<SessionInput>) {
    prepare_with_churn(large, count, false)
}
pub fn prepare_with_churn(large: bool, count: usize, churn: bool) -> (Writer, Vec<SessionInput>) {
    let generation = Generation::new(NonZeroU64::new(1).unwrap());
    let config = Config {
        symbol: "BTCUSDT".into(),
        generation,
        sync_cycle: strait::connector::binance::spot::sync::SyncCycle::new(
            std::num::NonZeroU64::new(1).unwrap(),
        ),
        scales: Scales {
            price: Scale::new(2).unwrap(),
            quantity: Scale::new(3).unwrap(),
        },
        decode: DecodeLimits {
            max_message_bytes: 200000,
            max_levels_per_message: 10000,
            max_symbol_bytes: 32,
            max_rate_limits: 8,
        },
        max_book_levels_per_side: 5000,
        max_seed_retained_bytes: 200000,
        max_update_age: Duration::from_secs(60),
        freshness: strait::connector::binance::spot::writer::FreshnessLimits {
            backlog_age: Duration::from_millis(100),
            inactivity: Duration::from_secs(2),
            observation_timeout: Duration::from_millis(100),
            catch_up_timeout: Duration::from_secs(2),
            inactivity_timeout: Duration::from_secs(30),
            check_interval: Duration::from_millis(1),
        },
    };
    let snapshot: &'static [u8] = if large {
        include_bytes!("../../tests/fixtures/binance/spot/snapshot-10000.bin")
    } else {
        include_bytes!("../../tests/fixtures/binance/spot/snapshot.bin")
    };
    let depth: &[u8] = if large {
        include_bytes!("../../tests/fixtures/binance/spot/depth-128.bin")
    } else {
        include_bytes!("../../tests/fixtures/binance/spot/depth.bin")
    };
    let mut writer = Writer::new(config.clone()).unwrap();
    writer
        .seed(&Seed {
            token: config.token(),
            request_id: "snap1".into(),
            payload: Payload::from_static(snapshot),
        })
        .unwrap();
    let inputs = (0..count)
        .map(|sequence| {
            let id = 101_i64
                .checked_add(i64::try_from(sequence).unwrap())
                .unwrap();
            let mut bytes = depth.to_vec();
            bytes[16..24].copy_from_slice(&id.to_le_bytes());
            bytes[24..32].copy_from_slice(&id.to_le_bytes());
            if churn {
                // Schema 1:0: first two bid entries start at 38/54. Insert a
                // new worst bid and delete its predecessor, keeping bounded depth.
                // This exercises vector shifts near the start, not only cheap best-bid replacement.
                let price = 6_495_000_i64 - (sequence % 2) as i64;
                let old = if sequence == 0 {
                    6_500_000
                } else {
                    6_495_000 - ((sequence - 1) % 2) as i64
                };
                bytes[38..46].copy_from_slice(&price.to_le_bytes());
                bytes[54..62].copy_from_slice(&old.to_le_bytes());
                bytes[62..70].copy_from_slice(&0_i64.to_le_bytes());
                // Keep each price paired with its quantity in descending wire order.
                let bids = &mut bytes[38..38 + 64 * 16];
                if old > price {
                    bids[..32].rotate_left(16);
                }
                if sequence == 0 {
                    bids[16..].rotate_left(16);
                } else {
                    bids.rotate_left(32);
                }
            }
            SessionInput {
                generation,
                received_at: Instant::now(),
                payload: bytes.into(),
            }
        })
        .collect();
    (writer, inputs)
}
