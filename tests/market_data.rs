#[path = "support/actions.rs"]
mod actions;

use actions::{context, level};
use strait::market_data::{
    BookAction, BookActionKind, NumericError, Price, Quantity, Scale, SnapshotError,
    ValidatedSnapshot,
};

#[test]
fn update_borrows_both_sides_without_coalescing_or_reordering() {
    let (_catalog, id, scales) = context();
    let bids = [
        level(101, 2, scales),
        level(100, 3, scales),
        level(101, 0, scales),
    ];
    let asks = [level(102, 0, scales)];
    let action = BookAction::update(id, scales, &bids, &asks);
    assert_eq!(action.kind(), BookActionKind::Update);
    assert_eq!((action.instrument(), action.scales()), (id, scales));
    assert!(std::ptr::eq(action.bids(), &bids[..]));
    assert!(std::ptr::eq(action.asks(), &asks[..]));
}

#[test]
fn snapshot_replaces_even_empty_sides_and_rejects_invalid_levels() {
    let (_catalog, id, scales) = context();
    let [a, b, c, d] = [100, 101, 102, 103].map(|p| level(p, 1, scales));
    let bids = [b, a];
    let asks = [c, d];
    for side in [&asks[..], &[]] {
        let action = BookAction::snapshot(id, ValidatedSnapshot::new(scales, &bids, side).unwrap());
        assert_eq!((action.instrument(), action.scales()), (id, scales));
        assert_eq!(action.kind(), BookActionKind::Replace);
        assert!(std::ptr::eq(action.bids(), &bids[..]));
        assert!(std::ptr::eq(action.asks(), side));
    }
    use SnapshotError::*;
    for (bids, asks, error) in [
        ([a, b], [c, d], PriceOrder),
        ([b, a], [d, c], PriceOrder),
        ([b, b], [c, d], PriceOrder),
        ([b, a], [b, c], LockedOrCrossed),
        ([c, a], [b, d], LockedOrCrossed),
        ([b, a], [c, level(103, 0, scales)], ZeroQuantity),
    ] {
        assert_eq!(
            ValidatedSnapshot::new(scales, &bids, &asks).unwrap_err(),
            error
        );
    }
}

#[test]
fn exact_scaling_rejects_rounding_negative_null_and_overflow() {
    let s = Scale::new(2).unwrap();
    assert_eq!(s.convert(12300, -4), Ok(123));
    assert_eq!(s.convert(12301, -4), Err(NumericError::PrecisionLoss));
    assert_eq!(s.convert(123, 1), Ok(123000));
    assert_eq!(s.convert(-1, -2), Err(NumericError::InvalidValue));
    assert_eq!(s.convert(i64::MIN, -2), Err(NumericError::InvalidValue));
    assert_eq!(s.convert(1, i8::MIN), Err(NumericError::InvalidValue));
    assert_eq!(s.convert(i64::MAX, 30), Err(NumericError::Overflow));
    assert_eq!(Scale::new(19), Err(NumericError::UnsupportedScale));
    assert!(Price::from_sbe(0, -2, s).is_err());
    assert_eq!(Quantity::from_sbe(0, -2, s).unwrap().units(), 0);
    // This identity property is independent of wire decoding.
    for decimal_places in 0..=18 {
        let scale = Scale::new(decimal_places).unwrap();
        assert_eq!(scale.convert(99, -(decimal_places as i8)), Ok(99));
    }
}

#[test]
fn unsigned_scaling_checks_extended_range_and_factor_boundaries() {
    let scale = Scale::new(0).unwrap();
    let ten_to_38 = 10_u128.pow(38);
    // Independently specified decimal value beyond the former signed range.
    let extended = 200_000_000_000_000_000_000_000_000_000_000_000_000_u128;
    assert_eq!(scale.convert(2, 38), Ok(extended));
    assert_eq!(Price::from_sbe(2, 38, scale).unwrap().units(), extended);
    assert_eq!(Quantity::from_sbe(2, 38, scale).unwrap().units(), extended);
    assert_eq!(scale.convert(3, 38), Ok(3 * ten_to_38));
    assert_eq!(scale.convert(4, 38), Err(NumericError::Overflow));
    assert_eq!(scale.convert(1, 39), Err(NumericError::Overflow));
    // Zero must still validate the exponent, including empty decoder groups.
    assert_eq!(scale.convert(0, 38), Ok(0));
    assert_eq!(scale.convert(0, 39), Err(NumericError::Overflow));
    assert_eq!(scale.convert(1, -38), Err(NumericError::PrecisionLoss));
    assert_eq!(scale.convert(0, -38), Ok(0));
    assert_eq!(scale.convert(0, -39), Err(NumericError::Overflow));
    assert_eq!(
        Price::from_sbe(-1, 0, scale),
        Err(NumericError::InvalidValue)
    );
    assert_eq!(
        Quantity::from_sbe(-1, 0, scale),
        Err(NumericError::InvalidValue)
    );
    // Maximum supported scale still preserves the largest nonnegative wire tail.
    assert_eq!(
        Scale::new(18).unwrap().convert(i64::MAX, 0),
        Ok(9_223_372_036_854_775_807_000_000_000_000_000_000_u128)
    );
}

mod views {
    use super::context;
    use std::time::{Duration, Instant};
    use strait::market_data::{
        CycleToken, Freshness, FreshnessLimits, QueueEvidence, StaleReason, UnknownReason,
        Validity, ViewVersions,
    };

    const CYCLE: CycleToken = CycleToken {
        connection_generation: 1,
        sync_cycle: 1,
    };
    const LIMITS: FreshnessLimits = FreshnessLimits {
        max_queue_age: Duration::from_millis(2),
        max_depth_age: Duration::from_millis(10),
        max_view_age: Duration::from_millis(5),
    };

    #[test]
    fn status_only_changes_and_reconnects_keep_one_version_sequence() {
        let (_catalog, id, _) = context();
        let mut versions = ViewVersions::new(id, LIMITS);
        let now = Instant::now();
        let live = versions
            .next(CYCLE, Validity::Live, Some(now), QueueEvidence::Empty, now)
            .unwrap();
        let invalid = versions
            .next(
                CYCLE,
                Validity::Invalid,
                Some(now),
                QueueEvidence::Empty,
                now,
            )
            .unwrap();
        let cycle = CycleToken {
            connection_generation: 2,
            sync_cycle: 2,
        };
        let syncing = versions
            .next(cycle, Validity::Syncing, None, QueueEvidence::Empty, now)
            .unwrap();
        let rebuilt = versions
            .next(cycle, Validity::Live, Some(now), QueueEvidence::Empty, now)
            .unwrap();

        assert_eq!(
            [live, invalid, syncing, rebuilt].map(|view| view.version()),
            [1, 2, 3, 4]
        );
        assert_eq!(
            (live.instrument(), live.cycle(), rebuilt.cycle()),
            (id, CYCLE, cycle)
        );
        assert_eq!(invalid.freshness(), Freshness::Fresh);
        assert!(!invalid.is_live_and_fresh_at(now));
        assert_eq!(
            syncing.freshness(),
            Freshness::Unknown(UnknownReason::MissingDepthReceipt)
        );
        assert!(live.is_live_and_fresh_at(now));
        assert!(rebuilt.is_live_and_fresh_at(now));
        assert_eq!(versions.limits(), LIMITS);
    }

    #[test]
    fn retained_views_expire_without_new_inputs_or_price_changes() {
        let (_catalog, id, _) = context();
        let mut versions = ViewVersions::new(id, LIMITS);
        let receipt = Instant::now();
        let published = receipt + LIMITS.max_depth_age;
        for (depth, queue, allowed, reason) in [
            (
                receipt,
                QueueEvidence::Empty,
                Duration::ZERO,
                StaleReason::DepthInactive,
            ),
            (
                published,
                QueueEvidence::OldestReceivedAt(published - Duration::from_millis(1)),
                Duration::from_millis(1),
                StaleReason::Backlog,
            ),
            (
                published,
                QueueEvidence::Empty,
                LIMITS.max_view_age,
                StaleReason::ViewExpired,
            ),
        ] {
            let view = versions
                .next(CYCLE, Validity::Live, Some(depth), queue, published)
                .unwrap();
            let boundary = published + allowed;
            let expired = boundary + Duration::from_nanos(1);
            assert!(view.is_live_and_fresh_at(boundary));
            assert_eq!(view.freshness_at(expired), Freshness::Stale(reason));
            assert!(!view.is_live_and_fresh_at(expired));
            assert_eq!(view.freshness(), Freshness::Fresh);
        }
        let stalled = versions
            .next(
                CYCLE,
                Validity::Live,
                Some(published),
                QueueEvidence::OldestReceivedAt(receipt),
                published,
            )
            .unwrap();
        assert_eq!(stalled.freshness(), Freshness::Stale(StaleReason::Backlog));
        let caught_up = versions
            .next(
                CYCLE,
                Validity::Live,
                Some(published),
                QueueEvidence::Empty,
                published,
            )
            .unwrap();
        assert!(caught_up.is_live_and_fresh_at(published));
        let later = published + Duration::from_nanos(1);
        let inactive = versions
            .next(
                CYCLE,
                Validity::Live,
                Some(receipt),
                QueueEvidence::Empty,
                later,
            )
            .unwrap();
        assert_eq!(
            inactive.freshness(),
            Freshness::Stale(StaleReason::DepthInactive)
        );
        assert!(!inactive.is_live_and_fresh_at(later));
    }

    #[test]
    fn expiry_ties_prefer_backlog_then_depth_then_view_age() {
        let (_catalog, instrument, _) = context();
        let limit = Duration::from_millis(1);
        let mut versions = ViewVersions::new(
            instrument,
            FreshnessLimits {
                max_queue_age: limit,
                max_depth_age: limit,
                max_view_age: limit,
            },
        );
        let receipt = Instant::now();
        let expired = receipt + limit + Duration::from_nanos(1);
        let queued = QueueEvidence::OldestReceivedAt(receipt);
        for (queue, reason) in [
            (queued, StaleReason::Backlog),
            (QueueEvidence::Empty, StaleReason::DepthInactive),
        ] {
            let view = versions
                .next(CYCLE, Validity::Live, Some(receipt), queue, receipt)
                .unwrap();
            assert_eq!(view.freshness_at(receipt + limit), Freshness::Fresh);
            assert_eq!(view.freshness_at(expired), Freshness::Stale(reason));
        }
        let stalled = versions
            .next(CYCLE, Validity::Live, Some(receipt), queued, expired)
            .unwrap();
        assert_eq!(stalled.freshness(), Freshness::Stale(StaleReason::Backlog));
    }

    #[test]
    fn missing_or_inconsistent_timing_cannot_become_fresh_with_time() {
        let (_catalog, id, _) = context();
        let mut versions = ViewVersions::new(id, LIMITS);
        let now = Instant::now();
        let later = now + Duration::from_millis(1);
        for (depth, queue, reason) in [
            (
                None,
                QueueEvidence::Empty,
                UnknownReason::MissingDepthReceipt,
            ),
            (
                Some(now),
                QueueEvidence::Unknown,
                UnknownReason::MissingQueueEvidence,
            ),
            (
                Some(later),
                QueueEvidence::Empty,
                UnknownReason::DepthReceivedAfterPublication,
            ),
            (
                Some(now),
                QueueEvidence::OldestReceivedAt(later),
                UnknownReason::QueueHeadReceivedAfterPublication,
            ),
        ] {
            let view = versions
                .next(CYCLE, Validity::Live, depth, queue, now)
                .unwrap();
            assert_eq!(view.freshness_at(later), Freshness::Unknown(reason));
            assert!(!view.is_live_and_fresh_at(later));
        }
        let view = versions
            .next(
                CYCLE,
                Validity::Live,
                Some(now),
                QueueEvidence::Empty,
                later,
            )
            .unwrap();
        assert_eq!(
            view.freshness_at(now),
            Freshness::Unknown(UnknownReason::ObservedBeforePublication)
        );
    }
}
