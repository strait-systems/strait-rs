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
