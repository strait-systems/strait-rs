//! WebSocket API schema 3:5: wrapper 50 containing DepthResponse 200 or ErrorResponse 100.
//! This module decodes complete responses; it does not own a network session.
//!
//! Official [order book request](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#order-book) (`depth`)
//! and [rate limits](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#rate-limits).
//! [Wire schema 3:5](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/spot_3_5.xml):
//! `WebSocketResponse` (50), `DepthResponse` (200), `ErrorResponse` (100),
//! `rateLimitType`, `rateLimitInterval`, and optional UTC microsecond timestamps.

use super::sbe::{DecodeError, DecodeLimits, LayoutCursor, Scales, decode_level, update_id};
use crate::market_data::{LevelBuffer, LevelWriter, ScaleConversion, ValidatedSnapshot};
use spot_sbe::{
    ReadBuf, SBE_SCHEMA_ID, SBE_SCHEMA_VERSION,
    bool_enum::BoolEnum,
    depth_response_codec::{self, decoder::DepthResponseDecoder},
    error_response_codec::{self, decoder::ErrorResponseDecoder},
    message_header_codec::ENCODED_LENGTH,
    rate_limit_interval::RateLimitInterval as WireInterval,
    rate_limit_type::RateLimitType as WireType,
    web_socket_response_codec::{self, decoder::WebSocketResponseDecoder},
};

/// Supported Binance Spot SBE rate limit types.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(u8)]
pub enum RateLimitType {
    RawRequests = 0,
    Connections = 1,
    RequestWeight = 2,
    Orders = 3,
}

/// Time unit of a Binance Spot rate limit window.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[repr(u8)]
pub enum RateLimitInterval {
    Second = 0,
    Minute = 1,
    Hour = 2,
    Day = 3,
}

/// Server limits remain visible to the future admission manager.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RateLimit {
    pub kind: RateLimitType,
    pub interval: RateLimitInterval,
    /// Number of interval units per window.
    pub interval_num: u8,
    pub limit: i64,
    pub count: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct RateLimits<'a> {
    // Constructed only after the complete wrapper and all rate entries validate.
    input: &'a [u8],
}
impl<'a> RateLimits<'a> {
    pub fn iter(self) -> impl Iterator<Item = RateLimit> + 'a {
        let mut group = wrapper(self.input).rate_limits_decoder();
        // The private view borrows immutable bytes already checked by the same
        // decoder. The iterator retains the group parent for its entire lifetime.
        std::iter::from_fn(move || {
            group.advance().ok()??;
            let kind = match group.rate_limit_type() {
                WireType::RawRequests => RateLimitType::RawRequests,
                WireType::Connections => RateLimitType::Connections,
                WireType::RequestWeight => RateLimitType::RequestWeight,
                WireType::Orders => RateLimitType::Orders,
                WireType::NonRepresentable | WireType::NullVal => return None,
            };
            let interval = match group.interval() {
                WireInterval::Second => RateLimitInterval::Second,
                WireInterval::Minute => RateLimitInterval::Minute,
                WireInterval::Hour => RateLimitInterval::Hour,
                WireInterval::Day => RateLimitInterval::Day,
                WireInterval::NonRepresentable | WireInterval::NullVal => return None,
            };
            Some(RateLimit {
                kind,
                interval,
                interval_num: group.interval_num(),
                limit: group.rate_limit(),
                count: group.current(),
            })
        })
    }
}

#[derive(Debug)]
pub struct Snapshot<'a> {
    pub last_update_id: i64,
    pub levels: ValidatedSnapshot<'a>,
}

#[derive(Debug)]
pub struct ApiError<'a> {
    pub code: i16,
    pub message: &'a str,
    pub server_time_us: Option<i64>,
    /// Absolute server UTC microseconds, not a local monotonic deadline or duration.
    pub retry_after_us: Option<i64>,
}

#[derive(Debug)]
pub enum SnapshotResult<'a> {
    Depth(Snapshot<'a>),
    Error(ApiError<'a>),
}

#[derive(Debug)]
pub struct SnapshotResponse<'a> {
    pub request_id: &'a str,
    pub status: u16,
    pub schema_deprecated: bool,
    pub rate_limits: RateLimits<'a>,
    pub result: SnapshotResult<'a>,
}

/// Correlate with the pending request before accepting levels; the payload has no symbol.
/// The future session must also bind that request to an instrument and cycle token.
pub(crate) fn decode<'a>(
    input: &'a [u8],
    expected_request_id: &str,
    scales: Scales,
    limits: DecodeLimits,
    storage: &'a mut LevelBuffer,
) -> Result<SnapshotResponse<'a>, DecodeError> {
    limits.check_message(input)?;
    validate_wrapper(input, limits)?;
    let message = wrapper(input);
    let schema_deprecated = match message.sbe_schema_id_version_deprecated() {
        BoolEnum::False => false,
        BoolEnum::True => true,
        _ => return Err(DecodeError::InvalidField),
    };
    let status = message.status();
    let mut rates = message.rate_limits_decoder();
    while rates
        .advance()
        .map_err(|_| DecodeError::InvalidField)?
        .is_some()
    {
        // Schema 3:5 assigns contiguous codes from zero for both enums.
        let kind: u8 = rates.rate_limit_type().into();
        let interval: u8 = rates.interval().into();
        if kind > RateLimitType::Orders as u8
            || interval > RateLimitInterval::Day as u8
            || rates.interval_num() == 0
            || rates.rate_limit() < 0
            || rates.current() < 0
        {
            return Err(DecodeError::InvalidField);
        }
    }
    let rate_limits = RateLimits { input };
    let mut message = rates.parent().map_err(|_| DecodeError::InvalidField)?;
    let request_id = text(input, message.id_decoder())?;
    if expected_request_id.is_empty() || request_id != expected_request_id {
        return Err(DecodeError::InvalidField);
    }
    let (offset, length) = message.result_decoder();
    let payload = &input[offset..offset + length];
    let result = if status == 200 {
        let counts = validate_depth(payload, limits)?;
        let message = DepthResponseDecoder::default().wrap(
            ReadBuf::new(payload),
            ENCODED_LENGTH,
            depth_response_codec::SBE_BLOCK_LENGTH,
            SBE_SCHEMA_VERSION,
        );
        let last_update_id = update_id(message.last_update_id())?;
        let conversions = (
            scales.price.prepare(message.price_exponent())?,
            scales.quantity.prepare(message.qty_exponent())?,
        );
        let (bids, asks) = storage.build(counts, |bids, asks| {
            decode_snapshot_levels(bids, asks, message, conversions)
        })?;
        SnapshotResult::Depth(Snapshot {
            last_update_id,
            levels: ValidatedSnapshot::new(scales, bids, asks)
                .map_err(|_| DecodeError::InvalidField)?,
        })
    } else {
        if !(400..600).contains(&status) {
            return Err(DecodeError::InvalidField);
        }
        // Fixed fields are covered by the checked root. Before the generated
        // message-length accessor, prove its uint16 prefix is present.
        let mut layout = root(
            payload,
            error_response_codec::SBE_TEMPLATE_ID,
            error_response_codec::SBE_BLOCK_LENGTH,
        )?;
        layout.bytes(2)?;
        let mut message = ErrorResponseDecoder::default().wrap(
            ReadBuf::new(payload),
            ENCODED_LENGTH,
            error_response_codec::SBE_BLOCK_LENGTH,
            SBE_SCHEMA_VERSION,
        );
        let code = message.code();
        if code >= 0 || code == i16::MIN {
            return Err(DecodeError::InvalidField);
        }
        let server_time_us = optional_time(message.server_time())?;
        let retry_after_us = optional_time(message.retry_after())?;
        let (_, message_length) = message.msg_decoder();
        let error_text = std::str::from_utf8(layout.bytes(message_length)?)
            .map_err(|_| DecodeError::InvalidText)?;
        // Depth errors do not contain cancel-replace data.
        if layout.u32()? != 0 {
            return Err(DecodeError::UnsupportedLayout);
        }
        layout.finish()?;
        SnapshotResult::Error(ApiError {
            code,
            message: error_text,
            server_time_us,
            retry_after_us,
        })
    };
    Ok(SnapshotResponse {
        request_id,
        status,
        schema_deprecated,
        rate_limits,
        result,
    })
}

/// API depth layout and combined count were checked before wrapping the codec.
fn decode_snapshot_levels(
    bid_writer: &mut LevelWriter<'_>,
    ask_writer: &mut LevelWriter<'_>,
    message: DepthResponseDecoder<'_>,
    conversions: (ScaleConversion, ScaleConversion),
) -> Result<(), DecodeError> {
    let mut bids = message.bids_decoder();
    append_snapshot_group(bid_writer, conversions, || {
        bids.advance()
            .map_err(|_| DecodeError::InvalidField)
            .map(|index| index.map(|_| (bids.price(), bids.qty())))
    })?;
    let mut asks = bids
        .parent()
        .map_err(|_| DecodeError::InvalidField)?
        .asks_decoder();
    append_snapshot_group(ask_writer, conversions, || {
        asks.advance()
            .map_err(|_| DecodeError::InvalidField)
            .map(|index| index.map(|_| (asks.price(), asks.qty())))
    })
}

#[inline(never)]
fn append_snapshot_group(
    writer: &mut LevelWriter<'_>,
    conversions: (ScaleConversion, ScaleConversion),
    next: impl FnMut() -> Result<Option<(i64, i64)>, DecodeError>,
) -> Result<(), DecodeError> {
    // Both exponents are fixed for the group. Constant factors let the compiler
    // eliminate scaling arithmetic while retaining all value checks.
    if conversions.0.is_identity() && conversions.1.is_identity() {
        append_levels(
            writer,
            (ScaleConversion::IDENTITY, ScaleConversion::IDENTITY),
            next,
        )
    } else {
        append_levels(writer, conversions, next)
    }
}

#[inline(always)]
fn append_levels(
    writer: &mut LevelWriter<'_>,
    conversions: (ScaleConversion, ScaleConversion),
    mut next: impl FnMut() -> Result<Option<(i64, i64)>, DecodeError>,
) -> Result<(), DecodeError> {
    while let Some((price, quantity)) = next()? {
        let level = decode_level(price, quantity, conversions)?;
        // A zero quantity must win over numeric errors in later wire entries.
        if quantity == 0 {
            return Err(DecodeError::InvalidField);
        }
        writer.push(level)?;
    }
    Ok(())
}

fn optional_time(value: Option<i64>) -> Result<Option<i64>, DecodeError> {
    value.map(update_id).transpose()
}

#[inline]
fn text(input: &[u8], (offset, length): (usize, usize)) -> Result<&str, DecodeError> {
    // All generated coordinates are covered by the matching framing preflight.
    std::str::from_utf8(&input[offset..offset + length]).map_err(|_| DecodeError::InvalidText)
}

fn wrapper(input: &[u8]) -> WebSocketResponseDecoder<'_> {
    WebSocketResponseDecoder::default().wrap(
        ReadBuf::new(input),
        ENCODED_LENGTH,
        web_socket_response_codec::SBE_BLOCK_LENGTH,
        SBE_SCHEMA_VERSION,
    )
}

#[inline]
fn root(input: &[u8], template: u16, block: u16) -> Result<LayoutCursor<'_>, DecodeError> {
    let mut cursor = LayoutCursor::new(input);
    cursor.header(SBE_SCHEMA_ID, SBE_SCHEMA_VERSION, template, block)?;
    cursor.bytes(usize::from(block))?;
    Ok(cursor)
}

/// Generated accessors assume valid lengths. Check dimensions/spans first,
/// without interpreting domain fields or copying group entries.
fn validate_wrapper(input: &[u8], limits: DecodeLimits) -> Result<(), DecodeError> {
    let mut cursor = root(
        input,
        web_socket_response_codec::SBE_TEMPLATE_ID,
        web_socket_response_codec::SBE_BLOCK_LENGTH,
    )?;
    if cursor.u16()? != 19 {
        return Err(DecodeError::UnsupportedLayout);
    }
    let count = usize::from(cursor.u16()?);
    if count > limits.max_rate_limits {
        return Err(DecodeError::LimitExceeded);
    }
    cursor.bytes(count.checked_mul(19).ok_or(DecodeError::LimitExceeded)?)?;
    let id_len = usize::from(cursor.u8()?);
    cursor.bytes(id_len)?;
    let length = usize::try_from(cursor.u32()?).map_err(|_| DecodeError::LimitExceeded)?;
    if length > i32::MAX as usize {
        return Err(DecodeError::LimitExceeded);
    }
    cursor.bytes(length)?;
    cursor.finish()
}

fn validate_depth(input: &[u8], limits: DecodeLimits) -> Result<[usize; 2], DecodeError> {
    let mut cursor = root(
        input,
        depth_response_codec::SBE_TEMPLATE_ID,
        depth_response_codec::SBE_BLOCK_LENGTH,
    )?;
    let mut total = 0usize;
    let mut counts = [0; 2];
    for side in &mut counts {
        if cursor.u16()? != 16 {
            return Err(DecodeError::UnsupportedLayout);
        }
        let count = usize::try_from(cursor.u32()?).map_err(|_| DecodeError::LimitExceeded)?;
        *side = count;
        total = total.checked_add(count).ok_or(DecodeError::LimitExceeded)?;
        if total > limits.max_levels {
            return Err(DecodeError::LimitExceeded);
        }
        cursor.bytes(count.checked_mul(16).ok_or(DecodeError::LimitExceeded)?)?;
    }
    cursor.finish()?;
    Ok(counts)
}
