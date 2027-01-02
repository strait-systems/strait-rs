# Spot synthetic SBE fixtures

Run `python3 tests/fixtures/binance/spot/generate.py` from the repository root.
The script has no dependencies, network use, RNG or timestamps from the host.
It recreates all five binary files deterministically from the XML layouts listed below.

These are synthetic, not exchange recordings. Small fixtures encode:

- BTCUSDT update range [101,103], event UTC 1700000000000000us.
- Price exponent -2, quantity exponent -3.
- Increment bids (6500000,1250), (6499900,0); ask (6500100,2000).
- Snapshot update ID 100, bids (6500000,1500), (6499900,2500); ask (6500100,2000).
- Wrapper request ID `snap1`, status 200 (or 429), one request-weight/minute entry
  with limit 6000/count 250. These are fixture values, not configured admission budgets.
- Error -1003, message `Too many requests`, absolute retry time 1700000005000000us.

Large fixtures have 64 levels per side for increments and 5000 per side for
snapshots. Prices remain ordered and quantities positive. Tests assert explicit
expected values independently of decoding, and fuzz smoke exercises truncation,
byte corruption, bad layouts, identity mismatches and over-limit payloads.

## Offline protocol

The [Spot subscription](../../../../docs/engineering/connections.md#spot-sbe-diff-depth)
uses SBE Diff Depth. A separate persistent WebSocket API SBE snapshot session
is planned and still needs comparison with warmed HTTP. The offline fixtures
exercise decoding and sequence actions without credentials. The
[replay](../../../../examples/spot_replay.rs) simulates application without
updating a book. See [offline checks](../../../../docs/engineering/testing.md#spot-sbe) and
[benchmarks](../../../../docs/engineering/testing.md#component-benchmarks).

## Protocol Sources and Supported Layouts

Checked against official Binance sources on 2026-10-08:

- [SBE market streams](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md)
- [Stream schema 1:0](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/stream_1_0.xml)
- [API schema 3:5](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/spot_3_5.xml)
- [Production API schema lifecycle](https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/sbe_schema_lifecycle_prod.json)
- [SBE request/response configuration](https://github.com/binance/binance-spot-api-docs/blob/master/faqs/sbe_faq.md)
- [Snapshot alignment and continuity](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly)

| Message | Schema | Template | Root bytes | Group entry/count encoding |
| --- | --- | --- | --- | --- |
| Diff Depth | 1:0 | 10003 | 26 | 16 bytes, uint16 count |
| WS wrapper | 3:5 | 50 | 3 | rate limits: 19 bytes, uint16 count |
| Nested depth response | 3:5 | 200 | 10 | 16 bytes, uint32 count |
| Nested error response | 3:5 | 100 | 18 | no groups |

All integers are little-endian. The WS wrapper contains a string request ID and a
length-delimited nested SBE message; **the depth snapshot itself has no symbol**.
The future session must bind each unique in-flight request ID to full instrument
identity, connection generation and sync cycle before delivering it to the owner.
Echoed IDs do not establish provenance by themselves.

The decoder deliberately rejects unknown schema versions/templates/block lengths,
bad UTF-8, invalid numerics, mismatched IDs/symbols, trailing bytes, excess groups
and excess levels. It does not attempt untested forward-compatible parsing. This
fail-closed policy needs an operational schema-update procedure before live use.
Future SBE compatibility must use the extension rules; unknown required input must
never silently continue as a successful update. A deprecated-schema flag is exposed.

API response errors preserve `retryAfter` and `serverTime` as **absolute UTC
microseconds**. The future manager must derive a conservative cooldown with clock
alignment, not subtract these directly from a local monotonic clock.

The stream uses `<symbol>@depth` at 20ms. `@depth20` is a top-20 snapshot product,
not the initial snapshot for an advertised deeper book. `@bestBidAsk` allows server
auto-culling. Control requests/ACKs/server-shutdown events still use JSON. API
schema 3:5 and stream schema 1:0 are separate codecs and version lifecycles.

## Sequence Gate Integration Boundary

The writer is the sole caller of `SequenceGate`. Inputs arriving before a snapshot
return `AwaitSnapshot`; **the caller must retain these inputs in a count/byte-bounded
buffer**, not discard them. That buffer and its overflow/failure path are not supplied
by this protocol component. After successful snapshot application, replay buffered ranges
in original stream order. Covered ranges are duplicates; advancing ranges must cover
the next required update ID. A gap invalidates the cycle. Overlapping advancing
ranges are supported; out-of-order uncovered input is not reordered to hide a gap.

Pass the writer's synchronous book operation to `snapshot` or `update`. The gate
skips it for rejected, duplicate, stale or pre-snapshot inputs. For accepted
inputs it runs once under the gate's exclusive borrow. Only success advances
the ID and returns `Decision::Applied`. An application error propagates with
the gate already invalid. The gate cannot undo partial book mutations.
On decode, overflow or transport failure the writer must call `invalidate`.
All failures require an independent path to report an unusable book. Restart
requires a strictly newer instrument sync cycle and a nondecreasing connection
generation. This component does not generate IDs or perform automatic retries.

`Following` means only that the accepted sequence has bridged the snapshot. Book
validity, queue age, inactivity and consumer view expiry remain separate requirements.
The offline example uses a no-op in place of a book and publishes no views.

Keep borrowed views within the lifetime of the input and decoder. Prices and
quantities compare integer units only. Keep levels with their instrument and
batch scales, validate both scales on application and rebuild or convert exactly
before changing scales. See [numeric types](../../../../src/market_data/numeric.rs)
and [decoder storage](../../../../src/market_data/buffer.rs).
