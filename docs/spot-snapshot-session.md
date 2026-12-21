# Spot persistent snapshot request session

The [Spot supervisor](spot-supervisor.md) now owns bounded full-attempt retries above
this session. It preserves permanent authentication/protocol failures and leaves
429/418 budgets halted; the standalone session does not reconnect internally.

## Implemented scope

[`snapshot_session::Session`](../src/connector/binance/spot/snapshot_session.rs)
connects the writer's `SnapshotPort` to a persistent WebSocket API connection. It
runs as one asynchronous task on a caller-supplied Tokio runtime; it never executes
network waits or book mutation on the writer. A current-thread runtime is exercised
by the loopback harness. Existing `ReaderThread::start` still admits depth transport
sessions only; the additional [Spot bootstrap](spot-bootstrap.md) now runs depth/snapshot tasks on
one dedicated reader runtime with writer coordination. Automatic restart and dynamic
SUBSCRIBE handling are not implemented; bootstrap uses the official raw stream route.

Each session belongs to one instrument, one recovery port and one cycle. The symbol
and parser limits come from that port, not a second independently supplied symbol.
A new cycle requires joining/cancelling the old producers and constructing new
owners; this session does not automatically reconnect or rebind to another cycle.

The session keeps its socket open across obsolete-snapshot retries. At most one
request is pending. IDs `s<attempt>` are unique within this one-cycle connection and
bind the pending generation/cycle/attempt ticket. Requests are JSON text generated
by the existing bounded `SnapshotRequest`; replies must be binary SBE schema 3:5.
Use [`SNAPSHOT_API_URL`](../src/connector/binance/spot/websocket.rs) for the negotiated
production endpoint. WSS retains normal certificate/hostname checks; WS is accepted
only for literal loopback addresses through the same endpoint validator as depth.
HTTP redirects, authentication and proxy overrides are not added. Tests never use
live endpoints or credentials.

A checked envelope-only parser validates wrapper layout, size, rate-limit count and
request ID before ingress. The writer alone validates the full result, exact levels,
sequence and book mutation. This extra bounded envelope pass is deliberate: transport
correlation and shared-IP rate-limit failure must precede result delivery; levels are
not decoded twice by the network worker. Unexpected/duplicate responses, wrong IDs,
text replies, unsupported schemas or malformed envelopes fail closed. Network errors
and non-rate-limit API errors are terminal for this attempt, with no automatic retry.
An insufficient valid snapshot follows the existing coordinator's bounded retry path.

## Connection, control and admission

One unsplit task serializes request sends, automatic Pong flush and close. It polls
inbound even while the outbound socket is blocked; it does not await a complete
request send before resuming reads. Dial/admission, response, control-write, idle,
maximum-session-age and close deadlines are explicit and checked without new depth
messages. Pings refresh transport activity but do not extend an outstanding response
deadline. A message-count turn limit yields to other runtime tasks; configured frame,
message and parser limits bound work per message. One maximum-sized copy/envelope
check can still delay the next control check and requires reference-machine evidence.

Cancellation and source retirement have priority over socket polling. Failure fences
the actual depth queue independently of data capacity before bounded close handling.
Dropping an unpolled/aborted/panicking session also fences the dependent writer. Stop
channel owner loss cancels. The task owner must await/join after cancellation, before
replacement. DNS resolution retains the existing Tokio blocking-pool cancellation
limitation; a runtime must cap its blocking pool and the owner must supervise join.
No internal detached resolver, heartbeat task or unbounded request queue is added.

A shared `Budget` reserves active connection slots during construction, caps dial
attempts and aggregate request weight in a monotonic sliding window, and is reused
across all snapshot sessions in its group. Events are preallocated to `weight / 2`
(the minimum admitted cost is two). Expiry/pruning and reservation occur under a
short mutex on this recovery path, with no network I/O or await while locked.
This mutex is outside the depth/book update path; no measured bottleneck claim is made.
Cancelled requests/dials retain their reservation until expiry. A separate per-session
minimum interval and lifetime request count prevent repeated immediate requests.

The [official API order-book weights](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#order-book)
are 5/25/50/250 for limits 1–100/101–500/501–1000/1001–5000; a connection costs two
weight. The [API limits](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#ip-limits)
are shared per IP, while this budget only covers participating sessions in this
process. Operators must reserve an appropriate subset of IP capacity, including
other programs/REST traffic and every applicable venue interval; the constructor
does not discover exchange limits or make an arbitrary configured quota venue-safe.
No separate manager/global registry is claimed.

A correlated 429/418 permanently halts this budget, wakes/fences its other sessions,
and sets `Report::rate_limited` on the reporting session. There is no automatic
cooldown reset or reconnect; the future manager must inspect the venue failure and
honor server retry-after before replacing the budget. Other methods/response classes
are not retried. Halting all dependent sessions is a conservative shared-budget blast
radius, including a session whose writer had reached Following; finer management
isolation and recovery remain pending. An already overlapping send cannot be revoked.

The [official connection rules](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-api.md#general-api-information)
require Pong with the Ping payload and limit session lifetime to 24 hours. Configured
maximum session age cannot exceed that duration. Reaching the deadline invalidates
this attempt; planned rotation/reconnect with jitter remains manager work. Connection
establishment, receipt of a snapshot and Following do not establish consumer Freshness.

## Ownership and resource accounting

The library's raw Bytes still receives the bounded independent-copy treatment chosen
for depth. Size/envelope validation precedes `Payload::copy_from_bytes`; the owned
result is moved through the independent capacity-one snapshot SPSC. No extra payload
clone or per-level task is introduced. Original socket backing overlaps its copy
briefly and remains subject to the existing WebSocket receive-buffer accounting.
Pending snapshot/mailbox overlap and recovery buffer budgets are documented in
[initial catch-up](spot-recovery.md). Source/transport-owned storage is additional.

Port setup clones one bounded symbol and copies decode limits once. Each recovery
request formats one bounded ID (at most 21 bytes), allocates a 1,024-byte serialization
buffer and moves it into the outbound text frame. These are explicit setup/recovery
allocations, not part of each depth update. A pending ID lives until response/failure;
frame/request buffers are reclaimed on the runtime, while delivered snapshot payloads
are reclaimed on the writer. Tokio/tungstenite/TLS, handshake, masking and close may
allocate or enter the kernel; no zero-allocation or syscall-free transport claim is made.

## Validation and reproducibility

`tests/spot_snapshot_session.rs` uses a real loopback WebSocket server to test old
snapshot → same socket/new ID → sufficient snapshot → bounded replay, exact Pong,
response blackhole, text/oversized response, wrong ID, 429, unsafe endpoint rejection
abort during handshake and a 429 fencing another active session sharing its budget. Unit tests cover shared sliding weight/dial limits,
connection slot reclamation, invalid budget settings and halt admission. Existing
protocol, recovery, reference-book and depth transport suites remain applicable.

```sh
cargo test --locked --all-targets --all-features
cargo bench --locked --bench spot_writer -- spot_snapshot --warm-up-time 1 --measurement-time 1 --sample-size 10
cargo run --locked --release --example spot_snapshot_profile -- 100
/usr/bin/time -l target/release/examples/spot_snapshot_profile 100
```

The fixed small/large fixtures supply 32 increments and a 100/101 snapshot pair.
Small snapshots have three levels; large snapshots have 10,000 levels and updates
128 levels. One writer thread, one snapshot task and one synthetic server run per
cycle on an unpinned development host. Criterion measures the entire cold cycle:
listener/setup, temporary seeded fixture writer, new recovery writer, handshake,
two snapshot requests, local server generation, replay, cancellation, close and join.
It includes deliberate extra fixture setup and local-server allocations; it is not
an isolated client transport benchmark or normal incremental latency. The allocation
probe measures complete cycles including actual writer-thread reclamation and server
cleanup, after one warmup cycle per shape. Its `catchup_total_ns` separately spans
starting the network task through observing Following, excluding final teardown and
some earlier buffer/setup work. It is not a receipt-to-view percentile.

Initial local measurements are recorded below. Shared-host scheduling, busy writer
core use, loopback server cost and instrumentation cause substantial variability.
Reference Linux placement, TLS/DNS, independent-arrival market load, concurrent books,
network stalls, rate-limit cooldown/replacement, long soak/resource plateaus and
integrated receipt-to-consumer p99/p99.9 remain evidence gaps. This slice is not a
production connector, a measured optimal transport or a capacity acceptance result.

### Initial development baseline (2026-10-22)

Environment: macOS 15.7.7 x86_64, unpinned, Rust 1.97.1, Cargo release defaults,
base HEAD `a9923d1` plus the pre-existing working tree and this change. The tests use
literal loopback WS, not TLS or DNS. Two final runs used ten samples and one-second
warmup/measurement; intervals below are Criterion estimates per **entire cold cycle**:

| Shape | Run 1 | Run 2 |
| --- | --- | --- |
| Small snapshot + 32 small increments | 579.00–632.41 µs | 608.21–1324.9 µs |
| 10,000-level snapshot + 32 × 128-level increments | 1.7976–2.4094 ms | 1.7785–1.8841 ms |

This is a first implementation baseline, not an optimization comparison with the
previous offline recovery benchmark: their timing boundaries are different. The
variation also precludes conclusions about small performance differences.

The final instrumented probe ran 100 complete cycles per shape after warmup:

| Whole-cycle counters | Small (100 cycles) | Large (100 cycles) |
| --- | --- | --- |
| Wall time inside measured window | 62.993 ms | 221.851 ms |
| Allocation / reallocation / free calls | 20,102 / 1,700 / 20,100 | 19,900 / 1,800 / 19,900 |
| Allocated / freed bytes | 340,889,728 / 340,889,600 | 475,665,400 / 475,665,400 |
| Task-start-to-Following accumulated time | 40.049 ms | 165.121 ms |
| Requests / delivered results | 200 / 200 | 200 / 200 |
| Dequeued / replayed increments | 3,200 / 3,200 | 3,200 / 3,200 |

Counts include synthetic server work, temporary fixture book, runtime/task/socket
setup, receive copies, writer reclamation and per-cycle teardown. Runtime destruction
is outside the window. Two 64-byte net allocations in the small window remain
unattributed; these results do not prove a leak, a flat memory plateau or a fixed
production allocation budget. The earlier offline recovery zero-allocation result
still has its narrower component boundary and must not be extended to this session.

Whole-process `/usr/bin/time -l` counters (including both shapes and warmups):
0.73 s real, 0.31 s user, 0.10 s system; peak RSS 5,156,864 bytes; 6,930 involuntary
context switches; 1,535,577,636 retired instructions / 1,328,941,959 cycles. These
include main/runtime, synthetic server and busy writer work. They do not establish
per-thread CPU headroom, latency distribution or attributable kernel costs. macOS
message counters are not syscall category counts. Sampled stacks, per-thread CPU,
syscall attribution and production placement remain unavailable evidence.

Raw local artifacts: `/tmp/strait-snapshot-final-bench-r{1,2}.log`,
`/tmp/strait-snapshot-final-profile.log`, `/tmp/strait-snapshot-tests.log`,
`/tmp/strait-snapshot-final-tests2.log`. Commands are above; files are temporary.
Contract/security review found no remaining demonstrated in-scope violation after
adding checked deadline arithmetic and shared-budget halt delivery. Evidence is
incomplete for full connection acceptance and production latency/readiness.

Final validation: 77 correctness tests passed across all targets/features, including
four new snapshot-session integration tests and one shared-budget unit test. Formatting,
Clippy with warnings denied, doc tests, warning-free rustdoc, benchmark build/smoke,
local document links and whitespace checks passed. No live endpoint was contacted.
