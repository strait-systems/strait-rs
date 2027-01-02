# Connection Lifecycle and Capacity Contract

Connection correctness is part of production acceptance, alongside single-writer
ownership and low tail latency. Initial implementations are Binance Spot and USD-M
WebSockets plus product-specific snapshot requests: Spot selects a separate persistent
WebSocket API SBE session; USD-M retains REST snapshots. Spot REST SBE is a benchmark
comparison, not an automatic fallback. Future transports follow the same ownership, limits,
liveness, and recovery principles, with their actual framing/delivery semantics;
this contract does not claim they are implemented or mandate a universal transport trait.

## Lifecycle and Ownership

An admitted attempt moves from dialing to transport established, then to
streaming after the feed's subscription requirements are met. A direct
subscription can complete at upgrade. An explicit subscription must wait for
its matching acknowledgement. On failure, retire the attempt before retry
wait or terminal stop. Cancellation from any state enters stopping and
prevents new admission. Report stopped only after cleanup completes.

The writer tracks synchronization separately for each instrument. Streaming
can coexist with `Syncing`, `Invalid` or `Live`. Even a `Live` view requires
[freshness and an age check](latency.md#freshness-and-overload) at use time.

The connection manager owns the registry, shared admission and venue-wide
budgets. Each supervisor owns one connection's lifecycle, including deadlines,
generation allocation and retry scheduling. It decides whether and when to
retry, then obtains admission before starting the attempt. A shared budget can
delay or deny that attempt even when local backoff has expired.

Each connection serializes outbound subscriptions, heartbeats and close messages.
Readers deliver ordered inputs. Pipeline control propagates failure and cancellation
independently of the data queue. Only the instrument writer advances the sync
cycle and mutates the book. Reject late reads, acknowledgements, snapshots and
timers using the applicable connection generation and instrument cycle.

Configure bounded DNS/connect/TLS/handshake, subscription, snapshot, idle/liveness,
and close/shutdown deadlines as applicable. Handle clean close, abrupt EOF, resets,
reader/writer failure, and silent blackholes explicitly. Supervision and watchdogs
must run without new depth arrivals and must not queue behind saturated data traffic.
On disconnect, invalidate every dependent instrument promptly and retire old inputs.
Cancel/join old producers before activating a replacement; no duplicate live readers,
subscriptions, or reconnect attempts for the same connection generation.

### Supervisor handoff

The [slot](../../src/connector/pipeline/slot.rs) already handles local loss
and replacement. The external handoff below is a contract for supervised
readers. The [binary reader](#binary-websocket-reader) handles one attempt.

1. **Retire.** On depth disconnect or delivery loss, the FIFO records the
   first loss and blocks delivery. The slot calls `Writer::invalidate_source`
   before `Reader::stop_generation`. Pipeline control reports the pipeline,
   retired `Source` (slot and generation), FIFO loss and any reader diagnosis
   to the supervisor. Preserve the cause before socket drop. Ignore duplicate
   or stale reports when scheduling retries.
2. **Replace.** After cleanup, backoff and admission, the supervisor dials
   off the worker with a strictly newer generation. Transfer the candidate
   socket with the expected retired source and proposed generation. Release
   cancelled, stale or rejected candidates. Never wrap or reuse an identity.
3. **Confirm.** The reader proposes `ReaderEvent::Reconnect`. The FIFO accepts
   only a matching retired source and newer generation. The reader checks
   the source on its next poll before using the candidate and reports the
   outcome. The writer starts a new cycle before applying replacement data.
   A stop wins over any pending replacement.

Bound pending reports and commands by count and retained bytes per slot and
in aggregate. Serialize replacements per slot. Retain each generation's
first terminal outcome until acknowledgement or shutdown takes ownership. Reserve failure and
cancellation delivery independently of both depth and ordinary commands.
Wake parked owners and recheck before sleeping. Never block the worker on
admission, retry timers, joins or a full control queue. On handoff timeout
or channel loss, escalate to the pipeline owner. If installation is uncertain,
confirm retirement or stop the pipeline before authorizing another attempt.

### Recovery decisions

| Observed condition | Scope and action |
| --- | --- |
| Dial failure, EOF, transport silence or Pong timeout | The supervisor retries transient failures under the [retry policy](#reconnect-backoff-and-jitter). Invalidate all dependent books on loss of an installed depth source. |
| Invalid configuration, confirmed authentication failure or unsupported protocol | Stop automatic attempts for that configuration. Preserve a bounded reason. An upgrade rejection alone does not identify an authentication failure. |
| Full FIFO with no loss | Drain under the processing budget. Continue control polls. Loss of a required input retires the active source. |
| Sequence gap or replay overflow | The writer invalidates the affected instrument. Use a [new cycle and receipt cutoff](../architecture.md#incremental-delivery-and-recovery) on a continuous source when isolation is safe. Otherwise retire the source. |
| Snapshot timeout or API connection loss | Fail affected requests. Retry within admission, synchronization deadline and replay bounds. Keep independent healthy depth streams running. |
| Venue rate limit | Apply the venue cooldown to the affected admission budget. Preserve retry timing across reconnects. |
| Failed invalidation, worker exit or stall | The pipeline owner treats all dependent output as unusable and follows [worker shutdown](../architecture.md#worker-lifecycle). |

Carry the operation, bounded failure category and optional venue status and
retry time across the decision boundary. Never forward peer text or credentials.
A snapshot client correlates its request ID and API session, where applicable,
with the instrument, depth source and writer cycle. Reject late successes
and failures before they can change the current book or trigger a retry for
another request. Apply independently valid venue-wide limits even when the
request has expired.

### Binary WebSocket reader

The [reader](../../src/connector/websocket.rs) covers one connection attempt.
Dial before reception on a Tokio runtime with I/O and time enabled. Keep its
driver running through pipeline shutdown. One timeout covers DNS, TCP, TLS
and upgrade. Dropping the future cancels delivery. An OS resolver call already
running on Tokio's blocking pool can outlive cancellation. Use trusted public
endpoints without secrets. Only literal loopback permits plaintext. WSS uses
rustls hostname and certificate checks with WebPKI roots. There are no
redirects, proxies or compression. The public endpoint-based dialer never
adds credentials.

Move the upgraded reader to its assigned slot before the first poll. The worker
owns all reads and automatic replies. Reactor wakeups unpark that worker.
Each receive poll permits one TCP read plus buffered work, yielding even for
empty continuation floods. Configure frame and reassembled message caps.
The 8 KiB initial read buffer can grow for frames. The 1 KiB write limit
covers automatic responses. Account separately for TLS, kernel buffers,
fragment assembly and [payload ownership](testing.md#websocket-transport).

Only complete binary messages enter the FIFO. Ping queues a matching pong.
Control polls flush it before more reads and enforce pong and idle deadlines
even with a full FIFO. Control traffic resets transport silence only. Close
gets one best-effort reply poll. EOF, protocol errors, oversized messages
and timeouts retire the source through pipeline control. Invalidation precedes
socket drop. Local shutdown aborts the socket without a close wait.

[Loopback tests](../../tests/websocket.rs) exercise the reader and pipeline.

### Spot SBE Diff Depth

Enable `spot-sbe-stream` and call
[`spot::websocket::connect_btcusdt_depth`](../../src/connector/binance/spot/websocket/subscription.rs)
with a source, an Ed25519 API key identifier and transport limits.
The [Binance SBE stream rules](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md)
allow a direct upgrade at `wss://stream-sbe.binance.com:9443/ws/btcusdt@depth`.
The key travels only in `X-MBX-APIKEY`. Use a key without trading permissions
and never pass private signing material. The local limit is 1–256 visible
ASCII bytes. Review the [logging restriction](security.md#input-and-transport)
before enabling this feature.

There is no separate subscription acknowledgement. Move the reader into
its assigned slot and validate binary updates against `BTCUSDT` at the writer.
A successful upgrade gives no evidence of depth freshness or book alignment.
Any text frame, including a shutdown notice, retires the source as a protocol
disconnect. This attempt does not schedule a replacement.

Binance sends Ping every 20 seconds and allows one minute for Pong. Configure
idle time with scheduling margin and a Pong flush timeout below one minute.
The five client messages per second limit covers Pongs, Pings and JSON commands.
This reader only sends Pongs among those three. As a conservative local policy,
a Ping within 201 ms of a completed Pong flush retires the source before the
next reply. This can reject a burst even when the venue would allow it.
The caller owns admission across attempts (300 per IP per five minutes),
renewal before the 24-hour connection limit and recovery. Each attempt uses
one of the 1,024 streams allowed per connection.

## Reconnect, Backoff, and Jitter

Classify retryable network/venue failures versus unsupported configuration/protocol
errors. Do not loop on permanent errors. Every reconnect attempt is cancellation-aware
and constrained by per-connection and venue/global admission budgets.

Use configurable capped exponential backoff with full jitter as the initial policy:
for consecutive failed attempt index `n`, sample delay uniformly from zero to
`min(max_delay, initial_delay * 2^n)`. Compute the cap with saturation/checked arithmetic;
configure initial/max delays, retry budget/window, and exhaustion/cooldown behavior.
Honor applicable server retry-after minimums before adding spread. Do not reset the
failure counter just because TCP connects; reset after a configured stable healthy
streaming interval. Independently seed connection schedules so fleet recovery does
not synchronize. Tests inject a deterministic RNG and clock; production avoids a
shared identical deterministic schedule. A zero jitter sample must still respect
global attempt rate limits.

Bound concurrent dials, snapshot requests, subscriptions, and scheduled retries. Enforce
venue-wide limits across connections, including control messages where applicable.
Document feed-specific limits against official protocol documentation when implementing
or changing a feed; no venue limit or sequence formula is assumed here. Record attempts,
delays, exhausted budgets, rate-limit responses, and time to usable fresh books.

## Protocol Continuity and Resynchronization

Sequence validation is product/feed-specific and stays in each pure sync machine.
Document snapshot alignment and handling of ranges, duplicates, out-of-order inputs,
missing sequence fields, gaps, and sequence reset across generations. Do not assume
simple `last + 1` continuity or that Spot and USD-M follow identical rules.

Validate per instrument even when streams share a socket. Connection generation
identity does not replace sequence validation. Lost required input, gaps, or overflow
invalidate affected state; never skip increments to keep up. A reconnect restores
subscriptions and obtains/aligns snapshots before publishing `Live` and `Fresh`.
A healthy replacement socket alone never restores a book to usable state.

## Liveness and Stale Data

Track transport heartbeat/ping-pong health, last received complete message, last
accepted depth input per instrument, oldest queued input, and consumer view age
separately using local monotonic time. A heartbeat or another active instrument does
not prove a quiet instrument's depth is fresh. Apply
[freshness and overload](latency.md#freshness-and-overload), including `Unknown` when
evidence is missing. Product-specific inactivity rules account for quiet markets;
no-message timeout is a policy signal, not proof that the exchange missed an update.

Configure protocol-aware heartbeat response and detection deadlines. Serialize
outbound control traffic and reserve bounded scheduling capacity for it, while
respecting venue limits. Measure watchdog/control delay under flood and snapshot
recovery. Stale-but-sequence-valid backlog may catch up without dropping updates;
persistent staleness triggers the documented bounded recovery policy.

## Multiple Connections and Traffic

Record per-connection and aggregate connection count, subscriptions/instruments,
messages per second, bytes per second, levels per message, peak/burst duration,
consumer rate, book depth, and recovery workload. **Dozens of messages per second**
are an initial representative case, not a proven capacity ceiling or a sufficient
high-load definition. Large updates and many simultaneous connections can dominate
work even at that per-connection rate. Numerical supported capacity follows measurement.

Bound open/in-flight connections, tasks, timers, file descriptors, transport buffers,
queues by count/bytes, retained books, and aggregate memory. Allocate admission budgets
before establishing new resources. No task/thread per price level or unbounded queue
is allowed. Do not require a dedicated OS thread per connection; shard ownership and
runtime work with measured fairness while preserving one book writer per instrument.

A noisy or recovering connection must not starve unrelated readers, writers, control
signals, or consumers. Define blast radius: socket failure affects its subscriptions;
per-instrument sequence failure need not restart an otherwise healthy shared socket.
Prefer instrument-scoped recovery where the feed permits it. If protocol constraints
require socket-wide recovery, invalidate all affected books and report that scope.
Batch/control limits and async queues must preserve order and no-silent-drop delivery.

Apply [fair scheduling](../architecture.md#fair-scheduling) across connections.
Reserve time for outbound heartbeat responses and failure delivery even when
every reader is busy. Keep cancellation and deadline checks runnable when a
FIFO is full. A reader waiting for data must release the worker.

For multiplexed feeds, measure delay per instrument as well as per connection.
A hot instrument can delay peers on the same FIFO. Preserve receipt order and
use subscription regrouping or separate pipelines if peer latency exceeds its
budget. Revalidate continuity when changing the active source.

## Acceptance and Observability

Use fake clocks/RNGs for deterministic state/backoff tests and local controllable
servers for transport integration. CI never relies on a live exchange.
The [roadmap](../roadmap.md) assigns these checks to successive milestones.
Run each applicable check when the capability lands and retain it thereafter.

- **Phase 4, single connection.** Cover clean and abrupt disconnects, failed
  dial/TLS/subscription, blackholes, missed heartbeats, delayed frames, failed
  snapshots and cancellation at every stage. Test snapshot races, duplicates,
  out-of-order inputs, gaps and stale generations. Check backoff bounds and
  overflow, cooldowns, retry exhaustion, admission denial and stability-based reset.
  Extend [slot lifecycle coverage](../../tests/pipeline_lifecycle.rs) through
  the supervisor. Saturate data and command queues, race stop with a completed
  dial and deliver duplicate losses and late snapshot errors. Verify one
  retirement, no leaked candidate, no stale retry and continued peer progress.
- **Phase 5, integrated books.** Verify invalidation and time to fresh views
  after recovery. Exercise quiet feeds, backlog and slow consumers under the
  initial dozens-of-messages/s case and larger sustained and burst workloads.
- **Phase 6, multiple instruments and connections.** Scale connection counts.
  Test reused symbols across products, multiplexed isolation, noisy neighbors,
  independent retry schedules and global limits during simultaneous reconnects.
- **Phase 7, sustained operation.** Verify task, socket, timer and memory plateaus
  across repeated reconnects and injected faults. No stale output may be labeled
  fresh and no lost increment may count as successful work at any phase.

Report connected/connecting/backoff counts, subscription health, heartbeat/depth
ages, queue age/depth, retry causes/delays, gaps, stale transitions, invalidations,
resource/admission failures, and time from failure to usable fresh state. Labels
have bounded cardinality; avoid accumulating unique generation IDs in metric labels.
Measure p99/p99.9, throughput, CPU/headroom, allocations, syscall/kernel costs, and
control/failure-detection delay for the aggregate workload and individual connections.
This contract specifies planned acceptance requirements; no capacity is certified yet.
