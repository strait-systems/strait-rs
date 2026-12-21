# Single-attempt WebSocket transport

## Implemented boundary

[`Session`](../src/connector/session/transport.rs) owns one connection attempt:
request, lifecycle, unsplit WebSocket, exclusive SPSC producer, bounded receive
settings and deadlines. [`ReaderThread`](../src/connector/session/transport/thread.rs)
runs multiple sessions on one dedicated OS thread/current-thread Tokio runtime.
Placement reuses the existing Linux physical-core validation/readback; `Unpinned`
is explicit development mode. Linux execution remains unverified on this Mac host.
Thread start means spawned, not transport established; observe each session status.

Hostname DNS can additionally use Tokio blocking workers. The reader runtime caps
that pool at the admitted session count; this single-attempt slice creates at most
one dial per session. A timed-out/cancelled OS resolver call cannot be forcibly
cancelled by dropping its future. Runtime teardown keeps ownership and can await it;
join may therefore time out while retaining the reader handle. Do not start a
replacement shard until joined. DNS latency/retention under a broken system resolver
is an explicit gap, not a claim of bounded resolver completion. Local-IP tests avoid
DNS and do not verify that path.

Each session constructs its queue and status observer during setup. Thread admission
bounds session count and aggregate queued payload bytes before dials start. Queue
setup, queue metadata, transport/TLS buffers and multiple shards still require the
future manager's aggregate admission. This is not a full connection manager.

The path is: complete Binary/Text application message → monotonic receipt timestamp
→ bounded independent Bytes copy → non-waiting SPSC push → external writer dequeue.
The configured application kind is enforced; an unexpected data kind fails the
attempt, rather than sending an unrecognized control response into a book decoder.
The adapter does not decode, mutate books, correlate requests or publish views.

Established transport remains `Phase::Established`. It never claims an acknowledged
subscription, `Active`, synchronized/Live book or Fresh data. Product subscription
commands/acks, Spot authentication/feed routing, client-initiated heartbeats,
instrument invalidation/publication, snapshots, retries/backoff and venue/global
admission are not implemented in this slice. USD-M REST scheduling stays deferred.
No live exchange is contacted by the tests/probe.

## Scheduling, control and shutdown

- One task owns the unsplit socket. There is no split sink lock, sender task,
  extra data handoff, per-message spawn, formatted routing string or data notification.
- Read immediately available messages without waiting to form a batch. Every turn
  is bounded by configured event count and elapsed time, then yields. Counts include
  flush completion/control events. The reader awaits readiness on an empty socket;
  the external writer can poll its SPSC continuously.
- Ping relies on tungstenite's automatic Pong. Explicit pending `poll_flush` drives
  control writes even if there is no new depth. Pending flush still polls inbound
  messages. A write deadline starts on the first pending Pong and is not extended
  by subsequent Pings. No duplicate manual Pong is sent.
- Cancellation, queue failure, idle/write deadlines and periodic queue-age checks
  receive service before ready data. Failure/cancellation futures register once
  during the receive loop. Timers are reset/reused rather than allocating a task
  or scheduling a new timer task for every message. Tokio/kernel work is not claimed
  absent; configured event/time turns are provisional, not hard real-time guarantees.
- Queue count/retained-byte exhaustion fails immediately; no wait, overwrite or
  missing-update continuation. A sampled queue age over the configured maximum
  fails this attempt. Contended/Unknown samples never establish freshness/health.
  Transport idle is reset by any complete message; it is independent of depth age.
- First failure is sticky, delivered through atomics/status outside the data queue,
  and fences dequeue before teardown. Peer close, requested cancellation, deadline,
  task loss and resource exhaustion remain distinguishable. Drop/aborted futures
  fence with ChildExited. Reports preserve the queue's first winning cause.
- Only after fencing can teardown await a whole close/peer-close drain, with a
  separate close deadline. Other failures drop the socket. No partial operation is
  retried on the same stream. Each failed connection leaves its neighbors running.
- Request stop, then explicitly join. Join timeout retains the OS handle; Drop only
  requests stop and does not prove termination. Reports are returned in input-session
  order, including task-failure entries. Do not join on the reader runtime or writer.

TLS verification stays enabled via the existing rustls/webpki setup. Remote endpoints
require `wss`; plaintext `ws` accepts only literal loopback IPs for local tests.
Request headers/URI are supplied during setup and never printed in normal/error
transport reports. There is no automatic redirect, proxy policy or credential fallback
added here. TCP_NODELAY is requested at dial; write buffering is immediate (threshold
zero), with a bounded maximum. This selection is a latency-oriented baseline, not
a measured comparison against Nagle/buffered writes.

## Storage and allocation scope

The configured frame and assembled-message maxima apply in tungstenite before
application admission. View length is checked again before independent copying;
Payload charges independent storage, not an unknown shared view length. The stock
library and [copy baseline](bytes-payload.md) remain in use, with no reserve patch.
One explicit content copy per admitted nonempty application message is expected,
plus library-owned frame/assembly allocations and ownership metadata where applicable.
No intermediate Vec is required by the application copy. Normal writer consumption
reclaims Payload; rejection, socket drop and retired queues reclaim elsewhere.

`read_buffer_bytes` is an initial/read-chunk setting, not a hard backing cap. Existing
logical frame/message bounds do not establish an exact allocator/BytesMut/fragmented
Vec capacity ceiling. HTTP handshake checking in the locked source also has finite
byte/packet limits, but this does not constitute an aggregate TCP/TLS memory proof.
Transient source/copy overlap, final-owner cleanup and allocator overhead remain
part of resource acceptance. Native fast imports, a pool or a custom parser are not
introduced. See [reserve experiment](websocket-reserve-experiment.md) for candidate work.

## Correctness and reproducible probe

```sh
cargo test --locked --test ws_transport
cargo test --locked --lib connector::session::transport
cargo build --locked --release --example ws_transport_profile
target/release/examples/ws_transport_profile 10000 100
target/release/examples/ws_transport_profile 10000 4096
STRAIT_PROFILE_ALLOCATIONS=1 /usr/bin/time -l target/release/examples/ws_transport_profile 10000 100
STRAIT_PROFILE_ALLOCATIONS=1 /usr/bin/time -l target/release/examples/ws_transport_profile 10000 4096
```

Local tests cover FIFO, automatic Pong while idle, orderly cancellation, Binary/Text
fragment assembly including split UTF-8, peer close, oversized messages, full queues,
handshake blackhole/cancellation/owner loss, abrupt EOF, established idle blackhole, abort fencing, endpoint/configuration
rejection, and a full/noisy connection beside a healthy connection on one reader
runtime. A duplex transport whose writes stay Pending proves that inbound application
data still reaches SPSC while Pong is blocked, then the control deadline fires.

The probe uses one local TCP server OS thread/current-thread runtime, one dedicated
reader OS thread/runtime, and a polling main OS thread as raw-input writer. All are
unpinned. It sends 10000 deterministic sequence-tagged binary messages in scheduled
32-message bursts, 1 ms apart (nominal 32000 messages/s). This is an offered schedule;
socket backpressure and sleeps can delay it. No scheduled-send lateness or socket
receive timestamp is measured; there is no independent open-loop ingress acceptance
claim. Every successful run checks all offered/admitted/processed counts and FIFO.

Timing ends at writer dequeue and starts at complete application delivery before
copy/admission. It includes copy/SPSC delay, excludes pre-delivery network/framing
and book/publication work, and is not end-to-end market-data latency. Samples are
preallocated outside allocation counting; results sorted after input processing.
The loop has a finite overall deadline and the probe requests stop and joins.

Initial environment: Darwin 24.6 x86_64, Rust 1.97.1, default release, unpinned,
uncontrolled background load. No real exchange, TLS, Linux affinity or book code.
Run order 100/4096/4096/100; no compilation overlaps these runs.

| Payload bytes | Processed | Receipt→dequeue p50, us | p99, us | p99.9, us | Maximum, us |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100, run 1 | 10000 | 0.515 | 13.820 | 50.115 | 59.408 |
| 100, run 2 | 10000 | 0.521 | 16.853 | 59.082 | 70.300 |
| 4096, run 1 | 10000 | 0.576 | 16.478 | 40.088 | 68.841 |
| 4096, run 2 | 10000 | 0.580 | 19.295 | 40.930 | 52.827 |

Each completes around 315–317 ms with 10000 offered/admitted/processed. These establish
a runnable initial baseline; there is no previous implemented transport baseline,
agreed operating budget or supported-capacity conclusion.

Separate allocation/resource runs enable the System-delegating atomic allocator
counter across all three threads, including setup, server frame creation, transport,
copying and join cleanup. They cannot attribute allocations to reader versus server
or claim per-message steady-state counts. Reports occur while some main-thread
objects remain alive. Per-thread CPU, peak outstanding requested allocation,
allocation stacks and reader-specific syscall profiles remain missing.

| Payload bytes | Alloc / realloc / free calls | Allocated / freed requested bytes | Process user / system seconds | Max RSS bytes |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 20148 / 13 / 20122 | 2567696 / 2269808 | 0.34 / 0.05 | 2334720 |
| 4096 | 20148 / 15 / 20122 | 82589998 / 82292110 | 0.34 / 0.06 | 2592768 |

Resource samples take about 0.31–0.32 s wall; process CPU exceeds one core because the
writer intentionally spins while reader/server also run. It is not headroom evidence.
`time -l` message/context-switch counters are retained raw; they are not relabeled
as socket syscall counts. Instrumented runs are separate from the timing table;
their 100/4096-byte p99.9 values are 36.961/32.415 us. No instrumentation overhead
estimate follows from these noisy samples. Final raw logs:
`/tmp/strait-ws-tcp-final-clean-{100,4096}-{r1,r2,profile}.log`.
Earlier initial runs in `/tmp/strait-ws-tcp-{100,4096}-{r1,r2,profile}.log`
recorded uninstrumented p99.9 between 30.693 and 50.851 us. Intermediate
`final-*` runs overlapping validation compilation are excluded. The final-clean
repetition above finished after validation builds, with no compilation overlapping.
Variation prevents attributing small timing differences to the review changes.

## Review and remaining gates

The follow-up [multi-connection probe](websocket-multi-load.md) adds explicit
shared/dedicated reader and writer-group experiments. It records planned-arrival
delay so a lagging source cannot hide behind short queue residence. These local
results supplement the baseline above; full aggregate/fault/soak acceptance remains open.

Validation passed formatting, all-target/all-feature Clippy with warnings denied,
60 correctness tests (29 library, 18 Spot protocol, 6 buffer/boundary and 7 local
transport), doc tests, rustdoc with warnings denied, and all-target/all-feature
benchmark compilation. The full suite ran before the last targeted transport cases;
the affected transport/library suites were rerun after final review changes.
Local Markdown targets and whitespace checks passed. Loopback tests required local
socket permission in this environment; the initial sandbox-denied run was not a pass.

Contract/security review found no demonstrated new single-writer, queue failure
delivery or task-cancellation violation in the implemented slice. New production
code is safe Rust; the probe reuses the previously reviewed System allocator wrapper.
No package upgrade, custom parser or production dependency patch was introduced;
Tokio io-util is now an explicit feature used by tests/transport (already present
transitively in the locked graph). New failure reasons preserve sticky queue causes.

The full supervisor/product pipeline is unfinished. Required remaining evidence
includes TLS failure/verification tests, continuous flood/control fairness timings,
multi-connection aggregate load and recovery/soak, physical-core deployment,
resource-credit bounds, telemetry overhead, actual writer invalidation/sync/publication
and end-to-end freshness/tail budgets. Advisory scan/Miri/fuzz and reader CPU/stack/
kernel profiles were not performed. Current status: local single-attempt transport
implemented and tested, production acceptance incomplete.
