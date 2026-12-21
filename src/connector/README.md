# Connector Design

## Status and scope

This README records the agreed connection-management design for Binance Spot and
USD-M public market data. Transport-independent session primitives are implemented; see the
[scope and initial evidence](../../docs/session-foundations.md). A
[single-attempt WebSocket transport](../../docs/websocket-transport.md) now runs
on a dedicated reader thread with local-server tests. Multi-product registry/lifecycle
orchestration and venue-wide request scheduling remain pending. A
[single-instrument Spot writer](../../docs/spot-writer.md) now integrates decoding,
sequence gating and bounded book mutation. Its additional
[initial synchronization path](../../docs/spot-recovery.md) preserves bounded increments
while retrying obsolete snapshots, with an independent result port on `WriterThread`;
a [persistent snapshot task](../../docs/spot-snapshot-session.md) now fetches real
WebSocket API responses through that port, with shared admission and local fixture
server tests. A [single-attempt Spot bootstrap](../../docs/spot-bootstrap.md) now owns
the raw depth route, gates snapshot dialing, places both I/O tasks on its dedicated
reader runtime, and coordinates writer/child shutdown. A [bounded Spot supervisor](../../docs/spot-supervisor.md) now joins old attempts,
advances generation/cycle and applies jitter/budgets before replacement. A [freshness watchdog](../../docs/spot-freshness.md) now supplies
local timing evidence and use-time checks; immutable publication and full acceptance remain pending. The legacy seeded thread API still
requires a sufficient snapshot.
Names below describe logical responsibilities rather than final Rust types or a
universal transport trait. The selected execution layout below fixes thread/task
boundaries for implementation. Synthetic and local TCP execution probes exist;
consumer publication, full recovery and production performance acceptance remain pending.

The canonical requirements remain in [architecture](../../docs/architecture.md),
[connections](../../docs/connections.md), [engineering](../../docs/engineering.md),
[latency](../../docs/latency.md), and [security](../../docs/security.md).

## Connection management

`ConnectionManagement` covers WebSocket sessions and REST requests. It owns registry,
resource admission, venue/global budgets, recovery scheduling, and coordinated
shutdown. Normal depth messages go directly from readers to instrument writers;
the manager does not forward each message or mutate books.

```text
ConnectionManagement
  ├─ Registry, admission, venue/global budgets, shutdown
  ├─ WsSessionSupervisor × N
  │    ├─ Reader ── bounded input queue ──► Instrument writer
  │    └─ Serialized outbound path          ├─ Decode / product sync
  │         subscriptions, heartbeat, close ├─ Book mutation
  │                                        └─ Immutable publication
  └─ RestRequestScheduler
       └─ Reused HTTP client / bounded connection pool
            └─ Snapshot result ──────────► Instrument writer
```

Snapshot results can also originate from a supervised WebSocket API session.
Failure/control delivery is independent of a full depth queue.

### WebSocket sessions

`WsSessionSupervisor` owns one persistent session's lifecycle, connection generation,
supervised reader/sender work, deadlines, subscription acknowledgement, and recovery.
Each session has one serialized outbound path. A multiplexed socket has one lifecycle
owner, with independent synchronization state for each instrument.

Transport establishment, subscription acknowledgement, instrument sequence validity,
and freshness are separate facts. Socket failure invalidates all dependent
instruments through their writers. Instrument-specific sequence failure uses local
recovery where the feed permits it.

### REST requests

`RestRequestScheduler` owns bounded request admission, in-flight work, deadlines,
cancellation, retry policy, and response limits. It reuses an HTTP client with a
bounded connection pool; the HTTP client manages underlying connection reuse.
The implementation must verify the client's actual resource behavior. A separate
application supervisor for each pooled TCP connection is not required.

A failed snapshot request affects that recovery operation; it does not by itself
invalidate unrelated, healthy depth streams. Retries remain bounded and obey
product-specific and shared venue budgets.

### Initial product mapping

| Operation | Management |
| --- | --- |
| Spot SBE depth stream | WebSocket session supervisor |
| Spot snapshot | Separate persistent WebSocket API SBE session, with bounded in-flight requests and request/response correlation |
| USD-M depth stream | WebSocket session supervisor |
| USD-M snapshot | REST request scheduler using a reused HTTP client |

Spot REST SBE remains a benchmark comparison, not an automatic fallback.
Snapshot requests/results carry the relevant source generation and instrument sync
cycle. Request IDs correlate WebSocket API responses to their owning request/cycle.
Only the instrument writer accepts snapshots, validates continuity, mutates the
book, and publishes validity/freshness changes. Late inputs from retired generations
or cycles are rejected; old producers are cancelled/joined before replacement.

## Low-latency implementation direction

- Resolve symbols, routing, subscription text, and bounded telemetry labels during
  setup; use compact identities in repeated processing.
- Start with the documented reader-to-writer bounded queue. Bound both item counts
  and bytes, and measure queue age. Never silently drop book-building increments.
- Keep snapshot I/O and retry orchestration outside steady-state book updates.
  Bound aggregate recovery work so reconnects and snapshots cannot consume
  uncontrolled resources alongside live traffic.
- Reserve bounded control capacity and processing opportunities. Watchdogs,
  cancellation, and failure delivery must work without new depth arrivals and under
  data saturation. Per-turn data/replay work must be bounded.
- Keep connection generations separate from instrument synchronization cycles.
  Apply the lifecycle, jitter, stable-health reset, and shutdown rules in the
  connection contract rather than inventing a second policy here.
- Use existing Tokio/WebSocket dependencies as the initial implementation baseline,
  subject to configured-path validation. Additional queues, tasks, pooling, affinity,
  or custom runtimes require a concrete reason and applicable evidence gates.

Queue sizes, connection assignment, shard capacity, supported load and numerical
latency budgets require measurements. The selected thread/task layout below remains
subject to the applicable evidence gates. Acceptance must cover steady/burst traffic, control
delay under flood, unrelated-connection isolation during recovery, mass reconnects,
and resource plateaus. There is no integrated capacity or latency claim yet; follow
[connection acceptance](../../docs/connections.md#acceptance-and-observability) and
[testing requirements](../../docs/testing.md).

## Selected execution layout

Decision: implement paired reader/writer shards as the current low-latency baseline.
This is an agreed implementation direction, not evidence of a globally optimal
layout or production acceptance. A shard groups a bounded set of connections and
instruments; it is not a thread pair per symbol. Split whole shards first when
measured receiving or processing load requires more capacity.

```text
Reader shard: dedicated OS thread        Paired writer: dedicated OS thread
  Tokio current-thread runtime             synchronous polling loop, no runtime
    connection A reader ── SPSC A ───────► bounded queue turns
    connection B reader ── SPSC B ───────► decode / product sync / books / publish
    protocol control and timers             failure / shutdown / freshness checks
```

- Reader and writer execute on separate dedicated OS threads. The reader thread
  drives one Tokio current-thread runtime, concurrently advancing connection reader
  tasks and bounded session control work. Each task must yield after bounded work;
  no busy loop, blocking I/O or book computation may monopolize the reader runtime.
- Each connection reader exclusively owns a distinct SPSC producer; its paired
  writer owns the consumer. Multiple reader tasks do not share a producer, even
  when executed on one thread. The writer fairly polls its input rings. Connection
  generations and ordering remain independent, and queue arrival does not replace
  product sequence validation.
- The writer runs a synchronous busy-poll loop using nonblocking queue operations;
  it does not create a Tokio task per instrument. It alone owns each assigned
  instrument's sequence/sync/cycle, recovery buffer and mutable book. Decoding,
  accepted mutation and immutable publication remain close together.
- Bound each queue turn and recovery replay work. Check generation failures,
  cancellation, shutdown and freshness at bounded intervals under both idle and
  flooded traffic. No-data periods must not stop freshness detection. Cross-thread
  failures use independent control state; a Tokio timer future is not implicitly
  driven by the synchronous writer loop.
- Target deployment binds the two threads to explicitly selected logical CPUs on
  different physical cores and reserves those cores, including avoiding competing
  work on their SMT siblings. Affinity alone does not provide isolation from other
  work or interrupts. Validate topology and affinity; do not silently advertise a
  pinned deployment when the platform cannot enforce it. CPU IDs and supported
  platform policy are implementation configuration, not hard-coded assumptions.
- Snapshot I/O, recovery admission/retry scheduling, and blocking telemetry use
  separate execution resources. Per-session protocol control/sender work remains
  supervised with one serialized outbound path; moving orchestration elsewhere
  must not starve heartbeat or close handling. Manager and REST remain deferred.

Rationale: receive and book computation can proceed in parallel; long book work
need not pause application reads. Dedicated execution resources constrain unrelated
scheduling interference. Pairing keeps routing and failure boundaries simple. It
also costs two thread/core resources per shard, cross-core transfer and continuous
writer idle CPU; receiving and processing costs need not balance. Socket buffers
and SPSC queues cannot compensate for insufficient sustained processing capacity.

Acceptance must measure independent-arrival sustained/burst and simultaneous recovery
workloads, receive-side buffering/delay, queue age, receipt-to-view p99/p99.9,
control/failure/shutdown delay, idle and loaded per-thread CPU, headroom, migrations,
and NUMA/SMT interference. Retain topology, affinity, resource limits and unavailable
counters with results. Same-thread I/O plus book processing remains a future measured
alternative, not the default implementation. Do not revise the repository's
[acceptance gates](../../docs/testing.md) to fit the selected layout.

### Implementation status

| Component | Current status |
| --- | --- |
| Bounded SPSC, byte limits, receipt timestamps, queue-age observation | Implemented primitives with local component evidence |
| Generation, single-attempt lifecycle and independent terminal notification | Implemented primitives; bounded Spot attempt supervision is available above; global registry remains pending |
| Periodic queue watchdog | Tokio helper plus synchronous backlog/control checks in synthetic writer; Spot writer freshness integrated; see [policy and evidence](../../docs/spot-freshness.md) |
| Paired reader/writer OS threads and current-thread reader runtime | Synthetic/local TCP probes plus a dedicated Spot single-instrument book writer; production placement acceptance pending |
| Affinity, physical-core/SMT placement and resource isolation | Linux affinity/readback code implemented; Linux verification and deployment isolation pending |
| Single-attempt WebSocket I/O supervision | Implemented: dedicated reader runtime, bounded turns, automatic control flush, cancellation/deadlines and queue fencing; Spot raw-route bootstrap and bounded retries available; dynamic/multi-product orchestration pending |
| Spot single-instrument writer/book | Implemented: explicit seed, SBE decode, gate/apply/commit, dedicated thread and source-failure invalidation; no Live/Fresh consumer view |
| Spot snapshot acquisition, initial catch-up and bounded full-attempt recovery | Implemented with local failure tests; USD-M REST acquisition and instrument-only recovery remain pending |
| Freshness and immutable consumer publication | Spot freshness status implemented; immutable book publication pending |
| Integrated tail-latency, CPU/headroom and failure-load acceptance | Not established |

A [multi-connection load probe](../../docs/websocket-multi-load.md) now compares
shared/dedicated readers and independent writer groups with hot, quiet-neighbor and
aligned-burst sources. It reports planned-arrival delay as well as queue delay,
Ping RTT, sampled backlog and incomplete delivery. Results are local experiments;
they do not yet select a production grouping policy or change the provisional turn budgets.

The [paired execution probe](../../docs/paired-execution.md) now instantiates the
thread layout with multiple synthetic sources and bounded writer turns.
Full multi-product/global lifecycle orchestration and publication remain pending; Spot single-instrument bootstrap/supervision are implemented above. Its unpinned local
measurements are not performance acceptance. See also
[primitive evidence and gaps](../../docs/session-foundations.md).

## Selected WebSocket receive and control design

These decisions guide transport implementation. The single-attempt receive/control
subset is implemented; see [scope, tests and measurements](../../docs/websocket-transport.md).
Neither the synthetic thread probe nor local TCP results establish production acceptance.

### Payload ownership

The SPSC input now carries `Payload`, backed by immutable `bytes::Bytes`, plus a
private trusted retained-backing charge. Decoders continue to borrow `&[u8]`.
Known Vec/boxed storage is moved into Bytes without an explicit content copy; Vec
capacity is captured before conversion. Shared slices retain the original charge.
There is no public caller-supplied charge or unchecked `From<Bytes>` import.

The locked tokio-tungstenite/tungstenite 0.28.0 path delivers binary application
messages as Bytes, but its view length alone does not identify retained allocation
size. Native transport adoption still requires a proven backing-memory bound.
`Payload::copy_from_bytes` is the explicit fallback: validate view length against a
copy limit and copy into independently bounded storage. This is the stock-transport integration baseline, not a zero-copy transport claim.
The offline receive/backlog comparison found native shared Bytes can retain more
memory and run slower for large messages; unconditional native adoption is not
selected. A native fast path needs tracked whole-backing budgets and representative
live-path evidence. Unknown source backing and copy overlap remain transport resources.
The [isolated reserve experiment](../../docs/websocket-reserve-experiment.md) also
tests prompt consumption: native handoff can win there. Its library modification is
an experimental candidate, with no production dependency patch installed.
Do not add extra clone/String/decode-and-reencode work around either boundary.

Measure unique/shared, fragmented/unfragmented and small/large messages, including
ownership metadata allocation for spare-capacity Vec inputs, copies for unknown
backing, and final release on the actual writer thread. No buffer pool is selected
before allocation/reclamation evidence. See [Bytes payload evidence](../../docs/bytes-payload.md).

Record t_receive immediately when a complete application message is delivered,
before conversion, routing or queue admission. Writer decoding borrows the queued
payload. Payload reclamation occurs on the writer during normal processing; rejection
and retired-queue cleanup are separately accounted. Enforce frame, assembled message,
read/write buffer and queue limits, including fragmented input, before unbounded
retention. Transport buffer memory and conversion overlap are additional to queue
bytes and require aggregate resource accounting.

### One session I/O task, one serialized protocol path

Use one supervised I/O task per connection, owning the unsplit WebSocketStream on
the reader runtime. Reader and sender are responsibilities within that task, not
separate stream/sink tasks in this initial design. This retains one SPSC producer,
avoids split-stream coordination and an extra sender-task handoff, and puts automatic
pong/close and explicit commands under one socket owner. The supervisor remains
responsible for lifecycle, failure delivery and teardown.

Use an explicit pending-write/flush state with nonblocking Stream/Sink polling.
An unfinished send/flush must not prevent polling inbound messages, deadlines or
cancellation; do not await an entire blocked send while suspending the only reader.
Bound write storage and outbound command count/bytes, retain ownership across Pending,
and retire the transport on a send deadline rather than retry a partially sent
command on that same stream. No unsafe custom transport/parser is implied.

In tungstenite 0.28.0, reads queue automatic pong responses, and subsequent
read/write/flush calls can emit them. Do not add a duplicate manual pong or assume
that only explicit send calls write bytes. Explicitly drive pending flushes even
without further depth arrivals. Test ping while idle, ping amid flood, blocked
outbound writes and close handshakes with the local server before accepting this
single-task pump. A separate sender task is a measured fallback if this arrangement
cannot meet read/control fairness or maintainability requirements.

### Fairness, batching and admission

Process immediately available messages without waiting to form a batch. Bound each
connection's reader turn by both message count and elapsed time, then yield to the
runtime. Use the probe's 32-message / 50-us turn as provisional configurable test
settings, not validated transport budgets. Heartbeat/control and shutdown work have
bounded service opportunities; neither unlimited data draining nor unlimited control
priority is permitted. Awaiting network readiness still uses Tokio; the reader does
not busy-spin on an empty socket.

The paired writer continuously polls one SPSC per connection with bounded turns and
independent failure/age checks. A full count/byte budget retires the affected source
and reports failure independently; do not await queue capacity, overwrite increments
or repeatedly retry to conceal overload. Commands and failures use independent
bounded control mechanisms, never the depth ring as a second producer.

Start local transport acceptance with two connections per pair, one quiet and one
bursty, then scale connection count and bytes/levels per message. Split whole shards
when measured receiving or processing headroom/age requires it; no per-core connection
capacity is assumed. Snapshot traffic remains a separate session with bounded
admission, and REST remains deferred.

Measure server planned/actual send times and delivery counts separately from complete
application receipt. Preserve schedule-to-receipt, queue residence and control-delay
observations under independent arrivals so socket buffering or delayed polling cannot
hide behind a short receipt-to-process distribution. Local plaintext transport and
TLS runs must be identified separately; neither proves production exchange latency.

## First implementation slice: Spot WebSocket supervision

The first slice targets Spot WebSocket lifecycle and the reader-to-writer boundary.
REST scheduling is deferred until the USD-M connector work. The two Spot session
roles are depth streaming and snapshot API requests; their subscriptions, response
correlation, and product rules stay product-specific.

### Ownership and task layout

Start with a supervisor owning a session generation and a supervised session I/O
task on the reader-side execution resources. Reader/sender responsibilities share
that task under the selected unsplit-stream design. The instrument writer is the paired
dedicated thread described above. This is an implementation starting point to
measure, not a claim that this task count is optimal.

| Owner | Exclusive responsibilities |
| --- | --- |
| Manager | Registry, admission permits, venue/global attempt and request budgets, coordinated shutdown |
| Session supervisor | Lifecycle state, generation, deadlines, child task handles, failure classification and retry scheduling within granted budgets |
| Reader | Inbound stream half, complete-message receipt timing, bounded delivery; no book or sync mutation |
| Sender | Serialized outbound sink, bounded control commands, bounded send/flush/close work |
| Instrument writer | Product decoding/synchronization, cycle, recovery buffer, book and publication; bounded work between control checks |

Only one admitted generation may produce inputs for a logical session. The
supervisor retains child handles, observes unexpected exits, and cancels/joins remaining
owned work on failure. Task panic and channel closure are failures, not successful
session completion. If teardown cannot finish within its deadline, report terminal
failure and do not activate a replacement while an old producer can still run.

The WebSocket library's automatic pong/close behavior must be checked when splitting
the stream: all protocol writes still need serialized ownership and timely flush.
No sender policy may assume dropping a partially completed send is safe; send timeout
retires the transport instead of reusing a potentially partial operation.

### Lifecycle

```text
WaitingForAdmission → Dialing → Established → Subscribing → Active
                         │          │             │          │
                         └──────────┴─────────────┴──────────┘
                                          ↓ failure
                                       Retiring
                                          ↓ children stopped
                               Backoff → WaitingForAdmission

Any state → Stopping → Stopped
Permanent error / exhausted retry policy → Retiring → Failed
```

Each transition is generation-scoped. Cancellation wins over scheduling a retry.
`Active` describes session protocol readiness; instrument synchronization and
freshness are reported separately. Dial/handshake, subscription, send, liveness,
and teardown have explicit deadlines. Backoff waiting holds no socket/dial permit;
retry admission is obtained before allocating the next transport's resources.
Stable-health reset uses the configured health interval, not TCP connection success.

### Reader-to-writer boundary and queue age

Each queued input owns its payload and carries its source generation and monotonic
`t_receive`. An instrument synchronization cycle is attached where the input's
meaning is cycle-specific, especially snapshot requests/results. Continuing stream
inputs use the writer's explicit cycle-admission policy; a reader does not guess
which recovery cycle owns an incoming message.

Use [canonical timing boundaries](../../docs/latency.md#measurement-boundaries):

- Record `t_receive` when a complete application message reaches the reader, before
  decoding or queue admission.
- Record `t_process` when the writer starts that input. Queue residence is
  `t_process - t_receive`, including work before enqueue. An optional enqueue
  timestamp is diagnostic and does not replace this metric.
- Track oldest pending receipt time, pending count, and retained bytes. Pending
  means admitted but not yet taken for processing; in-process work is separately
  timed. FIFO data ordering must agree with the oldest-pending record.
- A watchdog samples pending age independently of arrivals and dequeue progress.
  No pending input means no queue-age sample, not proof of fresh depth. Last depth
  input and transport liveness remain separate observations.

The queue exposes coherent enqueue/dequeue/oldest-pending bookkeeping and closure
semantics through version-validated atomic observations. Its ordering and limitations
are documented in the [implementation evidence](../../docs/session-foundations.md);
a relaxed collection of unrelated counters cannot serve as the correctness authority. Do not scan or clone the pending payload queue
on every watchdog tick. Include queue bookkeeping and clock reads in the baseline.

Data admission never waits for queue capacity and is bounded by count and retained bytes, including
the retained payload backing charged by the configured accounting policy. The initial
implementation uses a bounded `rtrb` SPSC ring with exclusive producer/consumer
endpoints and nonblocking operations. Snapshot and failure inputs use independent
paths. Atomic metadata tracks retained bytes and oldest pending receipt time;
overlapping observations return `Unknown` instead of locking payload storage.
Dropping an unpolled compatibility admission fences the generation. Oversized
input, capacity exhaustion, or receiver loss retires the affected source and reports
failure independently of the data queue. Never wait indefinitely on a full queue or
drop an increment and continue. Transport assembly and reader-local storage need
their own bounds in addition to queue limits.

### Control, failure, and retirement

Use a bounded, generation-scoped terminal status path independent of data capacity.
A terminal failure is sticky for that generation; it cannot be overwritten by a
later healthy status. Intermediate lifecycle observations may be conflated, but
terminal failure cannot disappear before the dependent writer acknowledges it.
Consumer status-channel closure is itself unusable state. Bounded outbound command
capacity and task completion supervision are separate from this status path.

On failure, fence the generation and notify dependent writers before cleanup or
backoff waits. Each writer checks source status between bounded data/replay turns,
publishes unusable state, and rejects retired inputs. A failure that races an already
executing action is observed at the next control boundary; detection and publication
delay must be measured. The supervisor never publishes book state on the writer's
behalf. Consumers still check age at use time if a writer stops making progress.

After notification, cancel producers, join them within the teardown deadline, and
release queued payloads/resources with bounded cleanup work. Replacement requires
the relevant retirement acknowledgement and completed producer teardown. Clearing
old data is not a silent-drop success: the generation has already failed and its
instrument state must rebuild.

Watchdog ticks are per session/owner as needed, not registered per message. Data
turns and control work have bounded scheduling policies; neither unlimited data
draining nor unlimited control priority is acceptable. The concrete intervals,
turn limits, catch-up policy, and deadlines are explicit configuration values to
exercise under load, not numerical performance promises in this design.

### Delivery and evidence sequence

1. Implement generation/lifecycle transitions and bounded queue/timing/status
   interfaces, with deterministic boundary and failure tests and an accompanying
   queue benchmark/profile baseline.
2. Add supervised transport with a controllable local WebSocket server. Test EOF,
   blackhole, blocked send, overflow, child exit, cancellation, and teardown races.
3. Add budgeted jittered retries, deterministic clock/RNG tests, and simultaneous
   session failures. Verify global admission even when sampled backoff is zero.
4. Integrate Spot subscriptions and snapshot request correlation, then feed the
   existing protocol core. Check official feed rules and configured library behavior
   at implementation time; no generic supervisor decides sequence validity.

Each implemented slice carries its applicable correctness and resource evidence.
Measure stage latency, offered/delivered/failed counts, control detection delay,
allocation/reclamation, CPU and kernel costs; transport load tests need independent
arrivals. Queue microbenchmarks cannot establish receipt-to-view latency. Before
book integration, tests use an explicit receiving harness, not a fictional live book.
Dashboards and long-term metric export can follow; timing capture, watchdog state,
and local reproducible evidence belong in the first slice.

Spot writer [freshness policy and observer checks](../../docs/spot-freshness.md) are implemented as a local prototype; immutable book publication remains pending.

The Spot supervisor actively detects expired writer watchdog evidence (including
startup without evidence), fences with Deadline and joins both old OS threads
before bounded retry. This runs in existing management polls; see
[watchdog and thread/task joins](../../docs/spot-freshness.md#supervisor-actively-detects-a-stalled-writer).
