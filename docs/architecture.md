# Architecture

Keep one crate while the two Binance product connectors and shared book are being
built. Separate product modules provide independent contribution areas.
Introduce workspace crates only when independent dependencies, publishing, or build
isolation justify them.

## System Context

The diagram below describes a proposed trading-system context around Strait.
Only the public market-data portion belongs to the current repository scope;
strategies, OMS, private account streams, order execution, risk control, Kafka,
and databases are external integration concepts, not implemented capabilities or
additional roadmap commitments. The initial Binance Spot / USD-M scope remains
unchanged; see the [roadmap](roadmap.md) and [implemented Spot core](../tests/fixtures/binance/spot/README.md#offline-protocol).

[![Proposed system architecture: exchange connections, instrument writers, latest market views, strategies, account owner, risk checks, and persistence](architecture.svg)](architecture.svg)

[Open the full-size diagram](architecture.svg).

Boxes represent logical responsibilities, not necessarily separate tasks, queues,
threads, or crates. Solid arrows represent data flow or calls; dotted supervisor
arrows represent lifecycle management. Failure/recovery flows and persistence
workers are omitted from this overview; the existing engineering and connection
contracts still apply. The diagram does not establish latency or readiness evidence.

### Market Data Ownership and Publication

- Each instrument has exactly one logical writer owning its mutable L2 book,
  sequence state, synchronization cycle, and bounded recovery buffer. A writer
  may own several instruments while preserving independent state and bounded,
  fair processing work per instrument.
- Each depth reader delivers increments through its own bounded FIFO. Snapshot workers
  perform product-specific I/O outside the writer and return owned or lifetime-safe
  results tagged with connection generation and synchronization cycle. Only the
  writer validates alignment, installs snapshots, replays buffered increments,
  and publishes the resulting view. A separate snapshot-result channel or a
  per-request result is sufficient; no accumulating snapshot queue is implied.
- Connection generation identifies the source connection; synchronization cycle
  identifies an instrument rebuild. Neither replaces product-specific sequence
  validation. Connection lifecycle belongs to its supervisor.
- The Market View Registry maps full instrument identities to subscription handles.
  Strategies resolve handles during setup and observe independently; normal updates
  do not require central registry forwarding. Writers remain the sole publishers.
  Latest immutable views may skip intermediate versions for slow consumers, while
  book-building increments must never be silently dropped. Views carry instrument,
  cycle, version, validity, freshness, and timing metadata; consumers check age at use.

### Connections

The connection manager coordinates admission, shared budgets and shutdown.
One supervisor owns the lifecycle of each logical connection across socket
generations. The reader owns the installed depth socket and serializes its
control replies. Spot snapshots use a separate WebSocket API SBE session
with its own generation. USD-M uses REST with bounded request scheduling.
The [supervisor handoff](engineering/connections.md#supervisor-handoff)
runs outside steady-state depth delivery. Normal updates require no supervisor
round trip.

The diagram's query request/result arrows describe a logical API operation.
A request client may receive responses itself or share a response reader/handler;
request correlation and a single serialized outbound path must be explicit.
Detailed lifecycle, generation isolation, and aggregate capacity requirements live
in the [connection contract](engineering/connections.md).

### External OMS, Risk, and Persistence

Strategies consume immutable market views. Account state, order routing, risk
decisions and durable storage belong to the external systems in the diagram.
Recording must keep blocking storage I/O off the writer. A recording of latest
best prices alone cannot reconstruct a full book for replay.

## Source Layout

Most modules are placeholders. The Spot protocol core implements decoding and a pure
sequence gate; see [its exact scope](../tests/fixtures/binance/spot/README.md#offline-protocol). The following layout describes
the initial Binance scope. Runtime implements dedicated worker lifecycle and optional
Linux CPU placement verification. The pipeline schedules bounded receive and processing phases
over local depth FIFOs. Product connectors define their own readers, writers, and
supervisors as those capabilities land.

```text
src/
├── lib.rs
├── market_data.rs              # Shared identity, numeric types, and book actions
├── market_data/
│   ├── action.rs               # Borrowed snapshot and update batches
│   ├── buffer.rs               # Reusable bid and ask storage
│   ├── instrument.rs           # Setup catalog, compact IDs, units and precision
│   ├── numeric.rs              # Exact prices, quantities, scales, and levels
│   ├── snapshot.rs             # Snapshot validation and construction
│   └── view.rs                 # Versioned metadata and local freshness checks
├── runtime.rs                  # Dedicated worker lifecycle and placement
├── runtime/
│   ├── worker.rs
│   ├── affinity.rs
│   ├── numa.rs
│   └── memory.rs
├── connector.rs
├── connector/
│   ├── pipeline.rs             # Bounded delivery and worker coordination
│   ├── pipeline/
│   │   ├── reader.rs
│   │   ├── writer.rs
│   │   ├── slot.rs
│   │   ├── queue.rs
│   │   └── execution.rs
│   ├── binance.rs              # Binance product namespace
│   └── binance/
│       ├── spot.rs
│       ├── spot/
│       │   ├── websocket.rs
│       │   ├── sbe.rs
│       │   ├── depth.rs
│       │   ├── snapshot.rs
│       │   └── sync.rs
│       ├── usdm.rs
│       └── usdm/
│           ├── websocket.rs
│           ├── depth.rs
│           ├── snapshot.rs
│           └── sync.rs
├── book.rs
└── book/
    └── l2.rs

tests/fixtures/binance/
├── spot/
└── usdm/
benches/
docs/
```

## Responsibilities

The table describes logical roles. A role can span several modules or share a
worker with other roles.

| Component | Owns | Boundary |
| --- | --- | --- |
| `runtime` | Worker startup, placement verification, exit reporting and join | The caller assigns roles. NUMA and memory policies are optional. |
| `connector::pipeline` | Bounded delivery, buffer handoff, readiness, cancellation and failure signals | Reports overflow independently of the queue. Product code decides recovery. |
| Connection manager | Connection registry, shared admission, rate limits and retry budgets | Grants capacity across connections. |
| Connection supervisor | One connection's generation, deadlines, retry decisions and backoff | Each attempt needs admission. The supervisor never mutates books. |
| Reader | Receipt timestamps and ordered delivery of complete inputs | Hands inputs to the writer without advancing sequence state. |
| Snapshot client | Request correlation and product-specific snapshot I/O | Returns tagged results for writer validation. |
| Instrument writer | Sequence gate, sync cycle, recovery buffer, book instance and ordered publication | Sole mutation authority for its instrument. |
| `book::l2` | Level storage, snapshot replacement, absolute updates, deletion and best prices | Enforces storage invariants independently of protocol sequencing. |
| `market_data` | Shared identity, exact values, units, actions and view metadata | Spot and USDⓈ-M BTCUSDT have distinct identities. |

The Spot and USDⓈ-M connectors each define their own decoding, synchronization
and recovery rules.

Product connectors assign depth readers
to a writer using the [pipeline placement](#pipeline-placement) model.
The runtime has no dependency on connectors. For example, the queue detects
overflow, pipeline control reports it, and the product decides how to recover.

Raw payload formats, endpoints, subscriptions, sequence identifiers, synchronization
state, and recovery cycle identifiers stay inside each product connector.
Do not introduce a universal connector trait or shared Binance synchronizer before
both implementations validate a useful common boundary. Extract transport helpers
only when actual duplication appears; product protocol rules remain separate.

## Data Flow

```text
Depth reader A ── bounded FIFO A ───┐
Depth reader B ── bounded FIFO B ───┴──► Instrument writer
Snapshot worker ── correlated result ──►   decode and validate sequence
                                           apply ordered L2 actions
                                           commit progress and publish
                                                      │
                                                      ▼
                                             Latest immutable view
```

The writer requests a snapshot through the product connector and continues
processing bounded input while the request is outstanding. The snapshot worker
correlates the response with the request. The writer checks that the result
still belongs to the active instrument, depth connection generation, and sync
cycle before using it.

The pipeline runs independently per product/instrument. Instrument routing becomes
a shared responsibility in the multi-instrument phase. OKX modules and fixtures
will be introduced when multi-exchange work begins.

## Latency Constraints

The architecture must support the [latency requirements](engineering/latency.md), including
type representation, ownership, and dependency selection as well as timing.
These are implementation requirements, not claims about the partial protocol core.

- Timestamp complete application-message receipt with a monotonic clock before
  queueing or decoding. Carry its timing context through accepted book actions
  to publication; use per-message timing and identify views by version.
- Measure the reader-to-owner queue residence time, processing time, and
  publication time separately. Add consumer-observed timing when evaluating
  the complete receipt-to-view path.
- Decode, validate, normalize, and mutate the book within the owning task where
  practical. Module boundaries do not require additional tasks or queues.
- Keep snapshot requests, reconnect orchestration, blocking I/O, and synchronous log
  output off the steady-state update path. Measure tracing/metrics overhead.
- Reuse buffers where measurements justify it; avoid unnecessary payload copies,
  repeated string conversions, per-level task spawning, and full-book clones
  for best bid/ask publication. Preserve exact numeric representation.
- Size bounded queues against measured burst rates and latency budgets. Monitor
  queue age as well as depth; batching must have an explicit bounded wait policy.
- Publish validity changes promptly. A slow consumer must not stall book updates;
  consumer scheduling delay remains visible in receipt-to-view measurements.

Changing the per-reader FIFO topology or replacing an established publication
mechanism requires measured latency benefits and equivalent correctness and
recovery coverage.

## Single-Writer Contract

The [production engineering contract](engineering/guidelines.md#single-writer-is-the-default-ownership-model)
defines one mutation authority per instrument, including recovery, immutable consumer
views and gates for changing the model. The [pipeline worker](#pipeline-placement)
runs the writer alongside its readers. Only the writer mutates instrument state.

## Initial Implementation Contracts

Both product implementations follow these contracts. They are design requirements
for the upcoming implementation, not currently implemented capabilities. During
parallel connector development, synchronization is tested through deterministic
inputs and emitted actions. Phase 3 tests the book independently. Phase 5
integrates it with both connectors.

### Instrument Identity and Metadata

During setup the product connector validates the venue, product and symbol,
then resolves that identity to a compact ID. Spot and USDⓈ-M BTCUSDT must
resolve to different IDs. Keep the original symbol, quantity unit, price and
quantity scales, and applicable tick and step sizes with the instrument.
If new metadata changes the meaning of stored levels, invalidate the view
and rebuild under the new metadata. Never reinterpret existing integer values.

Use one [instrument catalog](../src/market_data/instrument.rs) across products
for a given setup. Its IDs are local to that catalog. Registration borrows the
exact symbol from configuration (1–255 UTF-8 bytes without whitespace or control
characters) and scans up to the configured entry limit. The entry vector
starts empty and requests twice its current capacity when full, starting
with one entry and capping each request at the configured limit. Registration
distinguishes a full catalog from a failed storage reservation.
The connector verifies the listing and supplies the quantity unit and
positive tick and step. Conflicting registrations leave the original entry
intact. Carry the ID through updates.

The runtime that creates the catalog owns its lifetime. IDs are indices
and can repeat after a rebuild. Before switching catalogs, stop and join
the old producers and writers, discard their queued inputs and retire their
views. Consumers holding an old view must retain its original metadata.
Never look up an old ID in the replacement catalog.

### Ordered Book Actions

The writer passes one [BookAction](../src/market_data/action.rs) per accepted
batch in sequence order. Actions borrow bounded decoder storage until synchronous
application completes. The book checks the catalog-local ID and both scales
before mutation.

Snapshot actions describe both sides and may encode empty sides. They require positive
quantities, strictly descending bids, strictly ascending asks and a best bid
below the best ask when both exist. Reject invalid or oversized batches
without exposing partial results.

Apply updates in input order on each side, including repeated prices. Positive
quantities set absolute amounts, zero deletes a price if present, and omitted
prices remain unchanged. Check the spread after the entire batch.

The [L2 book](../src/book/l2.rs) fixes its view depth and storage limit at
construction. `Book::new(instrument, scales, config)` validates
`1 <= depth <= max_levels_per_side <= 5,000` before reserving both sides.
The local ceiling bounds the requested storage to 10,000 levels per book.
`BookConfig::default()` exposes 50 levels and reserves 2,048 per side.

Request 1,000 best levels per side by default. Select a venue-supported
snapshot size within the configured range. A contiguous best-first
replacement must contain at least `depth` and at most `max_levels_per_side`
levels on each side. Its last levels set an inclusive bid floor and ask
ceiling. Keep bids at or above the floor and asks at or below the ceiling.
Deleting a boundary level leaves its limit unchanged. Sequence and validate
the entire input before applying this scope.

If either side falls below `depth` after a complete batch, invalidate and
resynchronize. The writer can borrow exactly `depth` best levels per side
via `top_levels()` for publication. Storage coverage alone implies neither
sequence validity nor freshness.

Each side has a fixed limit at every step. A later deletion cannot rescue
an earlier overflow. Any application error or explicit writer invalidation
discards both sides and their coverage. Recovery requires another snapshot.
There is no proactive refresh or eviction of retained prices.

Bind validated snapshots and updates in constant time without rescanning or
copying levels. Target zero heap operations during action construction and drop.

### Book Ownership

The instrument writer is the market data task. It owns the product sequence
gate, recovery buffer, and L2 book. For each accepted batch it validates the
input, applies the book actions, advances the sequence after successful
application, and publishes in that order. Failed application invalidates the book.
The writer cannot advance the applied sequence or publish a live view for a
failed batch.

| State | Owner | When it changes |
| --- | --- | --- |
| Connection generation | Connection supervisor | Allocate a distinct identity for each new connection attempt. |
| Instrument sync cycle | Instrument writer | Begin a new cycle on rebuild, even if the socket stays open. |
| Snapshot request ID | Snapshot client | Associate each request with its originating generation and cycle until completion or cancellation. |
| Applied sequence and levels | Instrument writer | Commit only after successful alignment or a validated update. |
| View version, validity, and freshness | Instrument writer | Publish ordered changes, including changes without a price update. |

The supervisor supplies the connection identity on each connection attempt.
The writer starts a rebuild as one operation that retires the previous cycle,
clears its buffered inputs, and establishes the new cycle before requesting a
snapshot. Callers never update individual fields of a running writer.

### Resource Ownership and Lifetimes

A connection attempt owns its socket and outstanding I/O. The pipeline owns
delivery queues and buffers until their users release them. On a depth feed
reconnect, retire the affected reader and its inputs. Join any separate producers
for that generation before activating replacements. Keep the pipeline worker,
instrument writer and subscription handles alive.
The writer clears recovery state and rebuilds its book in a new cycle.

### Startup and Configuration

Before admitting traffic, validate endpoints, instrument metadata, deadlines,
retry limits and queue and book capacities against the configured resource
budgets. Reject invalid settings before starting dependent work. If resource
allocation or required placement fails during startup, stop and join any
workers already started.

### Pipeline Placement

One Worker runs one Pipeline on a single OS thread. The pipeline schedules
one or more nonblocking depth readers and one writer together (1:1 or N:1).
Each reader delivers to exactly one writer. Group subscriptions accordingly.
The writer keeps independent state for each assigned instrument. Scale across
cores by placing independent pipelines on separate workers.

Each reader enqueues complete application messages in receipt order, including
when its FIFO is empty. For Spot depth, move the raw SBE payload or its storage
handle with the receipt timestamp and connection generation. Keep the backing
storage valid until the final consumer releases it, including during recovery.
The writer decodes into reusable local storage and applies each accepted live
update through publication before switching sources. FIFO order is per reader.
Assign one active depth source per instrument and reject retired generations.

Give each reader a bounded local FIFO. Use [fair scheduling](#fair-scheduling)
for both socket polling and draining the FIFOs. Snapshot I/O, admission waits,
retry delays and independent supervision stay off the pipeline thread.

`Worker::spawn` inherits OS scheduling. For placement experiments,
`Worker::spawn_on_cpu` requires a Linux logical CPU in the worker's inherited
mask. Before initializing local buffers, the worker sets affinity and verifies
both the singleton mask and current CPU. Unsupported platforms, masks larger
than the fixed libc CPU set, and failed checks skip initialization. Join the
worker to collect `WorkerExit::PlacementFailed`.

After readiness, `Worker::placement` reports the startup snapshot. A pinned
worker includes the logical CPU and, when available, the Linux SMT sibling
list (up to 4 KiB from sysfs). Compare lists across pipelines to identify
shared cores. Missing topology leaves sharing unknown. No per-update checks
track later OS changes or competing workloads.

Compare unpinned and pinned runs under the [engineering contract](engineering/guidelines.md).
Measure receipt-to-publication tails, queue age per source, CPU headroom and
control delays during bursts and recovery before adopting a placement policy.

Loss of the worker makes every instrument in its pipeline unusable.
Independent supervision must detect a stalled or exited worker even when
its event loop cannot report progress.

### Fair Scheduling

Use round robin across readers. Rotate the starting reader each round and
visit each source once before beginning another round. Skip a source only
when it has neither ready input nor queued work. An empty socket must never
prevent the writer from draining that reader's existing backlog.

- Give each source separate receive and processing budgets per turn. End each
  phase when its message count or elapsed time reaches its limit, or when no
  work is ready. Use monotonic time and never wait for a batch to fill.
- If a FIFO is full, stop receiving depth for that source and service its
  backlog within the processing budget. Never spin waiting for a free slot.
  Keep peer and control work runnable. A full FIFO alone does not prove loss.
  If delivery fails, follow the [overflow rules](#incremental-delivery-and-recovery).
  Finish each accepted live update through publication before yielding. Record
  any overrun caused by a single update and yield before starting another.
- Check due control work and snapshot results between bounded phases. When
  idle, wake on input, control signals or the next deadline, whichever comes
  first. Keep heartbeat, cancellation and freshness checks independent of
  depth arrivals.
- Give recovery replay its own count and time limits. Yield between complete
  updates, preserve replay order and keep the book in `Syncing` until aligned.
  Enforce the [recovery bounds](#incremental-delivery-and-recovery) while new
  inputs arrive.

Select budgets from [scheduling measurements](engineering/latency.md#pipeline-scheduling-metrics)
and verify [fairness under load](engineering/testing.md#pipeline-fairness).

### Worker Lifecycle

The pipeline owner retains the [Worker](../src/runtime/worker.rs) or its
pending join until cleanup completes.
A stop request applies to the entire pipeline. Reader reconnects follow
[resource ownership](#resource-ownership-and-lifetimes) within the running worker.

1. **Start.** Create bounded endpoints and a failure path independent of the
   data queue. Wait for required worker initialization under a startup deadline
   before admitting traffic. A ready worker can still have a syncing book.
2. **Run.** Observe worker exits, cancellation, and deadlines even when the
   depth queue is full or idle. A panic, unexpected exit, or partial startup
   failure enters the same supervised shutdown path.
3. **Stop.** Retire affected inputs and have the writer publish `Invalid`.
   If the writer has exited, consumers must treat loss of the publisher as
   unusable immediately, even if the cached view still says `Live`. Stop
   producers and cancel remaining pipeline work, including pending requests.
4. **Join.** Collect worker outcomes and release resources. On a shutdown
   timeout, report failure, retain ownership of outstanding handles, and block
   replacement until cleanup completes. Dropping an owner or requesting
   cancellation alone does not establish that a worker has exited.

Initialize and run pipeline state on the same thread. Check the stop flag
between bounded phases and before parking. A stop request wakes a parked
thread. Other waits require their own cancellation or deadline.

In the worker initializer, pair each [Reader](../src/connector/pipeline/reader.rs)
with its configuration and pass the pairs and one [Writer](../src/connector/pipeline/writer.rs)
to `Pipeline::new`. Return [Pipeline::into_run](../src/connector/pipeline/execution.rs)
after setup. Each [slot](../src/connector/pipeline/slot.rs) owns one reader
and its FIFO. Only that FIFO's installed source can deliver depth.

The [scheduler](../src/connector/pipeline/execution.rs) starts in configuration
order and moves the previous last slot to the front of the next visit order.
Slot identities stay fixed. Each visit polls control even for full or retired
readers. Receive and processing phases have independent budgets. Start
receive timing only when the FIFO has capacity and its source is active.
Full live FIFOs can drain. Retired FIFOs keep old inputs until replacement
discards them and skip both phase timers.
Check control again before draining. When a previous turn left a backlog,
limit reception to one message to leave processing capacity for catch-up.
Use `Pipeline::into_run_with_budget` to configure both phases. To also record
overruns, pass a bounded, nonblocking recorder to `Pipeline::into_run_with_overruns`.
The scheduler reports the source, phase and excess time on the worker thread.
The other entry points discard these observations. See [fair scheduling](#fair-scheduling)
and the [offline measurements](engineering/testing.md#pipeline-scheduling-probe).

Readers and the writer report [Control](../src/connector/pipeline.rs) results
outside the FIFO. Arm wakeups and recheck readiness before reporting idle.
The loop combines progress and deadlines across all slots and the writer.
By default an idle round parks until a wakeup or the earliest deadline.
Set `Pipeline::with_idle_strategy` before any run entry point to opt into
experimental polling. `BusyPoll` keeps running full rounds. `PollThenPark`
does so for one budget per consecutive idle period, checked between rounds.
Only progress resets the budget. Zero duration selects parking. Both modes
retain stop checks, control deadlines and wakeup registration. Budget up to
one logical CPU per busy-polling worker and verify power, headroom, overload and
tail latency under the [CPU contract](engineering/guidelines.md#cpu-work-and-scheduling)
before deployment.

On first loss the FIFO blocks delivery, the writer invalidates dependent books
and the reader stops that generation. The slot keeps polling control for
supervisor-approved replacements. Its next poll sees the installed source.
A recoverable disconnect uses `ReaderEvent::Disconnected`. Returning `Err`
from a reader or writer stops the entire pipeline and runs local shutdown.
Reserve that path for failures that prevent safe operation. A requested
pipeline stop also runs local shutdown.
If source invalidation fails, writer shutdown invalidates all remaining output
before the slot stops that generation.
Panic and pre-run cancellation rely on resource drop and supervision, so
initialization must leave traffic and publication disabled.

Request stop for all affected pipelines before waiting. Each `shutdown()`
starts a temporary helper to join one worker through thread-local destruction.
The helper exits after reporting the result. Both channels hold one item.
Bound retained errors and concurrent joins at the supervisor. Keep workers
awaiting capacity and use a shared monotonic deadline. If helper startup or
handoff fails, retain the returned worker for bounded retry. After a timeout,
keep the returned `PendingJoin` and wait again without starting another helper.

Apply the [shutdown contract](engineering/security.md#supervision-cancellation-and-recovery)
to every worker started, including when a later worker fails to start.

### Incremental Delivery and Recovery

Bound each reader FIFO and each instrument's recovery buffer by item count
and retained bytes. Enforce an aggregate pipeline budget and protect capacity
for other readers and snapshot delivery. Track the oldest pending receipt per
reader for freshness checks. If a required input cannot be retained, signal
loss independently of that FIFO and identify the affected source and generation.
Configure limits on message and snapshot sizes, level counts, book storage
and concurrent recovery work as described in
[memory and input limits](engineering/latency.md#memory-and-input-limits).
Incremental updates must never be silently dropped.

[Pipeline setup](../src/connector/pipeline.rs) checks all nonempty reader shares
against the aggregate item and byte budgets before reserving any slots.
Configuration order assigns stable reader slots. Each slot pairs its supervisor's
generation with one [ReaderQueue](../src/connector/pipeline/queue.rs). Each queue
reserves its own slots and charges queued vectors by capacity. Dequeue transfers storage
to the writer, which must budget any retained recovery inputs separately. A failed
delivery blocks draining until reconnect. Writer control polls borrow the visited
reader's FIFO even when idle. Depth processing borrows the same FIFO after dequeue,
so its oldest pending receipt excludes the input being processed.
At each same-connection rebuild the writer captures a cutoff with
`ReaderQueue::rebuild_cutoff` and checks it after routing. A retired source
returns its recorded loss instead of a cutoff. Reader slots are pipeline-local and connection
generations must increase on replacement.

A sequence gap or overflow invalidates every book whose continuity is uncertain.
When the feed permits isolated recovery, the affected writer publishes `Invalid`,
starts a new cycle on the same connection, and resynchronizes while unaffected
instruments continue. If loss cannot be isolated or the socket fails, invalidate
all dependent books. Follow the [connection contract](engineering/connections.md#multiple-connections-and-traffic)
for admission and retry limits when restarting the socket.

On a same-connection rebuild, the generation stays unchanged. The writer
must distinguish queued inputs from the retired cycle before applying any
increment to the rebuilt book. For example, record a per-instrument cutoff
in the reader's receipt order and check it after routing each raw message.
Preserve queued inputs for unaffected instruments. If the boundary cannot
be established, recover the entire affected source.

For a socket restart, follow this sequence.

```text
Publish Invalid
    ↓
Retire old inputs, stop and join old producers, clear recovery state
    ↓
Establish a new connection generation and begin a new sync cycle
    ↓
Obtain a fresh snapshot using the product protocol and synchronize updates
    ↓
Publish Live only after synchronization succeeds
```

The reader must report queue overflow through a path independent of the full
depth queue, such as its supervised task result. Once integrity is lost, further
increments from that cycle must not be applied to the book.

Each connection and synchronization cycle has an identifier. Snapshot results and
other asynchronous inputs are associated with that identifier, so late results
from an earlier cycle cannot be applied to the current book. Capacity limits are
configuration values to be tuned through measurement.

### Synchronization Without Network I/O

The synchronization state machines in `src/connector/binance/{spot,usdm}/sync.rs`
perform no network I/O. Each maintains product-specific synchronization and sequence
state and determines which snapshots and depth updates the writer can apply.
The Spot gate runs the writer’s synchronous operation while holding an exclusive
borrow and returns the outcome. Application failure invalidates the cycle.
The shared book is integrated in Phase 5 and owned by the same market data task.
A transition to live requires both successful synchronization and successful
application of the corresponding book actions.

The supervisor manages connection deadlines and retries. Snapshot workers perform
I/O and return results to the writer, which alone publishes views. Tests can drive state
transitions with recorded or synthetic inputs without a live exchange connection
or an asynchronous runtime. They must cover snapshot alignment, sequence
continuity, overflow, invalidation, and recovery into a new synchronization cycle.

### Subscription Lifecycle

The market view registry binds each instrument to one publisher. A consumer
keeps the same handle across depth feed reconnects. During recovery the
writer publishes `Invalid`, then `Syncing`, then `Live` after synchronization.
View versions increase across these transitions even if prices stay unchanged.

Removing an instrument or losing its writer closes existing subscriptions.
A replacement writer may publish only after the old writer has stopped.
Consumers subscribe again and compare versions only within the same publisher
lifetime.

### Consumer Views and Validity

The shared [metadata](../src/market_data/view.rs) is implemented independently
of delivery. Each writer keeps one `ViewVersions` across rebuilds. It supplies
the current cycle, sequence validity, last accepted depth receipt, oldest queued
receipt or queue status, and publication time. Exhausting the version counter
requires closing the publisher. The writer advances the
cycle and clears depth evidence in one operation before issuing the next view.
It rejects late inputs by cycle and updates depth time only on acceptance,
using the original receipt even during replay. Heartbeats and duplicates do
not refresh it. The version counter never gates cycles.

Freshness limits are immutable for the publisher lifetime. Subscription setup
must capture `ViewVersions::limits()` once and expose that copy to consumers.
Changing limits requires a new publisher and subscription. Retained views
carry their computed window and can expire independently of the publisher.

The writer computes the remaining time until the first queue, depth or view
limit is exceeded. `freshness()` reports the original decision.
`is_live_and_fresh_at(now)` compares elapsed time with that remaining duration
and requires `Live`. The exact limit is inclusive. Missing or
inconsistent timing yields `Unknown(UnknownReason)`. Depth evidence is checked
before queue evidence. An observation before publication overrides both.
Equal deadlines and limits already exceeded at publication prefer `Backlog`,
then `DepthInactive`, then `ViewExpired`. Recovery timers remain independent
of this single diagnostic. An empty queue is distinct from an
unobserved queue. Only a new version can show that a backlog cleared.

Each instrument has one logical latest view. Its writer publishes once per
version, replacing the previous best bid, best ask and metadata together.
Consumers pull from that shared state through independent subscription handles.
There is no per-consumer FIFO or acknowledgement on the publication path.

A new subscriber can read immediately. Each read returns an owned snapshot of
the latest complete version at one instant during the read. Concurrent publication
may yield either side of the update, never fields from different versions.
Reading leaves the shared value available to all subscribers. A consumer may
read the same version repeatedly or skip intermediate versions. The writer
still applies every required book increment in order.

For example, if a strategy reads V1 and the writer publishes V2 and V3 before
its next read, that read returns V3 in the absence of further updates. The
strategy's copy of V1 remains unchanged.

Only the writer holds the publishing endpoint. A subscription must report
publisher loss and return no usable prices before initialization or after
closure. Validate publisher health, validity, freshness and age at use time.
A retained copy cannot establish that its publisher is still healthy.

`tokio::sync::watch` is a candidate. A receiver borrow can block a sender.
Never expose the borrow to consumers. Before adoption, verify writer progress
even when a reader stalls during a read and measure publication latency under
contention. See the [publication tests](engineering/testing.md#publication-under-load).

Each view reports validity as `Syncing`, `Live`, or `Invalid` and freshness as
`Fresh`, `Stale`, or `Unknown`. Prices are usable as real-time data only when
`Live` and `Fresh`, with timing metadata checked at consumer use time. Validity
and freshness changes must be published even when no price level changes.
See [freshness and overload](engineering/latency.md#freshness-and-overload) for watchdogs,
catch-up/reconnect policies, and consumer age checks.
