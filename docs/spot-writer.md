# Single-instrument Spot writer and bounded L2 baseline

## Implemented slice

[`spot::writer::Writer`](../src/connector/binance/spot/writer.rs) owns the configured
Spot wire symbol, generation/sync token, fixed normalization scales, reusable SBE
decoder, sequence gate and bounded book. It can be exercised directly with `seed()`
and `depth()` for deterministic core tests and component measurements.

[`WriterThread`](../src/connector/binance/spot/writer/thread/driver.rs) is the
single Spot writer thread API. It owns `Recovery`, which owns the `Writer` and its
bounded initial incremental buffer. The WebSocket reader and snapshot worker never
mutate book or sequence state. The implemented path is local/real WebSocket → bounded
Payload → SPSC → recovery/Spot sequence decision → book mutation → gate commit.
This slice has one instrument per input queue; unexpected symbols fail rather than
being multiplexed or routed elsewhere.

The earlier seeded-only thread wrapper and its outcome report were removed. Existing
thread tests and the writer resource probe now inject owned fixture snapshots through
`SnapshotPort`; no snapshot network session is needed for offline measurement.
Direct `Writer` tests retain explicit supplied-seed and fail-on-gap coverage.

The [initial synchronization path](spot-recovery.md) buffers increments across
obsolete-snapshot retries. The [persistent snapshot session](spot-snapshot-session.md)
fetches responses through the same port used by fixture injection;
[bootstrap](spot-bootstrap.md) coordinates reader and writer startup, and the
[supervisor](spot-supervisor.md) adds bounded replacement after joined teardown.
[Local freshness](spot-freshness.md) is integrated. USD-M integration, immutable
consumer publication and production acceptance remain incomplete. Neither Following
nor the returned diagnostic book is a usable consumer market view.

## Thread lifetime

The private `ThreadOwner<R>` in [thread.rs](../src/connector/binance/spot/writer/thread.rs)
manages thread creation, observer initialization, diagnostic progress storage,
cancellation and timed join. It constructs the exit guard before spawning;
unexpected exit fences the source. A timed-out join retains the handle, a completed
join consumes it, and Drop requests cancellation without waiting for exit.
Recovery coordination, bounded replay and book mutation remain in the owning driver.

## Seed and cycle ownership

A snapshot `Seed` carries an owned Payload, expected wire request ID, and exact
connection-generation/sync-cycle token. It must belong to this instrument's request:
Spot snapshot payloads contain no symbol. `SnapshotPort::request()` exposes the
current local ticket; its producer binds that ticket to the expected wire ID and
returns the seed through `reply()`. Production uses the snapshot session; offline
tests can supply fixtures with the same correlation and size checks.

`WriterThread::start` validates queue/config generation and recovery limits.
Snapshot tickets and seed tokens reject late results; the decoder checks the wire
request ID. The manager remains responsible for monotonic generations/cycles and
cancellation/join before replacement. Recovery does not connect to an exchange by
itself. Keep `SnapshotPort` alive until the writer exits, including after synchronization.

Initial alignment follows the [recovery contract](spot-recovery.md): a snapshot ID
below the first buffered U is retried without dropping buffered inputs. An early
candidate waits for depth. An accepted snapshot replaces the book and commits
Bridging; bounded FIFO replay establishes Following only after the buffer drains.
A subsequent genuine gap invalidates the cycle. Direct `Writer::seed()` remains
available for core tests; it does not perform this orchestration.

Each accepted depth batch validates age, wire identity, exact scales and sequence,
then mutates the book and commits the gate. Duplicates do not mutate. A gap,
malformed required input, stale age or capacity failure invalidates the cycle rather
than leaving a usable partial commit. API/snapshot errors fail the attempt;
rate-limit handling belongs to the snapshot session and supervisor.

The configured symbol and snapshot-port copy use bounded `Box<str>` setup storage.
Decoding borrows wire identity and introduces no normal-path formatted routing work.
See [engineering](engineering.md) and [recovery limits](spot-recovery.md#limits-and-failure-delivery)
for count/retained-byte, request-ID, ownership and reclamation contracts.

## Bounded book baseline

[`Book`](../src/book/l2.rs) uses preallocated ascending Vecs for both sides, with
best bid at the end and best ask at the start. Shared exact Price/Quantity/Scales
types are preserved. Snapshot replacement and absolute updates retain every admitted
level; zero update quantity deletes. The limit is a failure boundary, not top-K
eviction or a claim that a finite exchange snapshot covers unknown deeper levels.
The maintained scope is the supplied snapshot plus accepted subsequent updates.

Under the [L2 market data contract](market-data-contract.md), snapshots and
advancing increments must have strictly descending bids and
strictly ascending asks, including deletions. Empty and single-entry sides pass.
This local policy assumes best-to-worst ordering without relying on a documented
SBE guarantee. A repeated or reversed price rejects the entire batch before
mutation or sequence commit. For an increment order failure, the writer
invalidates the cycle and the supervisor uses bounded retry to resynchronize.
The Spot snapshot decoder also validates ordering and rejects zero quantities.
Both side capacities/scales validate before either side mutates. Updates delete
first, then upsert, so final-size admission also bounds temporary live storage.
After validation mutation is infallible under the private capacity invariant; no
whole-book clone, shared mutable lock or allocation-per-level tree node is used.

The decoder enforces `max_levels_per_message` across both sides before decoding
entries, including during replay. Each book reserves two Level arrays of
`max_book_levels_per_side`, one per side.
Snapshots and increments borrow the decoder's slices and check order in O(k).
After both sides pass, replacement copies bids in reverse and asks in forward
order directly into the reserved arrays. An increment of
k levels over depth D costs O(k + k log D + kD) in the worst case because Vec
insert/remove shifts elements. Existing-price replacement is cheaper. This is a
bounded baseline, not a demonstrated optimal representation for every depth/load;
in particular, large batches or middle/worst-edge churn need measured alternatives.
No numerical production budget or shared storage contract was weakened to select it.

## Thread, control and visibility

The writer thread binds through the existing placement validation (strict Linux
physical-core/readback, explicit unpinned development mode). Start means spawned;
observe Initializing/Bridging rather than assuming seed installation succeeded.
Placement failures surface through terminal status/report; Linux execution is still
unverified on this Mac. There is no Tokio runtime or async wait on the writer.

One loop checks source retirement/stop, dequeues, validates/applies and reclaims the
Payload on this same OS thread. Empty queues spin; no data notification is added.
Controls are checked per bounded input; work per input is bounded by configured
message/level/book limits. There is no multi-instrument fairness claim for this
single-owner slice. Large single batches can still delay this writer's control
observation; benchmark and set production limits on the reference environment.

Connection failure is observed even without a new depth message. Writer failures
retire the queue independently of its capacity, waking the reader's failure path.
This slice's connection contains one instrument, so retirement affects that socket.
A multiplexed product needs instrument-scoped failure routing before extending it.

Sequence phase changes at initialization, first sequence-following and terminal
transitions; timing evidence updates at watchdog sampling intervals. The observer independently overlays
queue failure, so a stalled/in-flight writer cannot leave Following appearing healthy
after source fencing. A concurrent failure can overlap an in-flight mutation;
the writer checks again at its next control boundary, invalidates, and exports no
usable view. It does not promise that cross-core fencing physically preempts an already executing batch.

Drop/panic guards fence unexpected writer exit. Requested stop also invalidates and
retires before returning. Drop requests cancellation; explicit join proves exit.
Join timeout retains the handle. `WriterReport` retains bounded diagnostic book
storage, dequeued-input and replay counts. Dequeued inputs can include buffered, duplicate, stale and rejected inputs;
they are not successful-application counts. Reclamation of reports/books after
join is the caller's bounded-resource responsibility.

`received()` is a diagnostic dequeued-input counter, batched every 32 inputs or
on idle/exit. It is not an apply acknowledgement, consumer version or freshness
signal. Recovery may still have buffered work after dequeue progress advances.

## Correctness evidence

```sh
cargo test --locked --test spot_writer
cargo bench --locked --bench spot_writer -- --warm-up-time 1 --measurement-time 2 --sample-size 20
cargo run --locked --release --example spot_writer_profile -- 10000
/usr/bin/time -l target/release/examples/spot_writer_profile 10000
```

Tests cover explicit fixture quantities/order/deletion, snapshot bridge/commit,
duplicate/stale isolation, gap/parse/age/capacity invalidation, all-or-nothing side
capacity, replacement rejection, fixed-capacity delete/insert, idle source failure,
join-timeout ownership, and local WebSocket gap/disconnect invalidation. An independent
BTreeMap oracle checks all levels, exact quantities, ordering and best prices after
2000 deterministic batches generated from 12 draws each, grouped by side and
price with zero deletion (seed `0x535452414954`). Separate rejection tests cover
repeated and reversed prices. The reference uses normal ordered-map mutation,
not the optimized book's sorting/search/capacity algorithm. Existing protocol/fuzz
fixtures remain in use; no wire parser or sequence formula changed.

## Current recovery-thread resource probe

`cargo run --locked --release --example spot_writer_profile -- 10000` still measures
the direct `Writer` core separately. Its threaded portion now uses `WriterThread`
and injects the fixture snapshot through the outstanding `SnapshotPort` ticket.
No exchange connection or snapshot session is created. It retains the port until
join, so snapshot-owner loss cannot accidentally terminate a sampled run.

Setup builds N+1 messages and uses one warmup range U=100/u=101 with snapshot S=100.
This satisfies the strict initial recovery rule and establishes Following with an
empty buffer before sampling. The N measured updates advance IDs 102..101+N.
Snapshots, initial buffering and replay are outside the sample. The producer uses
`received()` only for bounded closed-loop pacing, allowing at most 64 outstanding
inputs. After dequeue progress reaches N+1, it waits for a later watchdog sample
while Following; join then verifies the final committed receive timestamp, an empty
buffer, exactly one warmup replay and the expected cancellation cause. Dequeue counts
alone never establish successful application.

New labels are `small_recovery_thread_handoff_apply_release_confirm` and
`large_recovery_thread_handoff_apply_release_confirm`. They include final watchdog
confirmation (configured interval 1 ms), control checks, handoff, decode/apply and
writer-side payload release. They are not interchangeable with the removed seeded
thread's timing window. Direct `Writer` loops isolate core cost; the snapshot profile
separately measures complete startup/retry/replay/teardown. All are resource probes,
not independent-arrival receipt-to-view latency tests.

Local candidate baseline, three 10,000-update runs: small totals 4.992–5.992 ms,
large totals 88.105–96.066 ms. Both sampled windows recorded zero allocations and
reallocations in these runs, with 10,001 frees: 1,620,064 bytes small and 21,620,064
bytes large. The extra 64 bytes versus the historical vector release comes from
retaining capacity for the extra warmup input; warmup payload release is outside
sampling. These process-wide observations do not establish a universal zero-allocation
budget. The one-update boundary case also completed for both fixture sizes.

Comparison environment: Darwin 24.6.0 x86_64, rustc 1.97.1, default release profile,
Unpinned placement, existing fixture scales/book/decode/queue settings. The baseline
was built from the current dirty working tree before this removal, based on
`a9923d1a3bb9a1acc3dff3ca59cb6c1f68fb81ff`; existing user changes were retained.
Pre-removal executables and all raw outputs are local in
`/tmp/strait-remove-writer-thread/`. The old and new writer-thread windows differ,
so their elapsed totals are not a speed comparison. The unchanged
`spot_snapshot_profile` supplies the comparable recovery-thread workload.

For `spot_snapshot_profile 1000`, three baseline/candidate pairs alternated order
after builds and other probes completed. Totals include 1,000 cycles and teardown
per fixture size, with the existing runtime and allocation instrumentation:

| Whole-cycle total, ms | Baseline range | Candidate range |
| --- | --- | --- |
| Small, 1,000 cycles | 590.659–707.703 | 539.866–690.025 |
| Large, 1,000 cycles | 1,824.159–2,084.113 | 1,627.572–1,856.551 |

Allocation/reallocation/free counts and allocated/freed bytes matched exactly for
each size. Every run delivered 2,000 requests/responses and 32,000 inputs/replays
per size. Earlier 100-cycle comparisons showed somewhat slower candidate large
cycles; the difference did not persist in the longer alternately ordered runs.
Initial ten-cycle probes overlapped builds/tests and are retained as noisy raw data.
Timing ranges overlap on this uncontrolled host; evidence is inconclusive for a
speed change, not a performance-equivalence or production-acceptance claim.
No profiler was attached. Per-thread CPU/headroom, reference hardware, peak live
memory, syscall/kernel counters, independent-arrival p99/p99.9 and long soak
acceptance remain unmeasured. No numerical acceptance budget was changed.

## Historical initial baseline and resource evidence

The historical thread numbers below were recorded with the removed seeded-only
wrapper. They remain diagnostic history and are not the current recovery-thread
baseline. The core measurements remain scoped to direct `Writer` calls.

Environment: unpinned Darwin 24.6 x86_64, Rust 1.97.1, default release/bench, shared
uncontrolled host, no Linux affinity verification. There was no previous book/writer
implementation to compare without discarding unrelated dirty-tree work. These are
first-component baselines, not a speedup or production latency acceptance.

Criterion times cover 32 advancing updates through the core, including clock checks.
All benchmark fixtures use capacity 5000 levels/side, decode limit 10000 levels,
200000 message/seed bytes, scales price=2/quantity=3, and a 60-second synthetic-input
age allowance. Even the small seed reserves these same capacities. These are probe
settings, not production defaults. Local socket correctness tests instead use 16
levels/side and a one-second input-age allowance.
PerIteration setup creates/seeds the writer and builds owned messages outside the
timer; returned inputs/writer drop after timing. Snapshot setup/cleanup is therefore
excluded, and each batch starts from its seed. These are batch estimates/95% intervals,
not per-message p99/p99.9, socket receipt-to-commit or publication latency.

| Fixture | Run 1 batch32 estimate [CI], us | Run 2, us |
| --- | ---: | ---: |
| 3 update levels, small seed | 6.818 [6.692, 6.972] | 6.776 [6.721, 6.861] |
| 128 update levels, 5000 levels/side seed | 264.83 [262.67, 267.52] | 292.66 [261.47, 354.98] |

The standalone allocator probe prebuilds 10000 owned messages with independently
advancing fixture ranges (101..10100), outside the core loop. Its core loop excludes
handoff and retains inputs until separate cleanup. Small updates include zero
deletion; the large fixture updates 128 existing levels. A third large case replaces
the lowest bid each time, exercising costly Vec shifts near index zero, not only
cheap best-price replacement. All three core loops recorded zero allocations,
reallocations and frees, for precisely these limits/workloads.

Successful resource repetitions, whole 10000-update elapsed milliseconds:

| Component loop | Run 2 | Run 3 |
| --- | ---: | ---: |
| Small decode/sync/book | 2.072 | 2.107 |
| Large decode/sync/book | 90.137 | 93.387 |
| Large worst-edge churn | 156.992 | 155.457 |
| Actual writer/SPSC/small release | 4.216 | 3.527 |
| Actual writer/SPSC/large release | 93.552 | 90.739 |

The historical actual-thread probe started the seeded-only wrapper and moved prebuilt inputs
through SPSC and reclaims them on that writer. Its producer waits on diagnostic
progress with at most 64 outstanding inputs; this is intentionally closed-loop
resource measurement, not open-loop throughput or a tail-latency test. Both complete
10000 applied inputs. Counting includes both threads and the producer's input-vector
release. Small records zero allocations/reallocations and 10001 frees/1620000 bytes.
Large records eight allocations/512 bytes, zero reallocations and 10001 frees/
21620000 bytes in both final repetitions. Their stack attribution is unresolved;
do not describe the complete threaded path as zero-allocation. An earlier sample
recorded seven allocations/448 bytes instead. Source buffers and book teardown
remain separate from that warmed counting window.

Core setup allocates 10009 times (small 3220019 bytes; large/churn 23220019), frees
two request-metadata allocations/12 bytes and does not realloc. Separate cleanup
frees 10007 allocations totaling 3220007/23220007 bytes without allocating/reallocating.
This records ownership metadata, prebuilt wire backing, decoder and book storage;
it does not imply that actual transport setup has these same budgets.

Complete probe process resources, including all setup/core/threaded loops/cleanup:
run 2: 0.41 s wall, 0.45 s user, 0.03 s system, max RSS 46882816 bytes;
run 3: 0.39 s wall, 0.44 s user, 0.02 s system, max RSS 47906816 bytes.
These are process totals, not per-writer CPU/headroom or peak backing-allocation
measurements. Both profiled repetitions completed with no compilation overlapping.
The initial sandboxed `time -l` wrapper failed its sysctl lookup after the probe
completed; its incomplete resource output is not counted as a successful resource
run. A local resource-permission rerun produced the complete samples above.

Raw logs: `/tmp/strait-writer-bench-r{1,2}.log` and
`/tmp/strait-writer-profile-r{1,2,3}.log`. No results were uploaded or tools installed.

## Review and remaining gates

Contract/security review found no demonstrated shared-book writer, capacity bypass,
partial committed mutation or generation-fencing violation in this slice. No new
unsafe production code or dependency version was added. The benchmark targets are built and smoke-checked
by the all-target check. Schema/parser and Spot sequence semantics remain unchanged.

Multi-cycle recovery orchestration,
multiple instruments/products, immutable consumer views, integrated freshness acceptance,
Linux placement, allocation stacks (including the threaded 512-byte residual),
per-thread CPU/headroom, syscall/kernel profiles, integrated receipt-to-commit tails
and sustained burst/fault/soak remain evidence gaps. Sorting and O(kD) shifts are
explicit tradeoffs pending representative comparisons. No production readiness,
optimal storage, capacity threshold or latency budget is established here.

Formatting, all-target/all-feature Clippy with warnings denied, correctness tests,
doc tests, rustdoc with warnings denied and all-target benchmark smoke checks passed.
Local Markdown link/anchor and whitespace checks passed. Advisory/Miri/fuzz/stack
tools were not newly installed or run for this storage integration; the independent
reference tests and existing parser fixtures do not substitute for the remaining
integrated acceptance work above.

The [Spot freshness prototype](spot-freshness.md) adds independent idle watchdog checks,
local timing evidence and use-time freshness evaluation; immutable consumer book
publication and production latency acceptance remain pending.

## Runtime identity ownership

Startup `Config` carries generation and synchronization cycle. `Writer::new` moves
non-identity fields into `Settings` and initializes the gate from the startup token.
Only the gate retains runtime identity. `Writer::token()` reads that identity;
input generation checks, snapshot fencing, and recovery tickets use it.
`Writer::config()` borrows runtime settings without allocation; callers needing a
new startup configuration use `current_config()`, which explicitly clones symbol
storage and reconstructs identity from the gate. This is setup work, not an update
operation. It does not change connection/cycle ownership or sequencing rules.
