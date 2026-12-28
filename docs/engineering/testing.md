# Testing and Performance

Market data systems need deterministic tests for behavior that is difficult to reproduce reliably against live exchanges.

Strait will use recorded exchange messages to replay scenarios such as:

```text
snapshot
    ↓
incremental updates
    ↓
sequence gap
    ↓
connection loss
    ↓
reconnect
    ↓
resynchronization
    ↓
valid local book
```

Tests should cover both normal operation and failure paths.

Where possible, local book state will be verified against known exchange snapshots or expected replay results.

## Test organization

Keep unit tests beside the implementation in `src/` and group integration tests
in `tests/` by public behavior. Cover both layers only when they catch distinct
regressions.

## Continuous Benchmarking and Profiling

Benchmarking and profiling are part of development from the first implemented
component through every roadmap phase. Benchmarking establishes whether a change
meets performance requirements; profiling investigates where time and resources
are spent. A profile alone does not establish a latency improvement.

Use the [measurement boundaries](latency.md#measurement-boundaries),
[workload and reporting requirements](latency.md#benchmark-workloads) and
[regression policy](latency.md#regression-policy) for every comparison.

### When to Measure

| Development event | Required evidence |
| --- | --- |
| First implementation of a hot-path component | Correctness tests, representative benchmark, initial CPU/allocation profile |
| Change to types, parsing, dependencies, storage, routing, queues, or publication | Relevant before/after benchmarks; profile when explaining an optimization or regression |
| Stage integration or milestone | Integrated sustained/burst workloads, tail-latency report, refreshed profiles |
| Unexpected slowdown or budget violation | Repeated benchmark reproduction, targeted profile, verified fix |
| Documentation-only or code outside the measured path | Ordinary applicable checks; no unrelated benchmark run required |

Profiles should also be refreshed at milestones even if no regression is apparent,
since the dominant cost can move as components are integrated. Share the workload
and report format between the Spot and USDⓈ-M developers.

### Development Loop

1. State the question and hypothesis: for example, numeric parsing allocations
   may increase tail latency during bursts. Select a representative workload and
   the latency/resource metric that will test it.
2. Validate correctness and benchmark the baseline commit in a release build.
   Follow the [latency measurement contract](latency.md), preserving offered load,
   configuration, and fixtures. Keep raw measurements and baseline metadata.
3. Profile that workload to identify likely causes. Use CPU sampling/call stacks
   for execution cost, allocation profiling for heap churn, and timing/tracing
   for queue residence, task scheduling, and consumer delay. A CPU flame graph
   alone cannot explain time spent waiting.
4. Change one relevant factor where practical. Re-run correctness checks and the
   same benchmark for the candidate; profile again to check the proposed cause.
5. Compare repeated baseline/candidate runs and record the result. Revert or revise
   ineffective changes; preserve an accepted tradeoff and its reason in the PR.

Measure final acceptance without the profiler attached, using the documented
instrumentation configuration. Profilers can perturb timing; record capture settings
and overhead. Use optimized builds with symbols suitable for the selected profiler,
and document any difference from the acceptance build. Platform-specific capture
commands belong beside the implemented benchmark harness once available.

### How to Judge a Change

Correctness and no-silent-drop delivery are gates. Then assess:

- **Latency budgets:** p99/p99.9 receipt-to-view and receipt-to-publication must
  satisfy agreed limits under the specified operating load. Before numerical
  budgets exist, compare against the retained baseline and record any regression.
- **Repeatability:** use repeated runs under comparable machine conditions,
  preferably alternating baseline and candidate to reduce drift. Report run
  variation and sample counts; an improvement inside the noise range is inconclusive.
- **Workload coverage:** compare both products and affected update sizes, burst
  rates, book depths, and instrument counts. Do not select only the fastest case.
- **Resource and delivery effects:** report allocations, CPU, memory, queue age,
  offered/processed load, and skipped views. Higher throughput does not compensate
  for unapproved tail-latency regression or hidden backlog.
- **Explanation:** profiles should support the proposed bottleneck and show whether
  it moved. Retain before/after numbers even when profiling suggests an improvement.

Stage benchmarks diagnose local costs; integrated benchmarks decide pipeline
acceptance. Do not interpret a microbenchmark's iteration-time distribution as
consumer-facing p99/p99.9. Relative regression tolerances must be agreed from runner
variability and recorded alongside absolute budgets; no universal percentage is
assumed. A missed budget requires a fix or an explicitly reviewed tradeoff.

### Harnesses, Tools, and Artifacts

When adding or changing a benchmark, include a brief English comment beside
the case or group explaining what one iteration measures and which relevant
steps fall outside the timed region. For related cases, explain what varies
and why.

See [offline checks and benchmarks](#offline-checks-and-benchmarks) for the
Spot SBE and book action workloads.

The integrated harness must provide independent arrivals, per-message/view timing,
and distributions as specified in [latency requirements](latency.md). Choose CPU,
allocation, and scheduler profilers appropriate to the platform and question,
recording their versions and capture commands rather than mandating a single tool.

### Performance Evidence

Keep benchmarks in `benches/` and raw captures locally or in linked CI artifacts.
Record the initial baseline and profile in the implementation PR. Summarize
comparisons and decisions in each PR so they remain clear after artifacts expire.
Link unresolved regressions to the [roadmap](../roadmap.md) or an issue with
the workload, observed change and remaining checks.

Include the following evidence in performance-sensitive PRs.

- Baseline/candidate commits, question, workload/seed, exact commands, and environment.
- Before/after latency distributions and run variability, achieved load, queue age,
  allocations, and delivery counts relevant to the change.
- Profile artifact links and a short explanation when profiling was required.
- Correctness results and the acceptance decision, including any budget tradeoff.

Shared CI builds and smoke-checks implemented benchmarks. A stable runner performs
numerical regression checks once baselines and budgets are established. Neither
shared CI nor development profiles constitute a production latency guarantee.

## Connector Acceptance

Each product owns offline decoding and synchronization tests beside its modules,
with recorded or synthetic inputs under `tests/fixtures/binance/{spot,usdm}/`.
Document the selected feed and its synchronization rules against official Binance
protocol documentation when implementing it. Spot and USDⓈ-M sequence rules must
be tested independently; similar payloads do not justify sharing a synchronizer.

Cover snapshot alignment, accepted updates, duplicates, out-of-order inputs,
sequence gaps, disconnects, malformed messages, delayed snapshots, queue and
snapshot-buffer overflow, stale-cycle inputs, and recovery into a new cycle.
Live feed checks are optional manual checks; CI must not depend on exchange access.

### Integrated books

In Phase 5, replay both products through the same L2 engine and assert
expected levels, zero-quantity deletion, exact arithmetic, best bid/ask, and
`Syncing` / `Live` / `Invalid` transitions. Verify that identical symbols in different
products route to independent books and that invalidation reaches consumers even
when prices have not changed. Also test freshness transitions without new depth
arrivals, stale-but-sequence-valid backlog and catch-up, prolonged inactivity,
consumer-side view expiry, and count/byte limits including concurrent recovery.

### Publication under load

Test the [latest-view contract](../architecture.md#consumer-views-and-validity)
with two subscribers. Read V1 twice on one handle, publish V2 and V3, then
verify both handles read V3 immediately and the retained V1 copy is unchanged.
Subscribe a third consumer after V3 and verify it can read V3 without waiting
for V4. Race reads with publication using version-specific prices and metadata
to detect mixed snapshots. Check that startup and publisher loss yield no usable
prices, including when prices have stayed constant.

Pause a consumer while it reads a view and again while it retains the result.
Drive a bounded burst, then trigger invalidation with a full input queue.
Verify the writer publishes updates and invalidation without waiting for the
consumer to resume. Fail the test on a progress timeout. After resumption,
verify that the consumer rejects expired views and detects publisher loss
even if the cached value still says `Live`.

Reconnect with the same writer and check that the original handle sees the
rebuilt view at a higher version. Then replace the writer and verify that old
handles remain closed while a new subscription reads the replacement view.

Repeat with a slow consumer and an independent observer. Record publication
latency, skipped view versions and failure-to-invalidation delay. Check the
full applied sequence separately so skipped views cannot hide lost updates.
Include snapshot delays, disconnects and reconnect loops in fault runs.

## Resource-Cost Evidence

Follow the mandatory [string, allocation, CPU, and syscall rules](guidelines.md#strings-allocation-cpu-and-syscalls).
For first implementations and affected changes, include these measurements alongside
latency results. Budget values and exceptions are retained with the reference report.

| Dimension | Evidence | Workload coverage |
| --- | --- | --- |
| Strings/copies | Allocation/conversion sites, routing/label lifetime, payload ownership, copied bytes when measurable | Numeric/text payloads, normal updates, bounded diagnostic failures |
| Heap | Allocation/reallocation/free counts and bytes, peak live memory, capacity growth and reclamation | Warmed steady state, new levels, oversized input rejection, snapshot/reconnect cleanup |
| CPU | CPU time per message/level, thread utilization, idle cost, headroom, available hardware/scheduler counters | Sustained and burst rates, varying depth/update sizes, recovery interference |
| Syscalls | Category counts/rates and attributable time, blocking waits, kernel CPU, trace configuration | Idle, sustained/burst input, publication, telemetry, reconnect |

Separate harness/setup work from the component under test, but include library,
runtime, instrumentation, and recovery interference in integrated measurements.
Use targeted captures separately when simultaneous instrumentation distorts behavior.
Record unavailable measurements and their impact on acceptance explicitly. Resource
budgets do not substitute for independent correctness and receipt-to-view tests.

## Independent Correctness Reference

Compare `BTreeMap`, sorted vectors and price-indexed storage on reproducible
workloads when evaluating storage choices.

Build a simple test-only reference L2 implementation independently of optimized
storage, indexing, and update application. Replay the same snapshots and accepted
actions through both and compare all retained bid/ask levels, exact quantities,
ordering, deletions, and best bid/ask after each action. Compare state within the
same documented snapshot/retained-depth scope. Do not reuse the optimized mutation
algorithm as the oracle.

Exercise deterministic generated cases as well as fixed fixtures, retaining seeds
and minimized failing inputs. Changes to parser/sequence logic also need independently
specified expected decoded values and accepted/rejected actions; feeding both books
the same wrong action cannot validate a connector. Any complex parsing or storage
optimization must pass the relevant differential and failure-path tests.

## First Implementation and Optimization Gates

Use the [repository review workflows](guidelines.md#agent-review-and-evidence)
for contract and performance evidence. They supplement executable checks; they
do not certify production readiness.

The first implemented hot-path component must arrive with a runnable benchmark,
representative fixed fixture or generator seed, exact benchmark/profile commands,
and retained baseline metadata/results. An empty `benches/` directory or a written
benchmark plan does not satisfy this gate. Add only harnesses for existing components;
expand to integrated load tests as integration lands.

Performance-sensitive changes must include relevant evidence in their PR, with
shared-path changes receiving review from the affected workstreams. Before a baseline exists, establish
one rather than claiming an unmeasured benefit. Documentation-only changes do not
require performance runs.

Custom parsers, unsafe code, lock-free structures, affinity changes, and similar
complexity require a reproduced bottleneck, measured benefit beyond run noise,
equivalent correctness/recovery coverage, and a recorded maintenance tradeoff.
Unsafe changes also document safety invariants and how they are exercised. Compare
against a simpler correct implementation and accept complexity only when its benefit
is justified under the operating workload.

## Observability

Keep per-update recording bounded. Collect counters and timing samples locally
and export them outside the writer. Stall the exporter during a load test and
verify that updates and invalidation continue.

Track messages received/decoded, sequence gaps, reconnects, resynchronizations,
last-message timestamps, decoding/synchronization latency, queue residence time,
receipt-to-publication latency, consumer-observed latency, and queue depth.
Report p50, p95, p99, and p99.9, together with sample counts and budget violations. Label observations
by venue, product, and instrument so Spot and USDⓈ-M remain distinguishable.

## Security, Fuzzing, and Long-Running Tests

Follow [security verification gates](security.md#verification-gates) for parser and
state-machine fuzz targets, interleaving/unsafe checks where applicable, cancellation
injection, and soak tests. These land with relevant implementations, not placeholder
targets. Dependency CI runs advisory/license/source checks independently of AI review.

## Connection Acceptance

Use the [connection acceptance matrix](connections.md#acceptance-and-observability)
to select scenarios and metrics for each milestone. Report results both per
connection and across the full workload.

### Pipeline Fairness

Use deterministic clocks and tagged messages for [scheduler](../architecture.md#fair-scheduling)
tests. Check source visit order, FIFO sequence and progress of each ready peer.
Exercise the count and time limits independently for both receive and processing.
Repeat integrated cases with arrivals independent of completion and report the
[scheduling metrics](latency.md#pipeline-scheduling-metrics).

| Workload | Required observation |
| --- | --- |
| One flooded reader, one light and one idle | The light reader progresses, the idle reader never blocks, and queued work drains after its socket goes idle. |
| All readers flooded | Starting priority rotates, each ready source receives a turn and due control work runs. |
| One oversized turn from a valid large update | The writer commits the complete update in order, records the time overrun and yields. |
| One full FIFO | Drain without spinning. Confirm peer progress and cancellation. Inject an undeliverable update and verify independent failure delivery and invalidation. |
| Same-connection rebuild with interleaved inputs | Reject retired inputs for the rebuilding instrument and preserve ordered updates for its peers. |
| All readers idle | Heartbeat and freshness deadlines fire without another depth message. |
| Snapshot installation and replay under live load | Replay yields between updates, no premature Live view escapes and healthy peer latency stays within agreed budgets. |
| Hot and quiet instruments on one reader | Preserve FIFO order and report each instrument's latency against its isolated baseline. |

## Offline Checks and Benchmarks

### Spot SBE

Use the [synthetic fixtures and protocol rules](../../tests/fixtures/binance/spot/README.md)
to check the [decoder](../../src/connector/binance/spot/sbe.rs) and
[sequence gate](../../src/connector/binance/spot/sync.rs). Run from the repository root.

```sh
python3 tests/fixtures/binance/spot/generate.py
cargo test --locked --test spot_protocol
cargo run --locked --example spot_replay
cargo run --locked --release --example spot_fuzz_smoke
# Compare the digest output from the same helper against a retained baseline build.
cargo run --locked --release --example spot_codec_digest
cargo run --locked --release --example spot_profile -- 1
```

[The fuzz smoke test](../../examples/spot_fuzz_smoke.rs) mutates every byte through all 256 values in the three small
fixtures and runs 20,000 fixed-seed random cases up to 8191 bytes, including numeric
conversions. Coverage is limited to these bounded cases.
Longer coverage-guided campaigns and minimized real-input regressions are pending.

On macOS, after building the release probe, capture CPU separately from baseline runs:

```sh
mkdir -p artifacts/spot-sbe
target/release/examples/spot_profile 6 > artifacts/spot-sbe/profiled-probe.txt &
spot_probe_pid=$!
/usr/bin/sample "$spot_probe_pid" 15 -file artifacts/spot-sbe/cpu-sample.txt
wait "$spot_probe_pid"
```

### Component benchmarks

Run the [Spot decoder](../../benches/spot_sbe.rs) and
[book action](../../benches/book_actions.rs) workloads from the repository root.
Book actions use normalized, resident levels. Spot cases include decoding.
Snapshot benchmarks cover both matching and rescaled precision.
The `view_metadata/` cases in the book action harness issue a version and
check retained fresh and backlogged views separately. `copy_owned` copies one
hot view. `read_owned` copies and checks each slot in a contiguous array of
128, 4096 or 131072 identical fresh views, walking by 7919 slots modulo the
array length. Compare time per element across working sets as a locality
proxy. Each timed iteration covers the entire array. `mixed_4096` uses 2048
synthetic symbols per product, one to four versions per writer, receipts
spaced 1 µs apart by symbol and observation at 3 ms from the first receipt.
Catalog registration and fixture allocation are outside timing. The fixture supplies
monotonic timestamps outside the loop. Its queue, depth and view limits of
2, 10 and 5 ms are test inputs only. Only `check_with_clock` reads the clock
and uses an empty queue with unlimited depth and view ages. All cases exclude
delivery and publisher health. Filter with `cargo bench --locked --bench book_actions -- view_metadata/`.
Use the same settings for each revision and run profiling separately.

Run `cargo run --locked --release --example spot_profile -- 2 views` to count
heap operations across warmed issuance, one owned copy and both freshness
checks on a live Spot view. The target is zero heap operations in this loop.
For macOS CPU sampling use the command above with `spot_profile 6 views`
and a 4-second sample.

```sh
cargo bench --locked --bench spot_sbe --bench book_actions -- --sample-size 30 --warm-up-time 1 --measurement-time 2 --noplot
cargo bench --locked --bench book_actions -- --profile-time 5
```

### Local depth FIFO

Run [pipeline_fifo](../../benches/pipeline_fifo.rs) four times for the initial
component baseline. One iteration enqueues and drains one full queue and
returns the owned buffers for reuse. The probe separates setup and reconnect.

```sh
cargo bench --locked --bench pipeline_fifo -- --warm-up-time 1 --measurement-time 2 --sample-size 30 --noplot
cargo build --locked --release --example spot_profile
/usr/bin/time -l target/release/examples/spot_profile 2 fifo
target/release/examples/spot_profile 4 fifo &
sample "$!" 2 1 -file /private/tmp/strait-fifo-sample.txt
```

First implementation on dev base `254758e`, macOS 15.7.7, i5-8257U x86_64,
8 GiB, rustc 1.97.1, default optimized profiles, one unpinned thread.
Criterion estimates in ns per iteration, with uncontrolled background load
and concurrent development checks during early runs.

| Spot fixture and reserved capacity | Run 1 | Run 2 | Run 3 | Run 4 |
| --- | ---: | ---: | ---: | ---: |
| depth.bin, 1 × 98 B | 25.89 | 31.19 | 26.67 | 27.93 |
| depth-128.bin, 32 × 2,098 B | 1041.10 | 910.79 | 692.26 | 723.78 |

The original burst probe allocated 70,040 B in 35 setup calls including buffers.
With direct single-queue construction on base `f9586fb`, the same probe used
69,952 B in 34 calls, omitting the one-element queue vector. Both versions
counted zero allocations during transfer. These counts exclude pipeline setup.
The original 56,476,960 transfers completed with zero counted allocations, reallocations
or frees. Reconnect freed 32 payloads (67,136 B). Process CPU was 1.81 s user
and 0.02 s kernel. Separate 1 ms sampling found 683 top frames in the transfer
loop, 402 in enqueue and 370 in dequeue. Same-code variation precludes a
regression conclusion. No earlier FIFO exists for comparison. Transport,
USDⓈ-M, independent arrivals, residence tails, idle headroom, syscall breakdown
and integrated acceptance remain open.

### WebSocket neighbor interference

[pipeline_neighbors](../../tests/pipeline_neighbors.rs) checks per-stream order
and counts on loopback. Run the longer experiment separately and repeat on
an idle machine. The normal test has no latency threshold.

```sh
cargo test --locked --release --test pipeline_neighbors neighbor_latency -- --ignored --nocapture
```

Every 200 µs one sender schedules 0, 8 or 32 synthetic BTC frames (2,098 B)
followed by one ETH frame (98 B). Shared uses one socket and FIFO, Split uses
two on one thread, Workers uses two unpinned receiver threads. Each reader
polls up to 32 frames before round-robin draining. After 1,000 warmup ticks,
report nearest-rank ETH percentiles and max over 10,000 ticks. Both clocks
end at dequeue. Scheduled starts at the planned tick, including sender work,
blocking and missed deadlines. FIFO starts when the complete frame is read.
Separate sockets flush BTC before ETH, while shared writes may coalesce.
These results include busy polling and OS scheduling. They exclude TLS,
exchange traffic, induced packet loss, decoding, book updates and publication.
