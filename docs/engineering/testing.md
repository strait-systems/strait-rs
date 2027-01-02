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
Track unresolved regressions in [GitHub Issues](../../CONTRIBUTING.md#deferred-work-and-issue-closure)
with the workload, observed change and remaining checks.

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
| One oversized turn from a valid large update | The writer commits the complete update in order. The scheduler reports the overrun and yields. |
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

### L2 storage

The [book](../../src/book/l2.rs) reserves two sorted vectors of 2,048 slots
each by default. For N retained levels per side, best prices cost O(1), snapshot
replacement O(N) and each in-range change O(log N) for search plus O(N) worst-case movement on insertion or
deletion. Target zero heap operations during application, invalidation and
reuse. The connector bounds input size.
[Reference replay](../../tests/l2.rs) compares all retained levels and
the configured view against independent price maps. Seed `0x51a7`
alternates changes near the spread and across snapshot boundaries.
The 10,000-level fixture checks a 100-level view before and after a
128-level burst with wide integer units.

Run the [resident workloads](../../benches/book_actions.rs) twice, then
profile separately on macOS.

```sh
cargo test --locked --test l2
cargo bench --locked --bench book_actions -- 'l2/' --sample-size 20 --warm-up-time 1 --measurement-time 1 --noplot
cargo build --locked --release --example spot_profile
/usr/bin/time -l target/release/examples/spot_profile 2 l2
target/release/examples/spot_profile 4 l2 &
probe_pid=$!
sample "$probe_pid" 2 1 -file /private/tmp/strait-l2-sample.txt
wait "$probe_pid"
```

Historical baseline for the retired all-known implementation on dev base `8a177d5`, macOS 15.7.7, i5-8257U x86_64,
8 GiB, rustc 1.97.1, default optimized profiles, one unpinned thread.
Power and background load were uncontrolled. Ranges span two Criterion
point estimates in ns per batch. Cases were added in stages with the same
settings. Some runs overlapped development builds or tests. There was no earlier
storage baseline.

| Levels per side | Replace both | Set 1 | Set 64 bids | Set 64 per side | Delete and restore best bid | Delete and restore deepest bid |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 156–157 | 16–24 | 599–626 | 1,458–1,537 | 36–45 | 67–70 |
| 5,000 | 17,328–17,502 | 24 | 1,156–1,173 | 2,913–3,087 | 48–103 | 4,455–4,996 |

Each deepest pair moves 319,936 B at 5,000 levels per side. Separate
1 ms sampling found 1,572 of 1,600 samples in memmove. Isolating that pair
on consecutive ticks took 4,495–4,791 ns with a sorted vector, 60 ns with
a BTreeMap and 2.6–2.7 ns with a fixed price grid. These kernels omit book
checks and best-price maintenance. The grid assumes a known dense price
range and the tree may allocate as it grows. Keep the vector as a bounded
baseline pending representative price distributions and churn rates.

The allocation probe counted two reservations totaling 320,000 B and two
matching frees at drop. It recorded zero allocations, reallocations or frees
over 440,700 warmed deepest pairs in 2 s and 1,000 overflow/replacement
cycles in 18.6 ms. Process totals were 1.98 s user, 0.01 s kernel and
1,531,904 B peak RSS including fixtures. Storage uses normalized numeric
fields and no direct I/O. No syscall breakdown, sustained headroom or
end-to-end tails were measured. [#24](https://github.com/strait-systems/strait-rs/issues/24)
tracks reference-host profiling with Spot decoding and writer integration.

#### Configurable depth coverage

The [storage cases](../architecture.md#ordered-book-actions) use a 50-level
view with 64, 2,048 or 5,000 snapshot levels per side. The largest case
raises the reservation to 5,000. The isolated kernels also use 5,000 levels.
At 1,000 levels per side the coverage benchmark
deletes and restores the best bid or submits an insert and delete below
the snapshot floor. Both outside changes are filtered.

```sh
cargo bench --locked --bench book_actions -- 'coverage/' --sample-size 20 --warm-up-time 1 --measurement-time 1 --noplot
```

On x86_64 with rustc 1.97.1, two alternating runs per build on the
`8a177d5` working tree compared the fixed 50-level view contract with
the same defaults supplied by `BookConfig`. The coverage command above
measures application only. Criterion point estimates per batch follow.

| Workload | Fixed depth | Configurable depth |
| --- | ---: | ---: |
| Replace | 3.010–3.014 µs | 2.987–2.988 µs |
| Inside pair | 48.43–48.49 ns | 45.59–45.72 ns |
| Outside pair | 8.46–8.58 ns | 8.70–8.99 ns |

The outside pair slowed slightly. These local runs exclude publication,
view reads and integrated tails. The default probe reserved and released
131,072 B and counted zero heap operations across 1,084,100 deepest pairs
in 2 s and 1,000 overflow/replacement cycles.

##### Borrowing views and applying updates at capacity

Repeat twice on the same host with the settings above.

```sh
cargo bench --locked --bench book_actions -- 'l2/(top_levels/|5000/|2048/deep)' --sample-size 20 --warm-up-time 1 --measurement-time 1 --noplot
```

With the same base and toolchain, borrowing both slices from 1,000
resident levels per side took the following time per call. The benchmark
passes the book through a compiler barrier and returns the view to Criterion.
It excludes iteration, copying and publication.

| View depth | Run 1 (ns) | Run 2 (ns) |
| ---: | ---: | ---: |
| 1 | 1.68 | 1.63 |
| 50 | 1.70 | 1.61 |
| 100 | 1.83 | 1.61 |
| 500 | 1.66 | 1.62 |

At 5,000 levels per side, full book replacement took 18.28–22.63 µs.
Deleting and restoring the deepest bid took 4.57–4.91 µs, compared with
55–60 ns for the best bid. The unchanged 2,048-level deepest pair took
1.82 µs before adding these cases and 1.76–2.03 µs afterward. Variation
precludes a regression conclusion. These are local Criterion estimates.

##### Historical comparisons

Before depth became configurable, two alternating runs per build compared the working tree on
`8a177d5` before and after removing the second policy. Both used the
`coverage/top50` cases on x86_64 with rustc 1.97.1. Criterion
point estimates per batch ranged as follows.

| Workload | Original Top 50 | Single policy |
| --- | ---: | ---: |
| Replace | 3.00–3.03 µs | 3.05–3.13 µs |
| Inside pair | 44.1–44.6 ns | 48.3–49.0 ns |
| Outside pair | 8.98–8.99 ns | 8.44–8.47 ns |

Inside pairs slowed on this host. Combining depth and spread checks
through the view took 51.1–53.4 ns and was discarded. The single policy
keeps one coverage contract. Verify the impact on representative batches
with the writer under [#24](https://github.com/strait-systems/strait-rs/issues/24).
The 2 s probe counted no heap operations for 1,200,000 deepest pairs or
1,000 overflow/replacement cycles. Setup and drop each accounted for
131,072 B across two buffers.

Historical comparison on the same host and base. Across two runs overlapping other
checks, outside pairs cost 766–1,080 ns for all known levels and 12–13 ns
for Top 50. Inside pairs took 57–153 and 51–79 ns respectively. Overlapping
ranges and build noise preclude an in-range speedup claim.

At full depth the probe reserved and released 131,072 B in two buffers.
It counted zero heap operations during 1,045,000 deepest pairs in 2 s and
1,000 overflow/replacement cycles. Separate sampling found 1,493 of 1,563
samples in memmove. Filtering leaves deep in-range movement costs intact.

A local BTCUSDT Spot replay starting at update 106275127250 checked 886
batches against an independent map, including both complete Top 50 prefixes.
Median per-batch p99 over three launches fell from 33.44 µs for the prior
all-known book to 29.27 µs with bounded coverage. Both received all 53,277
changes. Each launch alternated order with 10 warm-up and 30 timed passes.
This local capture spans 88.5 s of aligned updates. It measures application
only and cannot establish long-run coverage, resync frequency or delivery
latency. The synthetic workloads above are the portable fixtures.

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

### Pipeline lifecycle

On the same Mac and toolchain as the FIFO baseline, compare dev `33f778c`
with the lifecycle change using the FIFO command above. Point estimates in
ns per iteration were 25.77 / 24.57 before and 24.26 / 24.04 / 21.93 after
for one message, 845.63 / 772.54 before and 690.41 / 692.40 / 905.09 after
for a burst. Background load was uncontrolled. The results do not establish
a speedup or regression.

Run the [lifecycle probe](../../examples/spot_profile.rs) with one unpinned
worker and the same 32 × 2,098 B fixture. It recycles a pool of 32 buffers in bounded turns
with a fixed receipt timestamp. Counting starts after
one warmup burst and stops before join-helper startup.

```sh
cargo build --locked --release --example spot_profile
/usr/bin/time -l target/release/examples/spot_profile 2 lifecycle
target/release/examples/spot_profile 4 lifecycle &
sample "$!" 2 1 -file /private/tmp/strait-lifecycle-isolated-sample.txt
```

Before splitting the reader and writer, two runs processed 58,867,137 and 59,175,520 messages in 2.001 and 2.002 s
with zero counted allocations, reallocations or frees during transfer.
Each process used 1.98 s user CPU and 0.00 s system CPU at reported precision.
Separate sampling found 547 top frames in drive, 358 in poll and 312 each
in receive and dequeue. This first closed-loop baseline excludes real I/O,
decoding, publication and recovery. Control delay, syscall breakdown, idle
headroom and independent-arrival tails remain open.

On the same host and toolchain, compare the uncommitted lifecycle loop on
`33f778c` with the split reader and writer. Save each release binary separately
and run `/usr/bin/time -p <binary> 2 lifecycle` in A/B, B/A, A/B order.
The probe alone shares its fixed buffers via worker-local `Rc<RefCell<_>>`.

| Two-second run | Original messages | Split messages |
| --- | ---: | ---: |
| 1 | 58,408,193 | 50,150,848 |
| 2 | 55,636,384 | 56,613,974 |
| 3 | 56,669,120 | 57,684,046 |

All six transfer windows counted zero allocations, reallocations and frees.
Process CPU was 1.91–1.98 s user and 0.00–0.01 s system. A separate sample
of the split loop found 445 top frames in drive, 346 in process_depth, 336
in receive, 235 in is_requested and 224 in dequeue. Background variation
and the changed probe leave the throughput comparison inconclusive.

Repeating the same protocol for the control refactor, the first build handled
48.0–48.4 million messages per run versus 52.5–54.0 million before. With
`#[inline]` on `Pass::observe`, `objdump -d` showed no remaining direct calls
to that method in the probe. The repeat handled 52.1 / 51.8 / 51.7 million
versus 53.9 / 52.8 / 51.0 million before, with zero counted transfer allocations,
reallocations or frees. The ranges overlap. This does not establish tail latency.

### Pipeline scheduling probe

The [scheduled burst experiment](../../tests/pipeline_scheduling.rs) runs the
worker loop with one hot and one light synthetic source. Every 100 µs it
offers 32 × 2,098 B and 1 × 98 B, independent of completion. Sequence tags
check order and counts. Each source has 32 slots. Discard 1,000 ticks, then
measure 320,000 hot and 10,000 light inputs per run. The two clocks start at
planned arrival and reader polling for the ready input. Both stop at writer
entry. Subtract the paired durations before sorting to isolate the wait
before receipt. The writer samples FIFO depth after dequeue to count deliveries
that leave another input queued. The probe excludes socket I/O, decoding,
publication and recovery.

```sh
cargo test --locked --release --test pipeline_scheduling -- --ignored --nocapture
STRAIT_TEST_BATCH=4 cargo test --locked --release --test pipeline_scheduling -- --ignored --nocapture
```

Set `STRAIT_TEST_IDLE` to `park` (default), `poll` (also accepts `spin`), or an idle polling duration in
microseconds (e.g. `20` for `PollThenPark`). Compare scheduled arrival to writer
entry alongside CPU time, since receipt timestamps exclude idle wakeup delay.

The default turn allows two messages and 50 µs independently per phase.
Set `STRAIT_TEST_BATCH` for both counts and `STRAIT_TEST_PROCESS` to override
the processing count alone. Neither disables timing in the repository build.
Repeat each comparison on an idle reference runner before tuning.

With the default two-source load on an unpinned i5-8257U (8 GiB, macOS
15.7.7, rustc 1.97.1, release), run the saved test binaries under
`/usr/bin/time -p` with `--ignored --nocapture` in table order, then reverse.
All runs drained 363,000 messages in order including warmup. CPU seconds
include setup and reporting. Tails varied too widely to select the idle polling budget.

| Initial idle strategy on e20637a | Light source scheduled p99.9 (µs), two runs | Process user + system CPU (s) |
| --- | --- | --- |
| Unmodified e20637a | 20,223 / 129 | 0.34 / 0.40 |
| Park | 127 / 154 | 0.44 / 0.42 |
| BusyPoll | 5,670 / 43 | 1.11 / 1.14 |
| PollThenPark (20 µs) | 1,401 / 1,860 | 0.59 / 0.54 |

The first BusyPoll run sustained only 312,402 of 330,000 offered messages/s
over the drain interval. Keep Park as default pending [reference measurements](https://github.com/strait-systems/strait-rs/issues/22)
including isolated idle CPU, power, scheduler and syscall profiles.

After consolidating wait decisions, alternate the initial and revised
binaries A/B then B/A per strategy with the same workload. Repeat A/B, B/A,
A/B for the 20 µs case. Each run delivered all 363,000 messages in order.

| Strategy | Initial → revised light scheduled p99.9 range (µs) | Initial → revised CPU range (s) |
| --- | --- | --- |
| Park | 207–21,377 → 119–29,762 | 0.33–0.41 → 0.30–0.44 |
| BusyPoll | 44–53 → 37–44 | 1.12–1.14 → 1.13–1.15 |
| PollThenPark (20 µs) | 132–190 → 128–80,898 | 0.50–0.61 → 0.44–0.63 |

Hybrid p99.9 increased in four of five pairs. The worst run included a
52 ms processing overrun. The cause remains unresolved. Recheck with
scheduler tracing on the pinned runner before recommending busy polling.

Compared the uncommitted lifecycle loop on `33f778c` with the default
scheduler on the same unpinned i5-8257U, macOS 15.7.7, rustc 1.97.1,
release build. Save both test binaries (use `pipeline.into_run()` for the
baseline), then alternate A/B, B/A, A/B with `--ignored --nocapture`.
All six runs delivered every scheduled message in source order.

| Interval | Lifecycle p99.9 µs, three runs | Scheduler p99.9 µs, three runs |
| --- | --- | --- |
| Hot receipt to writer | 219.49 / 89.12 / 104.28 | 17.19 / 19.49 / 17.16 |
| Light receipt to writer | 5507.19 / 19.77 / 21.80 | 19.39 / 19.34 / 19.96 |
| Hot scheduled to writer | 46558 / 310 / 202 | 396 / 1095 / 69652 |
| Light scheduled to writer | 16211 / 140 / 129 | 358 / 946 / 46292 |

Hot FIFO p99 improved from 39–47 µs to 0.98–1.36 µs. Background stalls
dominate scheduled tails. The worst scheduler run reached 70 ms despite
short FIFO residence. Initial sweeps of 1, 2 and 4 messages per phase did
not identify an end-to-end winner.

The two-second lifecycle probe above, in the same alternating order, fell
from 55.25 / 49.41 / 51.07 million messages to 12.08 / 12.06 / 11.91 million.
All windows counted zero allocations, reallocations and frees. The old loop
filled the pool before draining, while the scheduler alternates short phases.
A separate two-second `sample` of the initial scheduler found 944 top frames
in clock functions. The old loop lacked phase time checks. See the [clock comparison](#scheduler-cost-under-load).
Track the throughput regression in [#19](https://github.com/strait-systems/strait-rs/issues/19).
Repeat with real processing costs, per-source poll gaps, control delay,
resource counters and publication timing before acceptance.

#### Synthetic reader load

Run the release probe above with each environment setting below. The mixed
case adds an idle reader to the default load. With `STRAIT_TEST_LOAD=retired`,
that reader disconnects on its first control poll and must receive no depth
polls. Flood offers 32 large messages per reader every tick. Each active
reader must be polled and each stream must drain in order. The probe tags
each payload with its sequence and the interval
since the preceding depth poll. It reports gaps ending in delivery separately
when the input was already due at the preceding poll and when it arrived
later. Gaps ending in empty polls are excluded. At writer entry, depth and
retained bytes exclude the dequeued input. Oldest age samples only nonempty
queues. Sample storage is reserved before the run.

On the unpinned i5-8257U above, compare the working idle-strategy build on
`e20637a` before and after skipping blocked phases. Use the same probe with
default Park, `STRAIT_TEST_LOAD=retired` and `mixed`, alternating release
binaries A/B, B/A, A/B under `/usr/bin/time -p`. All 12 runs drained 363,000
inputs in order at about 330k/s. Retired-slot receive overruns fell from
2/3/1 to zero because that phase no longer starts.

| Third slot | Light scheduled p99.9 range (µs), before → after | Process CPU range (s), before → after |
| --- | --- | --- |
| Retired | 290–45,842 → 225–864 | 0.39–0.46 → 0.34–0.39 |
| Live idle | 183–33,232 → 501–12,333 | 0.36–0.45 → 0.35–0.44 |

Live idle tails rose in two of three pairs. Variability precludes a latency
claim pending the [pinned comparison](https://github.com/strait-systems/strait-rs/issues/22).
The full FIFO timing check uses a simulated clock, not a throughput workload.

Single unpinned runs on x86-64 macOS (Darwin 24.6, rustc 1.97.1, release,
`d314189` with the probe changes). Values are p99.9 µs by active slot,
with 320,000 large or 10,000 small deliveries per slot after warmup.

| Environment | Scheduled to writer | Receipt to writer |
| --- | --- | --- |
| `STRAIT_TEST_LOAD=mixed` | 174.91 / 120.72 | 18.62 / 15.35 |
| `STRAIT_TEST_LOAD=flood` | 238.73 / 238.70 | 17.71 / 17.29 |
| `STRAIT_TEST_LOAD=mixed STRAIT_TEST_BATCH=32 STRAIT_TEST_PROCESS=1` | 192.76 / 135.77 | 103.48 / 16.31 |
| `STRAIT_TEST_LOAD=flood STRAIT_TEST_SLOW_PAIR=1` | 78061.76 / 77815.81 | 75.97 / 17.34 |

The 32/1 case left up to 31 messages (65,038 B) after dequeue. Oldest
pending age reached 102.07 µs at p99.9 across 310,368 nonempty samples.
The light peer drained all inputs. See [lifecycle tests](../../tests/pipeline_lifecycle.rs)
for independent byte overflow invalidation and peer progress. Slow pairs
serviced 1,250 measured controls with 13.87 µs p99.9 and 6.09 ms maximum
delay. Large scheduled delays on both readers warrant a pinned rerun.

Alternate the default release binaries from `d314189` and the expanded
probe A/B, B/A, A/B with `--ignored --nocapture`. Hot FIFO p99.9 ranged
from 19.00–19.57 µs before and 19.05–19.92 µs after. Scheduled p99.9
varied from 7.49–47.83 ms and 3.44–15.74 ms respectively. Instrumentation
cost remains inconclusive.

#### Scheduler cost under load

Repeat the four cases above three times on the same unpinned i5-8257U
(8 GiB, default release flags, uncontrolled background load). Count delivery
from scheduled start through final buffer return, including warmup. The last
burst arrives one tick before the nominal 1.1 s window ends, so measured
rates can slightly exceed offered rates. All 363,000 mixed or 704,000 flood
inputs drained in order at approximately 330k or 640k messages/s respectively.

| Load | Scheduled p99.9 range in µs, slot 0 / slot 1 | Slot 0 FIFO p99.9 in µs |
| --- | --- | --- |
| Mixed | 156–314 / 108–189 | 19–22 |
| Flood | 499–5,412 / 498–5,413 | 14–21 |
| Mixed 32/1 | 163–61,271 / 115–44,806 | 101–268 |
| Flood with slow pairs | 273–677 / 270–676 | 74–79 |

All 1,250 measured controls per run preceded the second slow update
(p99.9 0.98–9.00 µs, max 21.47 µs). The earlier 78 ms tail did not recur
in these slow runs. The mixed 32/1 stalls still warrant a pinned rerun.
Alternating the default probe before and after adding the control assertion
and rate report (A/B, B/A, A/B) gave hot FIFO p99.9 of 20.50–21.35 and
21.11–22.79 µs. Scheduled p99.9 varied from 171–794 to 193–18,345 µs.
The small sample and variable stalls leave the overhead unresolved.

In a separate temporary flood build, bracket each `run_phase`, `run_round`
and idle wait with `Instant` on the worker. Record FIFO depth changes and
durations in preallocated vectors from the round after 32,000 slot 0
deliveries. Sort after shutdown. One diagnostic run gave these nearest-rank
values including instrumentation. Empty receives are included.

| Interval | Samples | p50 / p95 / p99 / p99.9 / max ns |
| --- | ---: | --- |
| Round excluding wait | 169,274 | 2286 / 4010 / 16412 / 42473 / 202719 |
| Idle wait | 9,240 | 54906 / 78916 / 102847 / 127735 / 246711 |
| Receive 0 | 169,274 | 430 / 739 / 796 / 1340 / 83917 |
| Receive 1 | 169,274 | 429 / 738 / 796 / 1373 / 67464 |
| Process 0 | 160,013 | 499 / 838 / 4576 / 19257 / 118606 |
| Process 1 | 160,005 | 494 / 832 / 4433 / 20455 / 69197 |

Each slot received and processed two messages per nonempty phase except
for 26 single-message phases of each kind on slot 0 and 10 on slot 1.

Repeat the [lifecycle probe](#pipeline-lifecycle) on `d314189` with
`STRAIT_TEST_BATCH` set to 2 and 32 (A/B, B/A, A/B). Two-second runs
delivered 5.68–6.10 and 7.83–8.22 million/s, with zero counted transfer
allocations, reallocations or frees, 1.91–1.98 s user and 0–0.01 s system CPU.
The separate default CPU sample found 465 top frames in `mach_absolute_time`
and 366 in `clock_gettime_nsec_np`. Repeating the [count-only experiment](#count-only-experiment)
at batch 2 gave 5.76–6.13 million/s with both limits and 22.15–23.04
million/s with only counts. This comparison includes elapsed checks and
the cutoff. Keep both limits for control progress during slow updates.

Sample macOS `proc_pidinfo(PROC_PIDTASKINFO)` at 0.3 and 0.9 s after launch.
One lifecycle, mixed and flood run showed 0 / 5,738 / 5,826 Mach calls
and zero Unix calls in those process windows. DTrace lacked privileges.
In a separate temporary build, reuse the lifecycle allocator counters
from the first post-warmup slot 0 writer entry through final buffer return.
One mixed and one flood run counted no allocations, reallocations or frees
in that window. Per-call attribution, pinned headroom and live-path
acceptance remain open.

#### Scheduler overrun recording

The probe counts overruns and tracks maximum excess per slot and phase
for the entire run, including warmup. It sends the fixed-size report after
the worker loop exits. Latency samples still exclude warmup.

On the same Mac and toolchain, alternate A/B, B/A, A/B on the uncommitted
`33f778c` lifecycle worktree. Run the slow-pair command below with the
original no-op writer hook (A) and scheduler recording enabled (B).
All runs delivered both streams in order. B counted 2,750 / 2,762 / 2,761
hot processing overruns, including 2,750 deliberately slow updates per run.
Light scheduled p99.9 ranged from 136 to 38,742 µs (A) and 247 to 4,846 µs
(B). Uncontrolled variation precludes a tail-latency conclusion.
The separate two-second lifecycle probe with recording disabled processed
9.46–11.79 million (A) and 11.78–12.07 million (B) messages with zero
counted transfer allocations, reallocations or frees.

#### One versus two messages with both time limits enabled

On the same Mac and toolchain at `33f778c` plus the lifecycle changes, set
`STRAIT_TEST_BATCH=1` or `2` for both the scheduling command and the lifecycle
binary above. Keep both 50 µs limits. Run normal and `STRAIT_TEST_SLOW_PAIR=1`
cases four times per setting in 1/2, 2/1, 2/1, 1/2 order. For the slow pair
also run 2/2 with `STRAIT_TEST_NO_OVERRUNS=1` to disable recording in the
same binary. Use three two-second lifecycle runs per setting. Medians follow.

| Measurement | 1/1 | 2/2 |
| --- | ---: | ---: |
| Lifecycle transfers, million/s | 4.65 | 5.61 |
| Normal hot FIFO p99, µs | 0.53 | 0.95 |
| Normal light scheduled p99, µs | 84.33 | 73.61 |
| Slow pair light scheduled p99, µs | 92.45 | 105.91 |
| Slow pair control p99, µs | 0.73 | 0.83 |

All scheduled runs delivered both streams in order. Hot FIFO p99 ranges
were 0.52–0.73 and 0.93–1.01 µs. Light scheduled p99 reached 39.43 ms
in one normal run. Keep 2/2 provisionally for throughput. Shorter FIFO
waits alone do not establish earlier publication.

At 2/2, slow pair control p99 ranged from 0.62–1.04 µs with recording
and 0.69–0.98 µs without it. Before deferring recorder destruction until
after shutdown it ranged from 0.62–1.09 µs with recording. These ranges
overlap. Every recorded slow run counted at least 2,750 hot processing
overruns. Lifecycle runs counted zero transfer allocations, reallocations
and frees with recording disabled.

#### Count-only experiment

On the same Mac and lifecycle worktree, compare the default against temporary
builds that omit the start and elapsed clock reads and time cutoff in
`RoundState::run_phase`. Preserve timestamps, control deadlines, rotation, backlog
handling and all FIFO checks. For the single-message variant set both count
limits to 1. Production retains both bounds.

For the historical slow-pair comparison, use the probe from `d314189` in
both builds and set `STRAIT_TEST_NO_OVERRUNS=1` in the temporary count-only
build to skip time-based overrun assertions. The current probe deliberately
fails if the second slow update starts before control service.

```sh
STRAIT_TEST_SLOW_PAIR=1 cargo test --locked --release --test pipeline_scheduling -- --ignored --nocapture
```

Every eighth hot burst starts with two simulated 65 µs updates. Control
becomes ready at the end of the first. Measure delay until the next writer
control poll (1,250 observations/run). These synthetic costs deliberately
cross the 50 µs phase limit. They do not estimate real book costs.

| Median across runs | Dual 2 | Count 2 | Count 1 |
| --- | ---: | ---: | ---: |
| Lifecycle, million messages/s | 5.93 | 20.94 | 18.93 |
| Lifecycle with alternating SBE decode, million/s | 2.34 | 3.24 | 3.35 |
| Normal hot FIFO p99, µs | 0.97 | 0.64 | 0.31 |
| Slow pair control p99, µs | 0.84 | 74.24 | 0.54 |
| Slow pair light scheduled p99, µs | 111.01 | 158.43 | 96.90 |

Three two-second release runs per throughput case counted no transfer
allocations, reallocations or frees. The decode variant used a preallocated
decoder in the writer, alternating the incoming 128-level fixture and a
static 3-level fixture. The earlier receive-first binary delivered 26.95
million/s without decoding and 40.53 µs hot FIFO p99 in separate runs.
Four runs per scheduled case used alternating order. Slow pair control p99
ranges were 0.73–0.97, 66.36–94.89 and 0.44–0.62 µs respectively. Normal
scheduled tails varied by milliseconds. No end-to-end improvement is established.

Count 2 can defer control through another expensive update. Count 1 cannot
accumulate a cross-turn backlog from an empty FIFO under normal processing.
Check upstream delays, actual publication and recovery before relaxing the
[phase limits](../architecture.md#fair-scheduling).

#### Receive two and process one

Repeat on the same host with the paired pre-receipt and backlog counters.
Set `STRAIT_TEST_PROCESS=1` on the temporary count-only probe for 2/1.
For lifecycle runs set the default process count to 1 in that copy.
Columns show receive/process limits. Report medians of three two-second
throughput runs and four runs per scheduled workload, alternating order.

| Measurement | Dual 2/2 | Count 2/2 | Count 1/1 | Count 2/1 |
| --- | ---: | ---: | ---: | ---: |
| Transfers, million/s | 5.91 | 22.30 | 18.23 | 20.93 |
| With alternating SBE decode, million/s | 2.39 | 3.42 | 3.38 | 3.36 |
| Normal hot FIFO p99, µs | 1.06 | 0.65 | 0.29 | 1.90 |
| Normal hot deliveries leaving queued input | 50% | 50% | 0% | 97.03% |
| Slow pair control p99, µs | 0.86 | 102.83 | 0.75 | 0.72 |
| Slow pair control p99.9, µs | 1.32 | 318.84 | 1.76 | 6.79 |

All 32 scheduled runs passed order and delivery checks. All throughput
windows counted zero allocations, reallocations and frees. With 2/1,
one pending message reduces the next receive limit to one. Continuous
input therefore keeps one message queued until a gap. Hot FIFO p99
ranged from 1.81 to 1.95 µs versus 0.26–0.34 µs for 1/1. Hot scheduled
p99 for 2/1 varied from 0.17 to 12.31 ms, almost entirely before receipt.
The 2/1 and 1/1 decoding rates overlapped. These results do not support
adopting 2/1 or establish which policy minimizes live publication latency.

### WebSocket transport

Run the [single-attempt checks](../../tests/websocket.rs) and
[loopback benchmark](../../benches/websocket.rs) with a local TCP listener.

```sh
cargo test --locked --test websocket
cargo bench --locked --bench websocket -- --warm-up-time 1 --measurement-time 2 --sample-size 50 --noplot
cargo build --locked --release --example spot_profile
/usr/bin/time -l target/release/examples/spot_profile 2 websocket
```

The [generator](../../tests/support/websocket_load.rs) prebuilds one server
write per burst. A synchronous thread sends, polls control and depth, parks
on pending reads, checks order and length, and drops each owned payload.
One Tokio driver thread supplies readiness. Each run uses one unencrypted
loopback connection, 4 KiB frame and message limits and five-second deadlines.
Setup, FIFO delivery, decoding and book work are excluded.

First local baseline on the working tree based on `e20637a`, i5-8257U,
8 GiB, Darwin 24.6 x86-64, rustc 1.97.1, unpinned release defaults.
Two Criterion runs of the same build gave these point estimates per burst.
The separate two-second allocation probe warmed up for 100 bursts per case.

| Frames × payload bytes | Run 1 | Run 2 | Probe messages delivered | Allocated and freed bytes |
| --- | ---: | ---: | ---: | ---: |
| 1 × 98 | 28.88 µs | 27.88 µs | 31,265 | 3,063,970 |
| 8 × 2,098 | 40.42 µs | 38.22 µs | 227,056 | 476,363,488 |

Process counters showed one allocation and free per message, no reallocations.
The initial allowance covers one owned payload for the FIFO. Converting
tungstenite bytes into a vector can copy shared storage. Copy volume and
fragmented allocation costs remain unmeasured. Probe process totals including
startup were 0.84 s user, 1.79 s system and 4.79 s elapsed. Local captures
are under `artifacts/pipeline-websocket/`. No previous pipeline reader baseline
exists. These closed-loop estimates exclude TLS and independent arrivals.
Syscall breakdown, CPU headroom, stalled control writes, long-running resource
bounds and integrated latency tails remain open for connection acceptance.

#### WebSocket pipeline idle strategies

Build with `cargo test --locked --release --test websocket --no-run` and set
`probe` to the emitted executable. Run one strategy per process.

```sh
for idle in park poll 20 20 poll park; do
  STRAIT_TEST_IDLE=$idle /usr/bin/time -p "$probe" --ignored --nocapture scheduled_websocket_arrivals
done
```

On the same unpinned host with the probe added to `45d2c27`, one plaintext
loopback sender scheduled 98-byte frames every 200 µs independently of
delivery. The worker used the default turn budget and a two-item, 16 KiB FIFO.
All six runs delivered 11,000 frames in order in 2.200–2.213 s. Percentiles
exclude the first 1,000 frames. CPU includes sender, Tokio driver, worker,
setup and reporting. Values follow run order within each strategy.

| Strategy | Sender lateness p99.9 (µs) | Write start to receipt p99.9 (µs) | Receipt to writer p99.9 (µs) | Scheduled to writer p99.9 (µs) | Process CPU (s) |
| --- | --- | --- | --- | --- | --- |
| Park | 45,446 / 13,522 | 49,269 / 14,769 | 20 / 296 | 53,445 / 18,322 | 0.37 / 0.44 |
| BusyPoll | 2,466 / 161 | 6,291 / 148 | 24 / 18 | 6,349 / 237 | 2.39 / 2.41 |
| PollThenPark (20 µs) | 363 / 2,255 | 221 / 987 | 18 / 42 | 512 / 2,673 | 0.63 / 0.70 |

Sender lateness varied substantially. Write-to-receipt includes the write,
socket buffering, reactor scheduling and frame assembly. These runs cannot
isolate wakeup cost or justify changing the default. Repeat with controlled
CPU placement and scheduler tracing under [#22](https://github.com/strait-systems/strait-rs/issues/22).
TLS, book publication and sustained overload remain outside this probe.

#### Spot subscription build comparison

Compared `2add405` with the [direct subscription](connections.md#spot-sbe-diff-depth)
working tree on the same unpinned host. Repeat the WebSocket commands above,
adding `--features spot-sbe-stream` to candidate Cargo commands. Run baseline,
candidate, candidate, baseline for Criterion and the Park probe. Run the
allocation probe once per build. Captures are in `artifacts/spot-depth-subscription/`.

| Loopback measurement | Baseline | Candidate |
| --- | --- | --- |
| 1 × 98 B, µs per burst | 31.13 / 29.53 | 25.45 / 34.13 |
| 8 × 2,098 B, µs per burst | 43.60 / 42.97 | 43.79 / 44.89 |
| Park receipt to writer p99.9, µs | 16.33 / 21.41 | 15.09 / 15.33 |
| Park scheduled to writer p99.9, ms | 2.17 / 30.77 | 0.27 / 0.33 |

All four Park runs delivered 11,000 ordered frames each. Both builds allocated
and freed once per message without reallocations. The two-second probes
delivered 91,062 / 489,176 messages before and 93,625 / 407,400 after for
small / large frames. Process user and system time went from 1.29 / 2.40 s
to 1.19 / 2.26 s. The large burst estimates rose slightly with overlapping
intervals and the instrumented large-frame count fell. Run variability
precludes a firm performance conclusion. Repeat on the reference worker
under [#22](https://github.com/strait-systems/strait-rs/issues/22).
These runs cover shared binary reception. They exclude authenticated TLS
setup, Ping storms, control latency and book publication.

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
