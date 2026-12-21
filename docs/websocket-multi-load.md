# Multi-connection WebSocket load probe

## Scope and reproduction

[`ws_multi_profile`](../examples/ws_multi_profile.rs) exercises the implemented
[single-attempt transport](websocket-transport.md) with real local plaintext TCP
WebSockets. It compares shared versus dedicated reader threads and independently
configures the number of polling raw-input writer threads. No production code,
queue algorithm, dependency, library patch or book representation changes here.
The server and every client endpoint use literal loopback addresses only.

```sh
# Positional: scenario layout writers duration_ms payload_bytes reader_turn reader_turn_us writer_work_ns hot_burst
cargo run --locked --release --example ws_multi_profile -- mixed shared 1 300 4096 32 50 0
cargo run --locked --release --example ws_multi_profile -- mixed dedicated 1 300 4096 32 50 0
# Independent writer grouping; optional synthetic CPU service per input.
cargo run --locked --release --example ws_multi_profile -- burst shared 4 300 4096 32 50 0
cargo run --locked --release --example ws_multi_profile -- burst shared 1 300 4096 32 50 1000
# Expected to fail; JSON still contains attempted/sent/processed counts.
cargo run --locked --release --example ws_multi_profile -- hot shared 1 100 4096 32 50 1000000
# Reproducible alternating matrix, fresh output directory.
python3 scripts/experiments/ws_multi.py --output /tmp/strait-ws-multi-run --rounds 2 --duration-ms 300
# Higher offered rate, same final generator, separate result directory.
python3 scripts/experiments/ws_multi.py --output /tmp/strait-ws-multi-high --rounds 2 --duration-ms 300 --hot-burst 128
```

The matrix runner first tests and builds, then runs measurements sequentially with
no overlapping compilation. Round two reverses shared/dedicated order. It retains
stdout JSON, stderr, exit codes, host/compiler/commit metadata and source SHA-256s,
including dirty/untracked experiment sources. Failed runs remain in `results.json`;
the script's completion is not a declaration that every workload passed. Its final
status separately lists failed labels. Timeouts stop the matrix and retain logs.
No tools are installed and no results are uploaded.

## Workloads and bounded resources

All connections share a setup barrier and common future monotonic origin. Data
contains deterministic connection/sequence tags, validated by its exclusive writer.
Plans remain independent of acknowledgements or writer progress:

| Scenario | Connections | Per-connection nominal schedule |
| --- | ---: | --- |
| hot | 1 | `hot_burst` messages every 1 ms |
| mixed | 4 | Connection 0: `hot_burst`/ms; connections 1–3: 1/ms |
| burst | 4 | All four: aligned bursts of `hot_burst`/ms |

The default hot burst is 32; at 300 ms these plan 9600, 10500 and 38400 messages
respectively. A separate 128-burst run plans 38400, 39300 and 153600. Two payload
sizes are 100 and 4096 bytes. Those are synthetic offered schedules, not achieved
capacity or Binance feed representations. The generic wire exercise applies to
both transport products but does not validate Spot SBE or USD-M JSON decoding.

There is one source OS thread/current-thread runtime. Each source task has a bounded
32-event yield. Each data event feeds at most 32 already-due frames from the same
burst and flushes once; it never waits for future scheduled messages to fill a batch.
The source write threshold is 128 KiB, maximum write storage 512 KiB, initial read
buffer 4096, and incoming control frame/message limits 128 bytes. This generator,
TCP backpressure, timers, allocation and shared-host scheduling can limit achieved
offering. Record send lateness and last-send/dequeue offsets; do not infer sustained
the nominal rate from a schedule that took longer to deliver. No omission correction
or hypothetical samples are inserted for unsent messages; partial counts are explicit.

Every connection has 2048 SPSC slots, a queued backing budget of
`2048 * payload_bytes`, a 16384-byte initial read buffer, logical frame/message limit
equal to payload size and 4096-byte maximum write buffer. Total queued backing is
819200 bytes for four 100-byte sources or 33554432 bytes for four 4096-byte sources.
Queue slots, transport buffers/allocator capacity, kernel socket storage and sample
arrays are additional. The [transport memory gaps](websocket-transport.md#storage-and-allocation-scope)
remain; read-buffer size is not a whole-backing hard cap.

CLI bounds are 1–10000 ms, payload 16–8192 bytes, hot bursts 1–512, reader turns 1–512 messages and
1–1000 us, writers 1–connection count, and at most two million planned samples.
Only the three fixed connection-count scenarios are accepted. Queue backing is thus
at most 64 MiB across four largest-payload connections. Latency arrays are three
u64 values per planned message; source lateness adds one u64. Pings reserve at most
1001 samples per source (one outstanding, at least 20 ms between dispatches, within
the 20 s source deadline). Setup and histogram allocations are measured separately in meaning,
not incorrectly described as steady-state zero allocation.

The writer has a fixed per-source limit of 32 messages/50 us, rotates the first
source each pass, and polls without sleeping. `writer_work_ns` adds a measured-clock
spin per input as synthetic service cost; it is not book-processing work or a cycle
accurate CPU model. Production writer-group acceptance still requires actual
decode/sync/book/publication costs and core placement.

## Timing and evidence semantics

Per connection, JSON contains planned/attempted/completed-flush/processed counts, errors,
sample counts, and nearest-rank p50/p99/p99.9/max for:

- Source dispatch lateness relative to the fixed planned schedule, before payload
  construction/send; this includes generator/runtime delay.
- Plan→complete application receipt, including source lateness, network/framing and
  reader scheduling. The shared process clock avoids cross-host clock assumptions.
- Receipt→writer dequeue, including the independent Bytes copy and SPSC crossing.
- Plan→writer dequeue, measured directly for each input. Do not add stage percentiles.
- Ping→observed Pong RTT, including source send/read scheduling, TCP and reader work.

`sent` counts messages in successfully completed source flush batches. On a failed
flush, some bytes might have reached the peer; this counter is a conservative
completed-operation count, not an acknowledgement or exact on-wire packet count.
Attempted frames and writer-processed counts remain separate for that reason.

Ping RTT is not an isolated reader handler time. Each source sends at most one
outstanding `probe` Ping and requires its Pong before its completion marker. Small
quiet-source and Ping sample counts make extreme quantiles descriptive order
statistics, not reliable p99.9 estimates; always inspect `samples` and repeat/extend.

Queue count/backing peaks are sampled at roughly 1 ms on the writer. They are lower
bounds on true instantaneous peaks. Unknown samples are counted, never called empty
or healthy. This telemetry and clock checks are enabled identically in all timing
runs and have unquantified overhead. It is not an actual retained-allocation peak
or aggregate concurrent high-water mark.

Writers allocate sample arrays before dequeue. Normal writers retain their receiver
after consuming all inputs; they postpone sorting until reader shutdown so sorting
does not disturb another active connection. Management waits for all writer
completion markers and all source data/Pong markers. It then requests reader stop,
joins readers while receivers remain alive, releases writers, and joins source and
writer threads. Setup has a 4 s barrier, load has plan duration plus 4 s, writer has
a 15 s overall limit and source has a 20 s cancellable overall limit. Join failures
are reported as incomplete cleanup, never a successful reuse/termination claim.
The CLI fails and exits rather than activating replacements; this harness is not
a general in-process session manager.

Overload or premature exit sets `success=false` and a nonzero CLI status. It retains
partial counts and timing samples for diagnosis but those samples must never be
presented as successful-workload latency. Cancellation of a source preserves its
counters; an actual source panic can instead leave a missing source entry, which
also fails the run. No dropped increments are silently treated as delivered.

Allocation runs are separate, with `STRAIT_PROFILE_ALLOCATIONS=1`. Existing System
allocator counters cover all threads/setup/load/cleanup, including source payload
creation and sample/histogram storage, with requested allocation/reallocation/free
bytes. Counts are not reader-specific or per-update budgets; disabled counters in
timing runs are not zero-allocation evidence. CPU and RSS require an external
resource sample. Per-thread CPU, idle/headroom, stacks, syscalls, kernel memory,
allocator peak backing and production-host placement remain measurement gaps.

Main summary objects remain alive when allocation counters are reported, so
allocated-minus-freed is not a complete post-process cleanup/zero-retention proof.

## Initial measurements

Environment: Darwin 24.6 x86_64, Rust 1.97.1, default release settings, eight reported
logical CPUs. Physical topology/CPU model were unavailable (`sysctl` denied), and
neither SMT isolation nor affinity is verified. All threads are unpinned. Numbers
include normal probe clock/sampling overhead, with allocation counters disabled.
No agreed reference host, numerical acceptance budget or TLS/book integration exists.

An exploratory generator flushed every frame at burst 128. Its four-source,
300-ms schedule took roughly 1.2–1.5 s at the base reader budget. Its substantial
source lateness made it unsuitable for selecting reader groups. Those 43 results
are retained at `/tmp/strait-ws-multi-initial/`, not combined with the final generator.
No before/after transport optimization claim follows from that harness correction.

The final bounded-batch generator was run at bursts 32 and 128, each with two rounds,
all three scenarios/two payload sizes, both layouts, two additional reader-turn
settings, four-writer and synthetic-work cases. Each matrix has 43 runs: 40
uninstrumented normal runs, two separate allocation runs and one intentional
overload. In each matrix all 42 normal/resource runs delivered their complete plans;
the overload failed with QueueCount and retained partial evidence. Raw reports and
source hashes are in `/tmp/strait-ws-multi-final32/` and
`/tmp/strait-ws-multi-final128/`.

Selected four-source aligned-burst, 4096-byte results, 32-message/50-us reader budget,
no synthetic writer work. Each cell lists round 0 / round 1. Queue and plan values
are the maximum of the four **per-connection** p99.9 values, not an aggregate p99.9;
Ping values are the maximum observed RTT over the four sources.

| Hot burst | Readers | Writers | Queue p99.9, us | Plan→dequeue p99.9, ms | Ping max RTT, ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 32 | Shared | 1 | 29.3 / 46.4 | 2.97 / 2.79 | 0.674 / 0.550 |
| 32 | Dedicated | 1 | 219.9 / 65.9 | 3.79 / 2.70 | 1.052 / 0.804 |
| 128 | Shared | 1 | 44.2 / 58.3 | 50.09 / 40.96 | 3.946 / 5.890 |
| 128 | Dedicated | 1 | 42.5 / 50.1 | 3.41 / 4.22 | 1.156 / 1.480 |
| 128 | Shared | 4 | 82.2 / 182.4 | 48.87 / 74.88 | 5.037 / 4.875 |
| 128 | Dedicated | 4 | 1559.4 / 135.5 | 12.12 / 3.77 | 2.896 / 1.681 |

At burst 32, both base layouts complete around 300 ms. At burst 128, shared-reader
base runs take 340/339 ms, versus dedicated 301/302 ms. Source lateness maxima are
47.03/37.71 ms versus 3.00/4.19 ms; source/reader/network backpressure attribution
requires CPU/kernel profiles. This is evidence for testing isolation at high load,
not proof that the reader alone caused all pre-receipt delay or a production limit.

The single-connection shared/dedicated cases create the same topology and serve as
a noise control. Even there one 32-burst shared-labelled run has approximately
50 ms plan→dequeue p99.9 with 48 ms source lateness, despite a 23-us queue p99.9.
Do not suppress that host/source outlier or interpret the layout label as its cause.
More reader threads did not consistently help low-load queues; four busy writers
also did not reliably improve these raw-input workloads.

In 128-burst/1-us synthetic writer-service runs, dedicated readers have approximately
1.18–2.59 ms worst-connection queue p99.9, versus shared 0.061–0.253 ms. Their
plan→dequeue values are approximately 3.52–4.72 ms versus 3.62–7.56 ms. Looking only
at the shorter queue interval would obscure pre-receipt delay and burst alignment.
The synthetic service and unpinned host prevent attributing this to actual books.

Reader-turn sweeps at 8/10, 32/50 and 128/200 do not establish a universal winner.
Quiet-source short-run samples number only 300 each, making p99.9 effectively the
maximum. Longer quiet-source comparisons supplement them below; production turn
and grouping settings remain provisional.

### Longer quiet-neighbor tail check

Four additional 10-second mixed runs alternate shared/dedicated/dedicated/shared,
4096-byte payloads, hot burst 32, one writer and reader budget 32/50. Each delivers
320000 hot inputs and 10000 for **each** of the three quiet connections, with clean
joins and complete source/admission/processing. This gives each quiet p99.9 ten
upper-tail samples rather than one maximum from 300 samples.

| Readers / round | Worst quiet queue p99.9, ms | Worst quiet plan→dequeue p99.9, ms | Maximum Ping RTT, ms |
| --- | ---: | ---: | ---: |
| Shared / 0 | 24.149 | 120.294 | 149.740 |
| Dedicated / 0 | 17.024 | 111.119 | 76.878 |
| Dedicated / 1 | 27.143 | 128.793 | 127.088 |
| Shared / 1 | 3.957 | 45.578 | 37.219 |

Both layouts show substantial long-tail excursions on this host. Source lateness
maxima are respectively 143.100, 115.322, 132.869 and 51.491 ms, so pre-receipt
delay is also material. Neither the microsecond short-run queue results nor extra
reader threads establish sustained low-tail behavior. There is no attribution to
thermal throttling, kernel scheduling or one specific code path without profiles.
These adverse measurements are retained, not trimmed as outliers or declared a
passed latency budget. Only correctness/delivery passed; latency acceptance is
incomplete on an uncontrolled host with no agreed reference budget.

Reproduce with the CLI above, `mixed <layout> 1 10000 4096 32 50 0 32`.
Raw reports: `/tmp/strait-ws-multi-quiet-{shared,dedicated}-r{0,1}.log`.

### Allocation and process resource samples

Separate instrumented runs use four aligned 32-burst, 4096-byte sources for 1000 ms:
all four variants delivered all 128000 messages. Resource command, substituting
layout and writer count:

```sh
STRAIT_PROFILE_ALLOCATIONS=1 /usr/bin/time -l target/release/examples/ws_multi_profile burst shared 1 1000 4096 32 50 0 32
```

| Readers | Writers | Process user / system s | Wall s | Max RSS bytes | Alloc / realloc / free calls | Allocated / freed requested bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | 1 | 1.26 / 0.20 | 1.03 | 8527872 | 256454 / 80 / 256446 | 1054800774 / 1054798694 |
| Dedicated | 1 | 1.36 / 0.31 | 1.03 | 8392704 | 256590 / 82 / 256582 | 1054933964 / 1054931884 |
| Shared | 4 | 4.33 / 0.27 | 1.03 | 7929856 | 256478 / 83 / 256470 | 1054802757 / 1054800677 |
| Dedicated | 4 | 4.34 / 0.35 | 1.03 | 8658944 | 256613 / 85 / 256605 | 1054935915 / 1054933835 |

The larger process CPU consumption with four busy-polling writers is measured;
per-thread CPU/headroom remains unknown. Requested allocation totals near 1.05 GB
are cumulative churn, including source creation and independent client copies,
not simultaneous memory. RSS is process-wide and excludes kernel socket storage.
Neither sample proves memory plateau or allocator peak backing bounds.
Raw outputs: `/tmp/strait-ws-multi-resource-{shared,dedicated}-w{1,4}.{log,time}`.

### Overload is not a fast result

The 32-burst deliberate 1-ms/input writer overload planned 9600 messages, attempted
and completed source flush for 2144, admitted 2114 and processed 66. The queue retired
with QueueCount; source reset and writer retirement remain recorded. The 128-burst
overload planned 38400, completed source flush for 2176, admitted 2064 and processed
16. Neither contributes a successful-workload latency number. This verifies the
probe cannot hide missing delivery behind fast surviving samples.

### Current decision

Retain shared and dedicated reader layouts as explicit experiment settings. Shared
readers are a functional local baseline, with no accepted low-tail guarantee even
at the lighter load; high-burst results
justify carrying dedicated readers into reference-host tests. Group raw-input writers
before assigning a busy-polling writer to every connection; these measurements do
not justify that core cost. Leave production grouping and 32/50 turn selection open
until actual Spot/USD-M decode/sync/book work, sustained load and isolated-core tests
can establish their constraints. This implements the comparison, not a blanket policy.

## Correctness and review

The example's two smoke tests exercise shared/dedicated readers with one/four
writers, check independently specified mixed-plan delivered counts and observed
Pongs, and force overload to verify failure plus partial source/writer evidence.
They assert semantics and cleanup, not timing thresholds. Existing transport faults
remain applicable. Run `cargo test --locked --example ws_multi_profile` with local
loopback socket permission. The regular all-target suite includes these tests.

Contract/performance/security review is scoped to this experiment and its scripts.
The sole consumer for each queue stays in one writer group; neither generator nor
management mutates a book. No new unsafe code or production interface is introduced.
TLS, real feed parsing, publication/freshness, retry/recovery, long-running retention,
physical-core isolation and supported operating budgets are outside these results.
Do not select a production grouping policy or call either layout universally optimal
from this unpinned host alone.

Formatting, all-target/all-feature Clippy with warnings denied, 62 correctness tests,
doc tests, rustdoc with warnings denied and all-target/all-feature benchmark
compilation passed. Local Markdown targets/anchors and whitespace were checked.
No demonstrated new ownership or failure-delivery violation was found in this
experiment scope. Timing acceptance, long-duration memory plateau, fault/recovery
load, per-thread CPU/headroom, stack/kernel profiles and reference-host reproduction
remain evidence gaps. The tests/short and longer load runs do not certify production
readiness. No production grouping or numerical budget was silently changed.
