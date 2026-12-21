# Spot freshness prototype

Spot writer now separates sequence validity (`Following`) from local freshness
(`Unknown`, `Fresh`, `Stale`). This is status/timing infrastructure, not immutable
book publication or a production acceptance claim. USD-M integration remains deferred.

```mermaid
flowchart LR
    Q[Depth SPSC] --> W[Single writer]
    B[Writer-owned recovery buffer] --> W
    W --> T[Periodic monotonic watchdog]
    T --> S[Bounded watch status: timing evidence]
    F[Independent source failure fence] --> O[Observer at use time]
    S --> O
    O --> R[Unknown / Fresh / Stale]
```

## Policy and ordering

`writer::Config::freshness` is mandatory explicit configuration. Fixture settings
are development workloads, not recommended exchange deployment thresholds. Quiet
symbols need an inactivity policy appropriate to feed behavior; inactivity does
not prove a lost exchange update. Ping/Pong and snapshot responses do not refresh
depth timing. No exchange-to-consumer age guarantee follows from local timestamps.

| Limit | Meaning |
| --- | --- |
| `backlog_age` | Oldest queued/buffered depth age above which status is Stale |
| `inactivity` | Age of last committed depth's reader timestamp above which status is Stale |
| `catch_up_timeout` | Continuous detected backlog episode allowed before invalidation |
| `inactivity_timeout` | Maximum age of last committed depth, or writer startup if none, before invalidation |
| `check_interval` | Writer watchdog sampling interval, including idle turns |
| `observation_timeout` | Maximum age of writer timing evidence accepted by a reader |

All limits are nonzero with representable deadlines; inactivity timeout exceeds
inactivity and observation timeout is at least the check interval. Backlog stale
threshold must be below the existing hard `max_update_age` safety limit. That hard
limit, queue overflow, gaps, transport failures and recovery limits still invalidate
immediately; a catch-up interval does not override them. Configure those independent
limits coherently if a longer catch-up window is required.

Only successfully committed new depth updates advance `last_applied_received_at`, using the
reader's original monotonic receive timestamp. Duplicate depth, stale generations
and snapshot installation cannot renew freshness. Replay preserves original timestamps.
Sequence changes, mutation and timestamp advancement remain on the sole writer.

Each writer loop checks whether a sample is due, including no-arrival turns. A due
sample reads the existing bounded non-retrying queue monitor and the recovery buffer
front, checks deadlines, and publishes fixed-size timing evidence through the existing
Tokio watch status. The monitor's overlapping-operation result yields `Unknown`;
it never guesses the queue is empty. An uncertain sample cannot clear an observed
backlog episode. No new task, timer registration, dependency, unsafe code, custom
atomic publication, payload clone or book clone is introduced.

Short stale episodes continue ordered processing. A known fresh backlog sample
clears the backlog episode; subsequent committed recent data can restore Fresh.
Persistent backlog or inactivity returns `WriterError::Age`, fences the generation
and enters the existing supervisor join/backoff/rebuild path. Detection requires a
scheduled writer turn: approximately one sampling interval plus bounded processing
and scheduling delay, with no hard wall-clock guarantee on a stalled CPU.

## Reading correctly

Call `WriterObserver::freshness_at(Instant::now())` at use time. It reads the current
independent failure fence before evaluating timing. `Bootstrap::status()` and
`Supervisor::writer_status()` also obtain current fenced status; call the returned
status's `freshness_at(now)` immediately. `Following` by itself is never enough.

A cached `WriterStatus::freshness_at(now)` rechecks the precomputed validity deadline,
but cannot discover a new external failure after that snapshot was obtained. It is
not an alternative to re-reading the observer's current fence. Future published book
handles must preserve that live invalidation check, cycle/version identity, immutable
storage and consumer-age policy; those handles are not implemented here.

Invalid or stopped status is Stale/Invalid. Unsynchronized status is Unknown/Syncing.
Following without usable timing is Unknown. A watchdog-first expiry is Stale/Watchdog,
old backlog is Stale/Backlog, old committed input is Stale/Inactivity; only passing all
checks is Fresh. Future or backward local time fails conservatively. Age comparisons
use `>`; watchdog sampling becomes due at `>= check_interval`.

Status updates happen at the configured sampling rate rather than each depth update.
This can conservatively retain an older timestamp or backlog sample until the next
sample. Re-evaluating at use time ages that evidence forward, never makes it younger.
Snapshot arrival cannot make a book Fresh before a new depth action commits.

`request_stop()` on the recovery writer thread handle now retires the source fence before
signalling the loop. Full data queues cannot delay this invalidation. Explicit join
is still required; signalling stop is not proof of thread exit.

## Validation and reproducible measurement

Correctness tests include injected monotonic times for Fresh/Stale/Unknown,
consumer lag, stalled watchdog evidence, clock errors, backlog catch-up and persistent
backlog, missing timing, and invalidation. Actual OS-thread tests check idle stale
transitions, new-data recovery, duplicate non-renewal, immediate cancellation fence,
and no-arrival reconnect deadlines with an early injected snapshot and while awaiting a snapshot. Existing
independent reference-book, snapshot/replay and local WebSocket fault tests remain
applicable.

```sh
cargo test --locked --all-targets --all-features
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --doc --all-features
RUSTDOCFLAGS='-D warnings' cargo doc --locked --no-deps --all-features
cargo bench --locked --no-run --all-targets --all-features
cargo bench --locked --bench spot_writer -- 'spot_(writer/.*batch32|freshness)' --warm-up-time 1 --measurement-time 1 --sample-size 10
cargo run --locked --release --example spot_writer_profile -- 10000
```

The component benchmark covers fixed-fixture small/large decode-sync-book batches
and the separate consumer evidence check. The allocation probe includes the actual
SPSC writer thread (watch sampling, payload reclamation, cancellation and join) and
separates setup/steady work/cleanup. It is a closed-loop resource probe, not capacity
or end-to-end tail latency evidence. Sampling incurs clock reads every writer turn,
queue-monitor atomic reads and watch-lock/notification work at the configured rate;
these costs are not assumed free or syscall-free.

### Initial local evidence · 2026-10-22

Environment: x86_64 macOS Darwin 24.6.0 development machine, rustc 1.97.1,
release profile, unpinned threads, background load/power not controlled. Baseline
is the pre-freshness dirty working tree (existing work preserved), with the release
benchmark executable retained as `/tmp/strait-writer-before-freshness` before rebuild;
HEAD alone does not reproduce either complete worktree. Three alternating baseline /
candidate runs, each 1s warmup, 1s measurement, 10 samples, ran without concurrent
compilation. Fixtures and 32-input batch boundaries are unchanged.

Criterion confidence intervals per **whole 32-input batch**:

| Workload | Baseline runs 1 / 2 / 3 | Candidate runs 1 / 2 / 3 |
| --- | --- | --- |
| 3 changed levels | 6.809–6.918 / 6.829–6.931 / 6.717–7.268 µs | 7.624–7.850 / 6.765–6.956 / 6.761–6.951 µs |
| 128 changed levels, 10,000-level snapshot | 286.72–300.09 / 261.82–265.18 / 260.41–266.17 µs | 283.19–290.62 / 260.36–264.16 / 261.49–264.21 µs |
| Pure use-time evidence check, new component | n/a | 23.75–30.35 / 20.12–20.29 / 20.51–21.13 ns |

The first small-case candidate is slower; subsequent pairs overlap. This is
inconclusive evidence of a stable regression or improvement on an uncontrolled
machine, not a latency acceptance pass. The pure evidence check excludes watch
reads/failure fencing, clock acquisition and async notification. Core batches do
not include watchdog sampling; the separate real-thread probe includes sampling.

Final 10,000-operation allocation/CPU probe:

| Phase | Elapsed | Allocations / reallocations / frees | Allocated / freed bytes |
| --- | --- | --- | --- |
| Pure freshness evaluation | 0.347 ms | 0 / 0 / 0 | 0 / 0 |
| Small core decode-sync-book | 2.707 ms | 0 / 0 / 0 | 0 / 0 |
| Large core decode-sync-book | 87.490 ms | 0 / 0 / 0 | 0 / 0 |
| Large core with level churn | 146.149 ms | 0 / 0 / 0 | 0 / 0 |
| Small SPSC handoff/apply/reclaim | 5.659 ms | 7 / 0 / 10,001 | 448 / 1,620,000 |
| Small thread stop/join/cleanup | 1.216 ms | 2 / 0 / 27 | 128 / 1,612,492 |
| Large SPSC handoff/apply/reclaim | 89.189 ms | 8 / 0 / 10,001 | 512 / 21,620,000 |
| Large thread stop/join/cleanup | 1.330 ms | 2 / 0 / 27 | 128 / 1,612,492 |

The actual-thread nonzero allocations remain unattributed without allocation stacks;
no warmed whole-thread zero-allocation or leak/plateau claim is made. The probe's
setup and owner cleanup records are retained in the raw log. Payloads are reclaimed
on the writer; the pure-core fixture intentionally retains inputs until cleanup.

`/usr/bin/time -l` for the full process (including setup, fixture construction and
cleanup): 1.08s wall, 0.44s user, 0.02s system; max RSS 42,377,216 bytes;
582 involuntary context switches; 2,838,729,046 instructions and 1,715,886,863 cycles.
These are process totals, not per-thread headroom or attributable syscall categories.
The sandbox denied `time`'s sysctl read on an initial probe; the final probe above
ran with the authorized local profiling permission and exited successfully.

Temporary raw logs: `/tmp/strait-freshness-baseline-r{1,2,3}.log`,
`/tmp/strait-freshness-candidate-r{1,2,3}.log`,
`/tmp/strait-freshness-profile-final.log`,
`/tmp/strait-freshness-final-tests.log`, `/tmp/strait-freshness-clippy.log`.

Validation: 100 correctness tests pass across all targets/features; Clippy with
warnings denied, formatting, rustdoc with warnings denied, doc tests, benchmark
builds and local link/fence checks pass. No Mermaid renderer validation was run.
Contract/security review found no demonstrated in-scope ownership, sequence,
fencing or capacity violation. No dependency/unsafe changes were introduced by
this freshness slice. Supervisor stable-counter reset now additionally requires
current local Fresh evidence, alongside existing Following/progress/stable-duration
requirements; TCP establishment cannot reset it.

Evidence remains incomplete for production: no immutable publication, consumer
book/version correlation, exchange-age claim, USD-M integration, Linux core-isolated
reference runs, end-to-end p99/p99.9, measured watchdog delay under sustained/burst
load, multi-instrument interference, idle per-thread CPU/headroom, syscall-category
profile, allocation stacks or long fault/soak plateau. `cargo-deny` remains unavailable;
no advisory scan was performed, and no dependencies were added in this slice.


## Supervisor actively detects a stalled writer

The manager's existing `Supervisor::poll(now)` now checks writer evidence before
its phase-specific stable-stream logic, including Initializing/Bridging. A sample
older than `observation_timeout` triggers `Cause::WriterWatchdog`. If no sample has
ever been published, the attempt's startup timestamp is the fallback anchor. A
sample timestamp newer than the caller's poll timestamp can arise from concurrent
writer progress; it has zero elapsed age rather than being a stall. Global manager
clock regression remains handled by the existing clock-failure path.

Detection retires the independent source fence with `Failure::Deadline` before
requesting stop and enters Joining with a pending bounded retry. The internal stop
signal's Cancelled cause cannot replace that first failure. There is no extra task
or OS thread; the caller must keep polling on the management plane. Detection delay
includes manager poll cadence and scheduling, and no check can execute while the
manager itself is stalled.

Both OS threads must be joined before replacement. If a writer cannot exit, the
existing join deadline marks the overdue operation, retains ownership/handles and
prohibits replacement. An indefinitely stuck Rust thread is not forcibly killed;
process-level supervision remains external. The reader OS thread first drains its
Tokio JoinSet of depth/snapshot tasks; Bootstrap::join then joins that reader OS
thread and the separate writer OS thread.

Tests include injected-clock startup silence, exact timeout boundary, a concurrent
newer sample, and a local WebSocket attempt in synchronization with no depth or
snapshot result: the manager detects expired evidence, fences it immediately,
remains at one attempt through Joining and reaches Backoff only after old owners
are joined. The test advances manager time to simulate a frozen evidence record;
it does not forcibly suspend an OS thread or prove loaded scheduling delay.

A concurrent permanent protocol/authentication/rate-limit/child/configuration failure
in the joined report takes precedence over a watchdog retry. Cancellation generated
by the watchdog's own stop sequence is expected and does not suppress that retry.
The status read uses the existing watch channel's short read lock; it is not a
wait-free detector of arbitrary lock-holder suspension. No book mutation occurs
under that lock, but hard scheduling/lock-delay acceptance remains unmeasured.

### Active supervisor check evidence · 2026-10-22

This incremental slice passes 103 correctness tests across all targets/features,
Clippy with warnings denied, formatting/diff checks, doc tests, warnings-denied
rustdoc, benchmark builds and local documentation link/fence checks. No demonstrated
in-scope contract/security violation remains after review. No dependencies, unsafe
code, additional thread/task or per-depth forwarding were added. Arbitrary hung
thread termination and production scheduling guarantees remain outside this slice.

On the same unpinned x86_64 macOS / Rust 1.97.1 development environment, two final
alternating pre-change/candidate release runs used 1s warmup, 1s measurement and
10 Criterion samples without concurrent compilation. The whole small synthetic
503/reconnect/stable-progress/cleanup cycle measured:

| Run | Baseline | Candidate |
| --- | --- | --- |
| 1 | 85.943–87.713 ms | 86.256–87.439 ms |
| 2 | 85.365–86.772 ms | 86.299–95.965 ms |

The second candidate has a wider/slower interval. This does not establish a stable
regression or a performance acceptance pass. The workload includes intentional
poll/sleep/stability waits, not per-message latency or worst-case watchdog delay.
Baseline executable preserves the prior dirty tree in
`/tmp/strait-supervisor-watchdog-before`; existing user work was not discarded.
Final raw logs are `/tmp/strait-supervisor-watchdog-{baseline,candidate}-final-r{1,2}.log`.
Earlier exploratory logs overlapping a later build are excluded from these numbers.

The final `spot_supervisor_profile 10` resource probe includes synthetic servers,
both OS threads, sampling and stop/join/report cleanup: small 10 cycles 869.949ms,
5,885 allocations / 390 reallocations / 5,883 frees, 69,516,416 allocated /
69,516,288 freed bytes; large 10 cycles 882.084ms, 5,868 allocations / 411
reallocations / 5,868 frees, 85,032,320 allocated/freed bytes. Each shape completed
20 attempts, 640 final-epoch dequeued inputs and 20 snapshot requests. The small
128-byte residual is unattributed, not evidence of a leak or a memory plateau.
Process totals including warmup: 2.34s wall / 1.77s user / 0.09s system,
6,238,208-byte max RSS, 6,301 involuntary switches, 7,012,715,667 instructions and
6,206,141,053 cycles. Raw profile: `/tmp/strait-supervisor-watchdog-profile-final.log`.
These do not resolve the per-thread, syscall-category, loaded detection-delay,
Linux isolation, long soak and end-to-end tail-latency gaps listed above.

## Policy groups and configuration interactions

`backlog_age` measures pending-input age; `inactivity` measures the receive-time
age of the last applied new update, including when no input is pending. Both are
soft Stale thresholds. `catch_up_timeout` bounds a continuous detected backlog
episode; `inactivity_timeout` is the hard deadline using the same anchor as
`inactivity` (watchdog startup before the first applied update). Hard deadlines
invalidate the writer for outer supervision; they do not perform network reconnects.

`check_interval` schedules writer-local sampling. `observation_timeout` bounds the
age of that evidence at observation, so a stopped writer cannot leave an indefinitely
trusted Fresh result. Neither is a market-data age threshold.

The constructor requires positive, representable durations, `backlog_age` below
`max_update_age`, `inactivity_timeout` above `inactivity`, and `observation_timeout`
at least `check_interval`. These are validity checks, not proof of adequate timing
margin under load. Sampling and scheduling delay affect detection latency.
`max_update_age` may invalidate before either recovery deadline; recovery windows do
not override it. No additional ordering between these independent deadlines is
required. Select their values using representative load and recovery evidence.

API naming: `last_applied_received_at` replaces `last_applied_at` to make the
receive-time anchor explicit; `inactivity_timeout` replaces `reconnect_timeout`
to distinguish the hard no-progress deadline from connection-attempt timeouts.

## Evidence validity deadline

`FreshnessLimits` owns all six policy settings. Evidence contains no policy copy:
`FreshnessLimits::evidence` resolves the earliest deadline from `checked_at +
observation_timeout`, last applied receive time + `inactivity`, and oldest pending
receive time + `backlog_age` (when present). The observer checks that deadline at
use time. Equality is still valid; expiry requires strictly exceeding the deadline.

The expiry reason is fixed by the earliest deadline, with ties resolved as watchdog,
backlog, then inactivity. Unlike the former re-evaluation priority, a later watchdog
expiry does not replace an earlier data-age expiry reason. An old sample cannot
recover without new evidence. Missing timing remains Unknown until the observation
lease expires. Producer-side future timestamps and checked-add overflow return
`WriterError::Age` without generating evidence, allowing the existing writer failure
path to invalidate and notify supervision. A consumer use time before `checked_at`
still produces Clock/Unknown without failing the writer.
Invalid and syncing states, and observation clock regression, remain checked at use.

`FreshnessThresholds` is removed; callers configure `config.freshness` directly.
The producer pays deadline calculation once per sample; observers do not repeat
age arithmetic or need configuration access. This is a responsibility change,
not an integrated performance acceptance claim.

Evidence generation belongs to the policy: the writer calls `limits.evidence(...)`.
`FreshnessEvidence` exposes use-time checking, with no configuration-taking constructor.

Pending timing uses `BacklogObservation::{Unknown, Empty, OldestReceivedAt}` rather than
an optional timestamp plus a sampling flag. `Unknown` cannot establish freshness;
`Empty` confirms no pending input. The watchdog receives queue timing and the
recovery-buffer anchor separately so a known buffered backlog still starts or
continues the catch-up timeout when queue sampling is unknown.
