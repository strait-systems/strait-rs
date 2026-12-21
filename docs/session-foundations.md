# Session Foundations: Scope and Initial Evidence

## Implemented boundary

`connector::session` supplies transport-independent, single-attempt primitives:

- Nonzero connection generations with checked successor/exhaustion.
- A lifecycle owner with checked forward transitions, stop completion, sticky first
  failure, and watch-based observation. Owner disappearance is unusable unless
  shutdown was completed. The primitive itself does not spawn/join tasks; the
  [transport layer](websocket-transport.md) now owns single-attempt socket execution.
- A preallocated FIFO with one non-cloneable sender and receiver. Queue item count
  and trusted retained-backing charges are bounded separately from message length.
  Payloads are now immutable Bytes-backed values; see [migration evidence](bytes-payload.md).
  Queue slot storage, reader-local assembly, and an input currently being submitted
  are separate resources; transport input limits must apply before constructing it.
- Complete-message receipt timestamps, residence calculation, coherent queue
  count/bytes/oldest receipt observations, and generation rejection.
- Sticky queue failure plus independent asynchronous notification. Overflow fences
  further dequeue; pending failed-generation messages are not successful deliveries.
- A caller-owned periodic watchdog using one timer, missed-tick skipping, and
  independent terminal wakeup. It reports queue backlog only, including `Unknown`
  on missed sampling; no state establishes feed freshness.

The lifecycle and queue are separate primitives. The single-attempt transport now
propagates queue failure to lifecycle status and fences on lifecycle failure; the
future product writer must gate input acceptance and invalidate its views accordingly.
Callers must retain/poll supervised futures and check status
between bounded data turns. `QueueMonitor::retire` fences with a transport
cause; `retire_with` preserves a specific sticky cause. No automatic acknowledgement, replacement generation, retry or reconnect is
implemented, so this is not a complete supervisor.

The FIFO uses `rtrb` 0.4.0 fixed-capacity SPSC storage. `try_push` and `try_pop`
are synchronous, nonblocking operations. Existing `push`/`pop` await syntax remains
compatible through immediately-ready futures; no data operation suspends. An empty
pop returns `None`. Input-arrival waiting is not implemented: an asynchronous consumer
would need lost-wakeup-safe notification. The selected polling consumer needs none.
No production busy-polling or dedicated-core requirement is introduced.

## Queue ownership and synchronization

Only the sender owns the ring producer and only the receiver owns the ring consumer.
Neither endpoint is cloneable; the underlying crate prevents sharing endpoint
references across threads. The monitor owns neither endpoint and never reads payload
storage. Snapshot and control inputs must use independent paths rather than create
another producer. Routing several readers to one writer needs distinct input rings.

The ring rejects full writes and never overwrites a required increment. One atomic
byte reservation charges `Payload::retained_bytes()` before publishing; known Vec
capacity or boxed/static length establishes provenance, preserved across slices.
Failed admission rolls
it back. The receiver releases the charge after popping. A concurrent reservation
can conservatively include a just-popped payload until that release. Configuration
bounds the byte limit to half `usize::MAX`, so a sole producer's temporary reservation
cannot wrap. Configuration also checks ring storage layout arithmetic. Setup
allocations remain subject to allocator OOM behavior; this is not a recoverable-OOM
promise for the dependency's infallible constructor.

### Monitoring ordering

A preallocated atomic timestamp side array parallels ring slots. Timestamps encode
checked signed nanoseconds relative to setup (approximately +/-292 years), supporting
inputs captured before setup as well as after it. Unsupported ranges fail explicitly.
Only the producer writes timestamps. Each endpoint owns its own monotonic message
and cumulative-byte totals and publishes a revision: odd before mutation, even after
metadata commit. Count/byte/revision exhaustion retires the generation instead of
wrapping. Slot indices explicitly cycle within configured capacity.

All snapshot metadata accesses use SeqCst ordering. A monitor reads both revisions,
counts, byte totals and the oldest slot's timestamp, then rechecks both revisions.
It accepts only unchanged, even revisions; therefore no successful sample crosses a
metadata mutation in the single total order. A reused slot is protected by the same
revision check, with no counter ABA because exhaustion is checked. A bounded attempt
returns `Unknown` on overlap or if caller time predates the sampled input. It never
spins, blocks endpoints, removes an input, or mistakes missing evidence for freshness.
Continuous mutation can keep observations Unknown; detecting persistent missing
monitoring evidence is a supervisor integration policy, still to be implemented.

This metadata protocol is separate from the crate's ring payload publication.
Tests inject complete enqueue/dequeue operations between each snapshot read, test
in-progress revisions, counter exhaustion and slot reuse, and stress a two-slot ring
with concurrent producer, consumer and monitor. These are SeqCst interleaving and
stress tests, not an exhaustive model of every crate-internal memory operation.
No unsafe code was added to the production wrapper.

Failure notification remains independent and sticky. A push future owns an admission
guard before first poll; dropping it unpolled retires the source. Once polled, push
has no suspension point. Dropping a pending pop has not consumed data. Operations
already executing can finish across external retirement, so the writer must check
source status before accepting book work. No payload clone, per-update formatting
or ring capacity growth is performed. Pending payload reclamation occurs when the
last ring endpoint drops; monitor lifetime does not retain the ring payloads.

### Dependency choice and review

[rtrb](https://docs.rs/rtrb/0.4.0/rtrb/) provides the required fixed-capacity SPSC
ownership and full/empty errors without a bespoke unsafe ring. Crossbeam ArrayQueue
is MPMC; Tokio bounded channels include different scheduling behavior. Neither was
measured as a competing ring in this change; no global-best-crate claim is made.
The previous Mutex implementation remains the measured local baseline.

Version 0.4.0 is pinned in Cargo.lock and Cargo.toml, with default `std` feature,
MIT/Apache-2.0 licensing, declared Rust 1.38 minimum, no normal transitive dependencies,
build script or procedural macros. Its payload storage uses internal unsafe code;
we rely on the published safe exclusive-endpoint API and do not expose raw slots.
`cargo-deny` is unavailable locally, so advisory/license/source automation must run
in existing security CI. No advisory pass is claimed. Rust 1.88 is not installed
locally; the repository's MSRV CI remains necessary.

## Reproduction

Synthetic fixture: byte value `7`, payload capacities 128 and 4096 bytes; 64 queue
slots, 262144 retained payload bytes, 4096 maximum message length. A single thread
pushes, samples the monitor and pops, recycling the same payload allocation. Two
monotonic clock reads are included per iteration. Criterion includes a current-thread
runtime block_on per iteration; the allocation probe runs its loop inside a single
current-thread block_on. No socket is involved. It is closed loop and supplies no
consumer-facing percentile or sustained offered-load capacity evidence.

```sh
cargo bench --locked --bench session_queue -- --warm-up-time 1 --measurement-time 2 --sample-size 20
cargo run --locked --release --example session_profile -- 2
/usr/bin/time -l target/release/examples/session_profile 2
```

For a CPU sampling attempt after building the release example:

```sh
target/release/examples/session_profile 5 > /tmp/strait-session-profile.log &
strait_probe_pid=$!
sample "$strait_probe_pid" 1 -file /tmp/strait-session-cpu.sample
wait "$strait_probe_pid"
```

The profile example reuses the existing Spot probe's System-delegating counting
allocator with the same safety contract. It measures setup, warmed operations and
pending-payload cleanup separately. Only this development executable uses allocator
instrumentation. Criterion runs without that instrumentation; the two programs are
not an instrumentation-overhead comparison.

## Historical Mutex baseline

Recorded for the first implementation on top of base commit
`a9923d1a3bb9a1acc3dff3ca59cb6c1f68fb81ff`, with the existing documentation edits
retained. No previous queue implementation exists for a before/after comparison.
Environment: Darwin 24.6.0 x86_64, Rust 1.97.1, default Cargo bench/release profiles,
no affinity or CPU flag changes, no runtime worker threads. CPU model/memory sysctl
queries were denied in this sandbox; power/background-load settings are uncontrolled.
This development machine is not an agreed performance reference environment.

The results in this section describe the previous Mutex implementation, not the
current SPSC ring. Earlier try-lock and intermediate async queue runs are not
comparable baselines: the synchronization policy and benchmark runtime changed.
Some early benchmark/probe runs overlapped builds or profiling and are excluded.
No regression or improvement claim is made from those runs.

CPU sampling could not attach to the process in the sandbox. A `/usr/bin/time -l`
attempt reported user/system/real totals but exited with an error querying
`kern.clockrate`; it is incomplete resource evidence. No successful CPU stack
profile, syscall trace, hardware counters or idle-load profile is available. Peak
live allocation tracking and copied bytes are not instrumented by the probe.

Local raw artifacts use `/tmp/strait-session-*`; Criterion artifacts are under
`target/criterion/`. They are local, disposable outputs, not uploaded evidence.
Final isolated runs used the documented Criterion command with
`--save-baseline final_1` and `--save-baseline final_2`, respectively:

| Payload | Run 1 estimate [95% CI], ns | Run 2 estimate [95% CI], ns |
| --- | --- | --- |
| 128 bytes | 511.91 [509.17, 516.25] | 514.21 [512.47, 515.88] |
| 4096 bytes | 532.59 [518.23, 564.97] | 519.15 [517.11, 521.68] |

These are Criterion iteration-time estimates, not message latency p99/p99.9. The
4096-byte case varied between runs; no comparison to a different implementation or
supported-capacity conclusion follows.

Final allocation probe (same fixture/configuration, setup then one warm-up operation):

| Payload | Operations | Elapsed | Alloc / realloc / free | Allocated / freed bytes |
| --- | ---: | ---: | --- | --- |
| 128 bytes | 7285000 | 2.000050 s | 1 / 0 / 0 | 64 / 0 |
| 4096 bytes | 7311000 | 2.000095 s | 0 / 0 / 0 | 0 / 0 |

Setup measured 3 allocations totaling 3400 / 7368 bytes. Cleanup measured 1 allocation
of 64 bytes and 5 frees totaling 3528 / 7496 bytes. The 64-byte allocation in the first
warmed case has not been attributed; this run does not support a blanket
zero-allocation claim. The probe includes runtime work reached by the async loop.
Cleanup is explicitly not allocation-free.

Formatting, Clippy with warnings denied, all-target tests (14 unit + 18 protocol
tests), doc tests, rustdoc with warnings denied, and all-target benchmark compilation
passed. CI's existing all-target benchmark build discovers the added target; no
workflow changes were needed.

## SPSC replacement results

The pre-change source was copied before editing, preserving the existing dirty tree.
It is retained as benchmark-only [Mutex reference](../benches/support/mutex_queue.rs).
The same benchmark executable now runs both implementations, with identical 64-slot,
128/4096-byte recycled-payload workloads, two timestamps, monitor sampling on every
operation and a current-thread `block_on` per iteration. No product decoding is
involved; neither Spot nor USD-M integrated capacity is tested.

Commands for the two final paired runs:

```sh
cargo bench --locked --bench session_queue -- --warm-up-time 1 --measurement-time 2 --sample-size 20 --save-baseline spsc_paired_final1
cargo bench --locked --bench session_queue -- --warm-up-time 1 --measurement-time 2 --sample-size 20 --save-baseline spsc_paired_final2
cargo run --locked --release --example session_profile -- 2
```

| Payload | Run | SPSC estimate [95% CI], ns | Mutex estimate [95% CI], ns |
| --- | --- | --- | --- |
| 128 bytes | 1 | 470.62 [468.87, 472.55] | 527.31 [521.62, 534.69] |
| 4096 bytes | 1 | 470.72 [469.00, 473.16] | 541.70 [537.79, 546.50] |
| 128 bytes | 2 | 583.65 [559.41, 626.88] | 646.44 [636.87, 657.72] |
| 4096 bytes | 2 | 553.96 [547.61, 562.17] | 689.24 [682.74, 697.04] |

SPSC cost was lower within each run, but absolute values drifted materially between
runs on the uncontrolled development host. This supports retaining the requested
SPSC structure as the component candidate; it establishes neither a fixed percentage
gain nor optimal crate choice, cross-thread tail latency, or production acceptance.
The initial before-edit benchmark and additional intermediate runs are in
`/tmp/strait-spsc-before.log` and `/tmp/strait-spsc-*`. Final paired logs use
`/tmp/strait-spsc-paired-final{1,2}.log`; Criterion retains the named baselines.

Final SPSC allocation probe:

| Payload | Operations | Elapsed | Alloc / realloc / free | Allocated / freed bytes |
| --- | ---: | ---: | --- | --- |
| 128 bytes | 9387000 | 2.000045 s | 0 / 0 / 0 | 0 / 0 |
| 4096 bytes | 9467000 | 2.000203 s | 0 / 0 / 0 | 0 / 0 |

Setup measured 5 allocations totaling 4280 / 8248 bytes, versus the historical
Mutex probe's 3 allocations totaling 3400 / 7368 bytes. The SPSC choice increases
fixed setup storage, including the timestamp side array and separate ring allocation.
Cleanup measured 1 allocation of 64 bytes and 6 frees totaling 4344 / 8312 bytes.
The zero warmed counts apply only to the recycled-payload single-thread probe;
notification, payload creation, contention/wakeup, transport and cleanup are outside
that claim. Raw allocation output: `/tmp/strait-spsc-allocation-final.log`.

Final validation passed formatting, Clippy with warnings denied, all-target tests
(17 unit + 18 protocol tests), doc tests, rustdoc with warnings denied and all-target
benchmark compilation. The two-slot concurrent test checks 20000 messages over
10000 ring-capacity cycles, including concurrent monitor reads. This is a finite
correctness stress test, not a long-running soak or independent-arrival latency test.
No definite ownership, bounds or no-silent-drop violation was identified in the
implemented wrapper. The measurement and integration gaps below remain open.

## Review and acceptance status

Contract/security review found no book ownership or numeric conversion changes,
network trust boundary changes, or new unsafe production wrapper code. The pinned
ring dependency and atomic metadata introduce the review obligations described above. Tests cover lifecycle order/failure persistence, owner loss,
generation exhaustion, stale-generation rejection, FIFO order, count/byte/size limits,
clock reversal, endpoint loss, admission cancellation, concurrent monitoring,
independent terminal notification, and watchdog observation without new arrivals or dequeue progress.

Evidence is **incomplete**. Successful CPU profiling, wakeup integration,
independent-arrival load and allocation/reclamation under contention, watchdog detection distributions, and
transport/fault/soak evidence are missing. There are no book, view publication,
product-specific subscription, socket, global admission or retry acceptance results.
The implementation is a foundation for the next slice, not production-ready session
supervision or an accepted high-frequency capacity claim.
