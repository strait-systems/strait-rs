# Paired Execution Probe

## Implemented scope

`connector::session::execution` now hosts one dedicated reader OS thread with a Tokio
current-thread runtime and one dedicated synchronous polling writer OS thread. The
reader advances multiple synthetic source tasks, each with an exclusive SPSC producer;
the writer fairly polls their consumers. This is a runnable execution skeleton, not
WebSocket transport, a complete session supervisor, book integration or publication.

The source fixture writes source/sequence identifiers and scheduling lateness into a
fixed-size Vec, then moves it into an immutable Bytes-backed Payload before enqueue.
This adds no explicit content copy; actual allocation evidence is kept separately
in [Bytes migration evidence](bytes-payload.md). Writer-owned validation checks every source's expected sequence.
There is no arbitrary consumer callback on the writer. The writer records bounded
samples for the probe instead of pretending a book/view has been produced.

The probe validates 1..64 sources, at most 2000000 total samples, queue count/byte
limits, an aggregate retained-payload budget, timestamp arithmetic and up to 60 seconds
of scheduled work / post-input idle observation. These are harness resource bounds,
not supported production capacity. Ring/metadata storage, runtime/thread resources
and retained sample storage are additional to the payload budget. Production admission
and long-running streaming are not implemented by these finite probe limits.

## Ownership and lifecycle

Both threads acknowledge startup after their required runtime/affinity setup. Sources
start only after the shared start signal. Startup uses an explicit deadline; setup
allocation and OS calls cannot be preempted by that deadline. Failures and stop
requests use independent shared control, never the full data queues. First failure
wins. Reader tasks are aborted and joined on stop, and completed producers remain
owned until shutdown so natural source completion does not masquerade as producer loss.

Reader work yields after bounded message/time turns, independently of the offered
burst size. Writer turns have both count/time limits, check stop between inputs and
sample backlog at a configured interval, including when no new inputs arrive. Queue
age status is not feed freshness. Full instrument inactivity/recovery policies and
consumer-visible invalidation remain future integration work.

`ProbeRun::join` waits only up to the caller deadline. On timeout the owner keeps its
handles for another stop/join attempt. Startup errors after spawning also return an
owner for cleanup. Explicit cancellation can legitimately produce fewer samples and
is reported as `completed=false`; it is not counted as full-workload success. Thread
panic, queue failure or startup failure also produces an explicit failure.

Callers must retain the owner and successfully join to establish reclamation. Drop
requests cancellation but does not prove thread termination; it must not substitute
for joining or be used to discard a timed-out owner. There is no safe forced kill of
an OS thread, and no hard-real-time exit guarantee under OS scheduling stalls. This
probe has only known cooperative source/writer code; arbitrary blocking callbacks,
`spawn_blocking` jobs and unsupervised children are not supported.

## CPU placement and safety

`Placement::Unpinned` is an explicit development mode. Strict `LinuxCores` checks
physical package/core identity from sysfs, rejects selection of the same physical
core, sets each calling thread's affinity and reads it back to require exactly the
requested logical CPU. Unsupported platforms reject strict mode before thread creation.

Affinity does not reserve a physical core. Deployment must separately arrange SMT
sibling usage, IRQs, NUMA placement and competing tasks. The probe does not change
system isolation settings or claim that isolation has been established.

Linux-only libc 0.2.190 is now a direct, pinned dependency; it was already present
transitively in the lockfile. No package version was upgraded. The new unsafe blocks
are confined to setup affinity and thread CPU-clock wrappers: bitset indices are
checked against CPU_SETSIZE, initialized structs have correct sizes/lifetimes, and
return values plus clock ranges are checked. There is no unsafe hot-path ring code
in this wrapper. CPU time is captured only at thread start/exit, not per message.
Linux source compilation, real affinity/readback and CPU-clock behavior remain
unverified locally because only the macOS target is installed. Existing Linux CI
must compile and test these branches; pinned-load acceptance needs reference hardware.
Local cargo-deny and CPU stack/syscall profiling remain unavailable, as recorded in
[primitive evidence](session-foundations.md).

## Reproduction and measurement

```sh
cargo build --locked --release --example session_pair
# Two sources, 10000 messages each, bursts of 10/100 every 1 ms.
target/release/examples/session_pair 10000 10
target/release/examples/session_pair 10000 100
# Idle writer/control behavior, no input.
target/release/examples/session_pair 0 10
# Intentional cancellation; report stop-request-to-join wall time.
STRAIT_PROBE_STOP_AFTER_MS=20 target/release/examples/session_pair 100000 10
# Separate, instrumented whole-lifecycle allocation run.
STRAIT_PROBE_ALLOCATIONS=1 target/release/examples/session_pair 10000 10
# Linux strict mode; replace IDs after inspecting actual CPU topology/availability.
target/release/examples/session_pair 10000 10 READER_CPU_ID WRITER_CPU_ID
```

The example is a runnable load/benchmark harness built by existing all-target CI.
Source scheduling is absolute: burst n is due at origin + n * period, independent of
consumer progress. Overdue work catches up with bounded yields and retains its original
schedule; it is not rescheduled from the previous completion. Planned, attempted and
processed counts are reported. No sample thinning occurs for successfully completed
runs. Inputs lost on failed generations are not successful latency samples.

Each sample correlates source and sequence and reports:

- Schedule-to-receive: synthetic source lateness, including timer/runtime scheduling.
- Receive-to-process: receipt timestamp through admission to writer processing start.
- Schedule-to-process: the sum for that same message, not the sum of percentiles.

Percentiles sort nanoseconds and use index floor((N-1)*p). Writer validation, destruction
and control work contribute to subsequent queueing but there is no book processing,
publication or consumer-view latency measurement. Timer-driven generation is not a
measurement of socket/network readiness. Tokio timer resolution and runtime scheduling
can dominate synthetic arrival delay, which is why it is reported separately.

The instrumented run reuses the existing System-delegating counting allocator's safety
contract in a development-only support module. It includes thread/runtime setup,
payload creation, workload, shutdown and join; the report's sample buffer and owner
are still retained at the measurement endpoint. Thus allocated/freed bytes need not
match. It does not measure a warmed production allocation budget, peak memory or
instrumentation overhead. Normal latency runs keep counting disabled.

## Initial development baseline

Environment: the existing unpinned Darwin 24.6 x86_64 development host, Rust 1.97.1,
default release profile, two OS threads, two synthetic source tasks, two 4096-slot
rings, 128-byte payloads and 1048576 aggregate retained payload bytes. Writer quantum:
32 messages or 50 us per queue; control interval 100 us, queue-age threshold 5 ms,
post-input idle observation 100 ms. Physical topology, affinity and isolation are
not established on this host. This is the first paired runner; no prior paired
implementation exists for a comparable before/after run. Previous queue component
results remain in session-foundations.md and are not equivalent measurements.

Each completed load run offered and processed all 20000 messages. Sustained mode
schedules 20000 messages/s in aggregate; burst mode schedules 200000 messages/s in
aggregate for a shorter interval. These are synthetic offered rates, not supported
market-data capacity. Nominal bytes are 2.56 / 25.6 MB/s before framing or transport,
and level counts are inapplicable because no book updates are decoded.

| Workload | Run | Receive-to-process p99, us | p99.9, us | Schedule-to-process p99.9, ms |
| --- | --- | ---: | ---: | ---: |
| 10 / source / ms | 1 | 9.564 | 23.175 | 2.279 |
| 10 / source / ms | 2 | 11.821 | 25.728 | 2.289 |
| 10 / source / ms | 3 | 11.450 | 32.727 | 49.027 |
| 100 / source / ms | 1 | 7.127 | 23.724 | 2.389 |
| 100 / source / ms | 2 | 14.690 | 32.750 | 2.344 |
| 100 / source / ms | 3 | 10.637 | 29.908 | 2.427 |

The third sustained run's scheduling long tail is retained, not excluded. It shows
that apparently short queue handoff does not establish low end-to-end latency.
No numerical latency budget has been accepted, and this host/workload cannot qualify
the target deployment. Raw logs retain p50/p95, all counts and control observations.

The idle run completed with 997 control checks, 286965 polling rounds and no input
over approximately 100 ms. It demonstrates continued polling, not a CPU utilization
measurement. The cancellation run stopped after 520/200000 planned messages, with no
failure, `completed=false`, and 1.595 ms request-to-join (including caller polling and
scheduling). It is a single shutdown observation, not a latency bound/distribution.

Whole-lifecycle allocation probe: 20076 allocations, 2 reallocations, 20061 frees,
4026988 allocated bytes and 3065708 freed bytes for 20000 attempted inputs. Synthetic
payloads intentionally allocate once per message; no zero-allocation integrated claim
is made. Linux per-thread CPU durations print unavailable (`None`) here. Per-thread
CPU/headroom, kernel/syscall costs, peak memory, allocation-site attribution, affinity
comparison and long-running resource plateaus remain measurement gaps.

Local artifacts: `/tmp/strait-pair-{steady,burst}-{1,2,3}.log`,
`/tmp/strait-pair-{allocations,idle,stop,affinity}.log`. Strict affinity was requested
on macOS and correctly returned UnsupportedAffinity with no spawned threads.

## Validation and acceptance

Formatting, Clippy with warnings denied, all-target correctness tests, doc tests,
rustdoc with warnings denied, and all-target benchmark builds are required. New
unit tests cover successful per-source FIFO, idle controls, early cancellation,
join timeout ownership, startup failure cleanup, reader/writer panic and deterministic
full-queue failure. Linux-only tests reject identical CPU IDs and out-of-range masks;
macOS tests assert strict affinity is explicitly unsupported.

Contract/performance/security review found no definite input-loss or book ownership
violation in the implemented synthetic path. There is no production book publication,
network input or transport supervisor to certify. Remaining gates include actual
WebSocket lifecycle, full invalidation/freshness integration, Linux build/placement
validation, CPU and kernel profiles, headroom/isolation and multi-shard/noisy-neighbor
soak evidence. Status: functional probe implemented; performance evidence incomplete.
