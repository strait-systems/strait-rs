# Spot single-attempt product bootstrap

The additional [Spot supervisor](spot-supervisor.md) now drives this single-attempt
owner through joined teardown, full-jitter retry and checked identity replacement.
The standalone Bootstrap API retains its single-attempt semantics.

## Scope and startup

[`bootstrap::Bootstrap`](../src/connector/binance/spot/bootstrap.rs) owns the first
single-instrument Spot startup/shutdown path. It composes the existing bounded depth
transport, snapshot session and recovery writer; it does not mutate books itself.
It is a one-generation/one-cycle attempt, not automatic reconnect, failed-cycle
restart, consumer publication or production readiness.

The [official SBE stream specification](https://github.com/binance/binance-spot-api-docs/blob/master/sbe-market-data-streams.md)
supports direct raw subscription through `/ws/<lowercase-symbol>@depth`. The bootstrap
validates that exact route against the configured writer symbol and rejects queries
and other stream names. Initial symbols are bounded ASCII uppercase letters/digits;
non-ASCII symbols are explicitly unsupported in this slice. Binary application mode
and compatible writer/transport message limits are checked before startup.

This single-stream route avoids a dynamic SUBSCRIBE message and its acknowledgement
round trip. It **does not produce a JSON subscription acknowledgement**. HTTP upgrade
establishes the route; subsequent complete SBE messages still need writer validation.
Transport Established, valid stream data, Following and consumer Freshness are distinct.
If data never arrives, startup fails even when sockets remain alive with Pings.
WSS depth requests must include a nonempty `X-MBX-APIKEY`; the official stream requires
an Ed25519 API key, whose actual type/authorization remains server-validated. Only
literal-loopback WS may omit this header for fixtures. Requests/keys are moved during
setup and are not printed in reports/errors. Use the existing snapshot URL with SBE
3:5 negotiation for production requests. No credentials or live venue are used in tests.

```text
management owner
  ├─ dedicated reader OS thread / current-thread Tokio runtime
  │    ├─ raw depth transport ── SPSC ──────────────┐
  │    └─ snapshot task, gated on depth Established│
  │         └─ persistent API ── result SPSC ──────┤
  └─ dedicated writer OS thread ◄─────────────────┘
       buffer / snapshot eligibility / bounded replay / book update
```

The writer starts first and can buffer from the instant depth admission starts. Its
request intent may already exist, but snapshot dialing is held until depth handshake
success. An early snapshot still waits for the first increment in the existing recovery
core. Obsolete snapshots trigger another request on the same API connection without
clearing increments or changing the generation/cycle. Normal depth data never goes
through the supervisor, a callback, a second forwarding queue or an async writer task.

Both I/O tasks run on the same dedicated reader runtime. Placement reuses the existing
reader/writer physical-core validation. Unpinned mode remains development-only evidence;
Linux placement and SMT isolation are not validated by these Mac runs. DNS blocking
threads are capped at two per attempt. Snapshot receive/copy/envelope work shares reader
CPU with depth, so large snapshots can interfere with market reception; the new cold
baseline does not quantify sustained-load or noisy-neighbor tails.

## Failure, cancellation and join

The reader supervisor owns a JoinSet for both I/O tasks. Source retirement, cancellation,
child completion/panic, startup-to-Following timeout and maximum session age independently
trigger shutdown. Startup/session timers begin inside the initialized reader runtime;
the recovery core's wait budget begins earlier at writer construction. Setup, placement
and DNS/join costs must also be included in operational startup limits. Session age is
at most 24 hours; expiry terminates the attempt instead of silently rotating/reusing IDs.

Failure first fences the actual depth queue. The observer immediately overlays that
failure independently of data capacity, the writer invalidates, stop is sent to both
I/O tasks, and the supervisor awaits both. Socket close has each transport's configured
bound. Child reports and explicit unexpected-exit counts survive teardown. Reader panic
also has a drop guard; session drop guards fence tasks aborted during unwinding.

`request_stop` is idempotent and fences before signaling cancellation. `join` is a
management-thread blocking operation; never call it from its reader runtime or writer.
Timeout retains unfinished handles and caches a completed reader report if only the
writer remains. Retry joining the same owner; cancel/join before creating a replacement.
Tokio DNS resolution/runtime destruction can outlive an async timeout, so the reader
join timeout is not permission to discard its handle. Dropping the owner requests stop
but cannot synchronously join; explicit join remains required.

Partial startup failures return `StartError`. If writer startup already succeeded,
`StartError::writer` owns that live handle and the caller must stop/join it, retaining
it across timeout. No reader is spawned when subsequent snapshot setup/admission fails.
Reports describe terminal/diagnostic state; the returned invalid diagnostic book is not
an immutable consumer view. `IoReport::reached_following` records the supervisor's own
observation, not a complete historical log of conflated writer phase transitions.

`received()` is a diagnostic dequeue count, published every 32 messages or on idle/exit.
It can include buffered-but-uncommitted increments and establishes neither publication
nor freshness. Following alone also does not mean every queued future increment is
processed. The fixture waits for its known 32 inputs **and** Following before deliberate
cancellation, rather than hiding partially processed work in a fast startup result.

## Admission, control and resources

Reuse one `Admission` across all process-local bootstraps/replacements. It bounds active
reader/writer pairs and stream setup/dial reservations in a sliding window. A slot is
held by the reader thread through runtime destruction; releasing it does not erase dial
history. Reservations also count later setup/placement failures conservatively. Admission
is fail-fast, not an internal unbounded waiter/retry scheduler. Its short setup-only
mutex, preallocated timestamps and semaphore never enter the depth/book update path.

Reuse the separate [snapshot Budget](spot-snapshot-session.md) across API sessions for
connection slots, dial/request weights and fail-closed 429/418 handling. Operators must
reserve quotas against all traffic sharing the public IP. Stream documentation specifies
300 attempts per five minutes and five client control messages per second; arbitrary
constructor settings do not automatically satisfy those venue limits or account for
other programs. Multi-shard registry/global cooldown scheduling remains manager work.

This raw route sends only automatic Pong controls. A product opt-in gate in the existing
depth transport terminates on a sixth Ping in a rolling second, avoiding an ongoing Pong
storm. It does not queue/delay required heartbeat traffic behind rate-limit waits.
Library auto-Pong activity can overlap detection, so this is fail-fast overload handling,
not proof of an exact wire-level five-packet ceiling under an abusive peer. The generic
transport's other users retain their prior behavior. A fixed five-timestamp array adds
no per-Ping heap storage; frame/message/turn/age limits remain enforced.

Memory includes the two socket/library buffers, admitted queue, recovery buffer,
snapshot overlap, preallocated book and decoder storage and bounded task/runtime state; see the
[recovery](spot-recovery.md) and [snapshot](spot-snapshot-session.md) accounting.
Admission bounds pair count, not an aggregate heterogeneous-book byte budget. Deployment
must reserve aggregate memory from admitted per-pair limits, along with setup overlap,
DNS/TLS/runtime storage and reclamation. No process-wide byte-budget acceptance or
long-running memory plateau is claimed.

## Validation and measurement

`tests/spot_bootstrap.rs` runs actual loopback depth and API sockets through the two
dedicated threads. Cases cover small/large book catch-up, insufficient snapshot retry,
exact quantities, all 32 admissions/dequeues, handshake failure with no snapshot request,
malformed depth, snapshot blackhole, no depth despite a usable API, Ping flood,
zero-timeout join followed by successful join, wrong stream rejection and returned
partial-start writer ownership. Unit tests exercise shared slot exhaustion, retained
dial history and invalid admission settings. Existing reference-book, protocol, queue,
transport and snapshot-session tests still apply.

```sh
cargo test --locked --all-targets --all-features
cargo bench --locked --bench spot_writer -- spot_bootstrap --warm-up-time 1 --measurement-time 1 --sample-size 10
cargo run --locked --release --example spot_bootstrap_profile -- 100
/usr/bin/time -l target/release/examples/spot_bootstrap_profile 100
```

The fixed small/large fixtures offer 32 increments, then snapshot IDs 100 and 101.
Criterion includes local servers, temporary fixture writer/setup, two actual dedicated
threads, current-thread runtimes, both handshakes, receipt/copies, retry/replay, deliberate
cancellation, close, management join and teardown. A management blocking-pool task performs
join so the local server runtime can keep processing close. This is **cold full-cycle
work**, not steady-state per-message latency or a production end-to-end percentile.
The `startup_total_ns` probe spans owner start through Following plus all 32 dequeues;
final teardown is outside that sub-timer but inside the whole allocation/CPU window.
Local-server and fixture-generation costs are included. Reader-runtime destruction is
inside each cycle; the outer fixture runtime is reused across iterations.

This is a first bootstrap baseline, not an optimization comparison with the earlier
snapshot-only/offline benchmarks, whose ownership and timing boundaries differ. The
batched diagnostic counter adds one shared progress allocation per recovery thread and
bounded stores on groups/idle/exit; no per-message watch notification is added. Steady
Following overhead, per-thread CPU/headroom, stack/syscall attribution, Linux placement,
TLS/DNS, independent arrival/burst load, slow snapshots affecting other live books,
reconnect storms and long soak remain explicit performance/acceptance gaps. Freshness,
immutable publication, failed-cycle backoff/jitter and automatic recovery are still
unimplemented. No numerical latency contract has been weakened or production readiness
inferred from this fixture baseline.

### Initial local baseline (2026-10-22)

Environment: macOS 15.7.7 x86_64, Rust 1.97.1, unpinned release build, HEAD `a9923d1`
plus the pre-existing dirty tree and this change. Two final Criterion runs used ten
samples and one-second warmup/measurement. Intervals are whole cold cycles, not update
tails; thread/runtime construction, retry and joined cleanup are included:

| Shape | Run 1 | Run 2 |
| --- | --- | --- |
| Small snapshots/updates | 2.6881–2.8853 ms | 2.9235–3.2300 ms |
| 10,000-level snapshots / 128-level updates | 3.8090–4.0640 ms | 4.0256–4.2849 ms |

The allocation probe ran 100 complete cycles per shape after warmup:

| Whole-cycle measurement | Small (100 cycles) | Large (100 cycles) |
| --- | --- | --- |
| Wall time | 355.880 ms | 460.516 ms |
| Allocation / reallocation / free calls | 35,386 / 2,800 / 35,384 | 35,170 / 3,034 / 35,170 |
| Allocated / freed bytes | 522,947,668 / 522,947,540 | 665,699,156 / 665,699,156 |
| Owner-start-to-Following-plus-32-input accumulated time | 209.237 ms | 279.455 ms |
| Depth admissions / writer dequeues | 3,200 / 3,200 | 3,200 / 3,200 |
| Snapshot requests / delivered responses | 200 / 200 | 200 / 200 |

Counts include both synthetic servers and temporary book constructors used to obtain
fixture inputs/config, in addition to the real owner. They are not minimal client-only
startup budgets. Delivered payloads are reclaimed by the writer; the invalid diagnostic
book/decoder in the final report are reclaimed when the management fixture drops that
report. Outer runtime destruction is outside these windows. The small window retains
a net 128 bytes/two allocations whose source remains unattributed; the large window
balances measured bytes. This does not establish a long-running memory plateau or
prove a leak. Instrumented counts/times must not be compared with uninstrumented
Criterion as an optimization result.

Whole-process `/usr/bin/time -l` reported 1.25 s real, 0.74 s user, 0.34 s system,
peak RSS 5,533,696 bytes, 30,922 involuntary context switches, 3,379,794,296 retired
instructions and 3,089,229,191 cycles. These aggregate both shapes, warmup, two dedicated
threads per cycle, local servers and reporting. They do not attribute per-thread CPU,
idle/headroom, stacks or syscall categories. The millisecond results describe cold
startup/teardown, not millisecond book processing. Real-network and steady update tails
remain unmeasured; source/transport and recovery benchmark boundaries are different.

All-target/all-feature validation passed 81 correctness tests, including three new
bootstrap integration tests and one admission unit test. Formatting, Clippy with
warnings denied, doc tests, warning-free rustdoc and benchmark build/smoke passed.
Faults are local: no live exchange is contacted. OS spawn failure and resolver stalls
were not fault-injected. Contract/security review found no remaining demonstrated
in-scope violation; the acceptance and resource-evidence gaps above remain open.
Raw temporary logs: `/tmp/strait-bootstrap-all-tests.log`,
`/tmp/strait-bootstrap-bench-r{1,2}.log`, `/tmp/strait-bootstrap-profile.log`.

A final diagnostic correction counts a dequeued malformed input before its ingress
fails, so failure accounting cannot omit that message. All 13 affected bootstrap/writer
tests passed after this correction. The timing/profile baseline above was collected
before that counter-order correction; its valid 32-input counts are unchanged, and
no post-correction timing or steady-transport before/after acceptance is claimed.
