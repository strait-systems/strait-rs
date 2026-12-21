# Spot initial snapshot catch-up

## Implemented ownership and protocol

[`Recovery`](../src/connector/binance/spot/writer/recovery.rs) owns one `Writer` and
its initial raw incremental buffer. [`WriterThread`](../src/connector/binance/spot/writer/thread/driver.rs)
runs it on a dedicated OS thread using the existing placement contract. This is the
exclusive Spot thread startup API. Direct `Writer::seed`/`depth` calls remain available
for pure-core tests. Offline thread tests and profiles inject fixture snapshots through
`SnapshotPort`, using the same ticket, bounds and cycle checks as the network session.
The private [thread lifetime owner](spot-writer.md#thread-lifetime) handles spawning,
cancellation and join without adding another mutation owner.

The [official Spot initialization procedure](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md#how-to-manage-a-local-order-book-correctly),
also referenced by the SBE stream specification, retries a snapshot whose ID is less
than the first buffered range's first ID. The coordinator implements that conservative
initial check. It leaves the cycle, book and buffered payloads unchanged on Retry,
advances only the request attempt, and enforces a minimum retry interval and attempt
budget. This differs from the subsequent gate's `first <= previous + 1` continuity
check. A genuine gap within buffered arrivals or after alignment invalidates the cycle;
it cannot be repaired by silently dropping required increments.

Each request carries a generation/cycle/attempt `SnapshotTicket`. `SnapshotPort`
exposes sticky request intent and accepts an owned `Seed`; stale tickets are ignored
before parsing. The eventual scheduler must bind this instrument and ticket to its
unique wire request ID. The decoder checks that expected wire ID against the response;
the snapshot itself contains no symbol. Local tickets do not replace wire correlation.
The [persistent snapshot session](spot-snapshot-session.md) now supplies network
acquisition plus a shared reserved connection/weight budget and a fail-closed 429/418
latch. A [single-attempt product bootstrap](spot-bootstrap.md) now coordinates
raw-stream startup and joined shutdown. IP-wide management, cooldown recovery,
the [Spot supervisor](spot-supervisor.md) now supplies bounded jitter/rebuild after
joined teardown. Fine-grained instrument recovery and automatic cooldown resume remain pending.
API errors are terminal here rather than automatically retried.

An early snapshot is validated and held until the first increment establishes the
initial comparison point. An acceptable snapshot is installed before replay. Covered
increments are discarded only through the sequence gate; all other buffered increments
are replayed in FIFO order. New arrivals during replay append behind existing work.
Replay is limited to `replay_per_turn` messages; controls and cancellation are checked
between turns. Individual message/level limits bound each replay item. Following is
reported only after the buffer drains; it is sequence status, not a Fresh market view.

## Limits and failure delivery

`RecoveryLimits` bounds buffer count, trusted Payload retained bytes, attempts,
retry spacing, total snapshot wait and replay batch size. Input age is independently
bounded by writer configuration. Received timestamps must be monotonic so the oldest
buffer entry is a reliable age sentinel. `tick` checks expiry without new depth data;
the thread calls it every turn. Core-only callers must supply idle ticks and source
failure/cancellation themselves. There is no internal async timer in the core.

Depth delivery retains its existing bounded SPSC. Snapshot results use a separate
capacity-one rtrb SPSC, with nonblocking admission and explicit overflow failure.
Dropping the snapshot port fences the source independently of depth capacity. The
thread checks source retirement and stop every turn; its exit guard fences unexpected
exit. Join timeout retains the handle; dropping the thread requests cancellation but
does not synchronously join. The owner must keep the port alive while the thread runs
and join before replacement. Observer failure overrides an earlier phase immediately.

Buffer storage is preallocated once using fallible reservation. Live retained memory
includes the depth queue budget **plus** the recovery buffer budget, VecDeque backing
(`capacity * size_of::<SessionInput>()`), decoder storage and both book arrays, one input in flight (at most the depth queue retained-byte
limit, separately from its refilled queue), one pending seed and
one mailbox seed. Snapshot payload overlap is therefore conservatively bounded by
`2 * max_seed_retained_bytes`, plus two request-ID capacities each bounded by
`decode.max_message_bytes`; scheduler/transport-owned response memory is additional.
No payload is cloned or copied into the recovery buffer. Replay releases owned payloads
on the writer. Failure clears the buffer and pending snapshot; reclamation is bounded
by configured count/bytes and must be included in integrated fault measurements.

Buffering validates/decode ranges once, then replay decodes again through the existing
writer; this deliberate recovery-only extra parsing avoids storing per-level owned
objects. Snapshots normally decode once; an early held candidate decodes again when
its first increment arrives. Normal drained operation calls `Writer::depth` directly,
with coordinator timestamp checks. The execution loop still polls the control mailbox
and checks timers; no claim is made that its overhead is zero.

## Validation and evidence

`tests/spot_writer.rs` covers repeated obsolete snapshots without count/byte loss,
strict initial boundary, stale attempts/cycles, early snapshots, FIFO arrival during
bounded replay, retry exhaustion, count/byte/age/deadline limits, malformed snapshots,
real gaps and snapshot-owner loss while idle. Existing independent reference-book
and local WebSocket tests still apply. No live venue is contacted.

Reproduce the offline recovery workload (32 increments, snapshot 100 rejected,
snapshot 101 accepted, replay eight per turn):

```sh
cargo test --locked --test spot_writer
cargo bench --locked --bench spot_writer -- --warm-up-time 1 --measurement-time 1 --sample-size 10
cargo run --locked --release --example spot_recovery_profile
```

The benchmark uses the fixed small/large Spot fixtures from the existing writer
harness. Setup constructs owned inputs, preallocates buffer/book/decoder and prepares
snapshots outside timing. Timing includes buffer validation, one obsolete snapshot,
a replacement snapshot, replay, input/snapshot frees and the input Vec free; final
coordinator destruction is excluded. This is recovery component work, not a
before/after optimization comparison or receipt-to-consumer percentile. The original
writer benchmark remains the lower-level steady-state comparison, without the new
thread loop or mailbox overhead.

Initial local results and limitations are recorded below. Linux affinity, integrated
reader→recovery writer tails, mailbox scheduling/CPU profiles, reference-machine
headroom, syscall category counts, slow snapshot workers, long-running recovery
interference and memory plateau remain evidence gaps. This implementation does not
establish production readiness or satisfy the full connection acceptance gate.

### Initial local measurements (2026-10-22)

Environment: macOS 15.7.7, x86_64 development environment, unpinned, Rust 1.97.1,
Cargo release defaults, base HEAD `a9923d1` plus the existing dirty working tree and
this change. No stable reference-machine comparison is available. Two final runs,
10 samples each, one-second warmup/measurement, produced the following Criterion
confidence intervals per complete 32-input recovery, not per-message tails:

| Workload | Run 1 | Run 2 |
| --- | --- | --- |
| 3 levels/input, small snapshot | 10.976–13.278 µs | 10.903–10.959 µs |
| 128 levels/input, 10,000-level snapshot | 531.53–534.96 µs | 523.55–530.59 µs |

The allocation probe observed zero allocations/reallocations inside both recovery
windows, with 36 frees (5,316 bytes small / 229,268 bytes large). Setup made 51
allocations including fixture construction and a temporary seeded writer; those
counts are harness setup, not a minimal production startup budget. Final core cleanup
made seven frees. Buffer contents were empty and final sequence ID was 132 in both
cases. A single instrumented window took about 16.6 µs small / 634 µs large; do not
compare that probe directly with uninstrumented Criterion results.

`/usr/bin/time -l target/release/examples/spot_recovery_profile` reported peak RSS
2,224,128 bytes and five involuntary context switches for the entire tiny process,
including setup/reporting. Its CPU times rounded to 0.00 seconds: this is insufficient
CPU/headroom evidence, not zero CPU cost. Hardware counters reported 20,078,868
instructions and 16,349,603 cycles for that whole process; attribution and reference
hardware remain missing. No sampled CPU stacks or syscall category profile was obtained.
Temporary raw logs: `/tmp/strait-recovery-final-r{1,2}.log`,
`/tmp/strait-recovery-profile-final.log`, `/tmp/strait-recovery-cpu.log`.

The full all-target/all-feature suite passed before the final timestamp guard;
the final affected suite passed all 10 Spot writer tests (five new recovery tests),
including the loopback WebSocket test. Clippy all targets/features, formatting,
rustdoc with warnings denied, doc tests and benchmark target builds passed.
Review found no remaining definite in-scope contract violation; integrated performance,
long-running fault/resource acceptance and full product acceptance remain incomplete; bounded automatic replacement is now covered by the [Spot supervisor](spot-supervisor.md).
