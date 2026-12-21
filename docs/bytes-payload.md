# Bytes Payload Migration

## Implemented ownership contract

`SessionInput::payload` now uses `Payload`, an immutable `bytes::Bytes` handle paired with
private retained-backing accounting. Simulation, SPSC tests, the profile probe and
benchmarks use that type. Decoding remains borrowed `&[u8]`; no numeric/protocol or
book mutation semantics change. Queue counts, generation fencing, failure delivery,
atomic observation and byte reservation/release use the same algorithm as before.

Construction paths:

| Origin | Conversion | Payload-backing charge |
| --- | --- | --- |
| Vec | Move into Bytes, capturing capacity first | Original capacity |
| Box of bytes | Move into Bytes | Box length |
| Static bytes | Static Bytes handle | Full supplied static slice length, conservatively |
| Payload slice | Shared Bytes slice, checked range | Original charge, including unused prefix/suffix |
| Arbitrary Bytes | Explicit bounded `copy_from_bytes` | New independently allocated slice length |

There is no unchecked public charge argument, mutable bytes accessor, `DerefMut`, or
implicit `From<Bytes>`. Moving a Payload transfers the existing handle without a
wrapper clone. `as_bytes()` exposes immutable access; external consumers retaining
clones after dequeue need their own retention budgets, as with retained Vec inputs.
Ownership/library headers and preallocated queue metadata are separate bounded
resource costs, not counted as payload backing. Vec with spare capacity can require
an extra Bytes ownership-metadata allocation. An empty spare-capacity Vec retains
its conservative charge even if a library path could release unused storage.

The unknown-Bytes fallback checks length before allocating. It deliberately copies;
it cannot charge a tiny shared slice only by its length while retaining a larger
unknown allocation. The original transport buffer and replacement overlap during
copy and need transport-level bounds. A future zero-copy WebSocket adapter requires
proof of a retained-memory upper bound from the actual framing/buffering path.
This migration does not claim to have completed that proof or WebSocket integration.

Tests check moved Vec pointer identity, shared slice lifetime after original drop,
backing charge preservation, bounded/detached unknown-Bytes copies, empty/static
storage, invalid ranges and rejection of a one-byte view retaining 4096 bytes by a
small queue budget. Existing FIFO, byte release, cancellation, watchdog, ring wrap,
concurrent monitoring and paired-thread tests remain applicable. No unsafe code was
introduced in Payload.

## Dependency and reference

bytes 1.12.1 is pinned as a direct dependency; that exact package already existed
transitively in Cargo.lock. No package upgrade or new transitive package is needed.
The local registry source was checked for Vec/Box conversion and copy behavior.
The spare-capacity Vec path allocates ownership metadata; a full Vec becomes boxed
storage. Published safe APIs are used, with no custom allocator or raw pointer
conversion. Existing cargo-deny availability and reference-host/profile gaps remain.

Before editing, the current dirty-tree queue was retained at
`/tmp/strait-before-bytes-queue.rs`, without resetting user changes. Criterion's
`vec_before_bytes` baseline and `/tmp/strait-before-bytes-{bench,profile}.log` preserve
the component baseline. This is a Vec-backed SPSC baseline, not the older Mutex
reference. Same-host comparisons retain the current-thread block_on and per-operation
monitor sampling, payload sizes 128/4096, 64 slots and 262144 backing bytes.

```sh
# Before the migration (retained baseline).
cargo bench --locked --bench session_queue -- --warm-up-time 1 --measurement-time 2 --sample-size 20 --save-baseline vec_before_bytes
# After; repeat to assess variation.
cargo bench --locked --bench session_queue -- session_queue/reuse --warm-up-time 1 --measurement-time 2 --sample-size 20 --baseline vec_before_bytes
# Setup/conversion paths, separate from warmed queue iteration costs.
cargo bench --locked --bench session_queue -- payload/ --warm-up-time 1 --measurement-time 1 --sample-size 20
cargo run --locked --release --example session_profile -- 2
cargo run --locked --release --example session_pair -- 10000 10
```

Conversion benchmarks set up inputs outside the measured closure via iter_batched;
returned payload cleanup and batch bookkeeping are Criterion costs. Unique full and
spare-capacity Vec moves and shared unknown-Bytes copy are different operations,
not mutually equivalent optimizations. The warmed probe recycles one Payload and
therefore excludes per-message conversion/creation. No receipt-to-view result follows
from Criterion iteration estimates. Historical reports describe the old payload type
and remain historical evidence, not current allocation promises.

## Results and review

Final measurements are recorded after the runs below. No accepted numerical budget
or production reference host exists. Local environment remains unpinned Darwin
24.6 x86_64, Rust 1.97.1, default release/bench profiles and uncontrolled background
load. CPU/stack/syscall profiles, peak retained memory and integrated real transport
measurements remain evidence gaps. The existing Linux affinity implementation is
unchanged and unverified on this host.

| Recycled payload | Vec baseline estimate [95% CI], ns | Bytes run 1, ns | Bytes run 2, ns |
| --- | --- | --- | --- |
| 128 bytes | 650.25 [556.80, 780.52] | 528.43 [522.50, 537.40] | 524.93 [523.41, 526.73] |
| 4096 bytes | 613.79 [545.80, 729.37] | 544.50 [518.19, 589.98] | 529.67 [523.31, 534.74] |

The before run varied substantially, and earlier historical component runs were
faster than this particular before sample. Although Criterion reported lower time,
this does not establish a representation-driven improvement. The allocation probe
also processed fewer recycled operations in its fixed two-second candidate windows
(7580000 / 7614000 versus 8905000 / 9663000 before). Those runs are not an isolated
CPU-cost experiment. Performance effect is inconclusive; no latency win is claimed.

Both warmed probes recorded zero allocations/reallocations/frees for their exact
recycled-payload loops. Setup allocation count remained 5, but setup bytes increased
from 4280 / 8248 to 5304 / 9272 for 128 / 4096-byte payloads: 1024 extra bytes for
64 slots, consistent with a larger immutable handle plus its accounting field.
Candidate cleanup still allocated 64 bytes once and freed 6 allocations totaling
5368 / 9336 bytes. This is not a zero-allocation cleanup or transport promise.

Conversion benchmark estimates (setup excluded, batch/cleanup caveats above):

| Bytes-backed construction | 128-byte view, ns | 4096-byte view, ns |
| --- | ---: | ---: |
| Full-capacity Vec move | 11.516 | 12.913 |
| Spare-capacity Vec move | 88.112 | 82.871 |
| Unknown shared Bytes copy | 108.22 | 564.85 |

These distinguish real costs that must not be hidden behind a blanket zero-copy
claim. The fallback is intentionally more expensive for large shared views.

The paired-thread smoke delivered all 20000 planned inputs with no failure.
Receive-to-process p99/p99.9 were 14.225 / 39.974 us; schedule-to-process p99.9 was
2.382 ms. This single unpinned timer-driven run verifies interoperability, not a
before/after tail-latency acceptance result.

Validation passed formatting, Clippy with warnings denied, 28 unit and 18 protocol
tests, doc tests, rustdoc with warnings denied and all-target benchmark compilation.
Contract/security review found no definite retained-backing bypass or ownership
violation in the new safe wrapper. No new unsafe production code or dependency
version upgrade was introduced. Actual WebSocket zero-copy ownership, Linux CPU and
kernel profiles, repeated integrated tail measurements, and production resource
budgets remain unresolved. Status: Bytes-backed representation implemented;
performance acceptance incomplete.

Raw outputs: `/tmp/strait-bytes-{after-1,after-2,conversion,profile,pair,tests}.log`.

## Verified tungstenite 0.28.0 receive backing

The previously hypothetical retention case is confirmed in the locked local sources
and [executable version-specific tests](../tests/ws_buffer_ownership.rs):

1. `protocol/frame/mod.rs` constructs `FrameCodec::in_buffer` with
   `BytesMut::with_capacity(read_buffer_size)`. `read_frame` extracts payload via
   `in_buffer.split_to(len)` and `freeze()`. A non-final backing reference remains
   with the codec or other frames.
2. `protocol/mod.rs` hands a final, unfragmented binary frame payload directly to
   `Message::Binary`. Tokio's Stream adapter returns that same message; it does not
   compact its allocation.
3. A fragmented binary message instead uses `IncompleteMessageCollector::Binary`
   in `protocol/message.rs`: a Vec accumulates fragments with `extend`, bounded by
   max_message_size in logical length. Completion converts that Vec to Bytes. This
   path already copies fragment content and can retain spare Vec capacity.

The first test configures a 65536-byte read buffer, supplies two 100-byte binary
messages in one read, and observes their pointers 102 bytes apart (100 payload plus
the next frame's two-byte header). The first Bytes is not unique even after dropping
the socket because the second message still shares it. After dropping the second,
it becomes unique; recovering its Vec for inspection retains capacity >=65536.
Thus a 100-byte view genuinely retains a much larger allocation, rather than this
being only an abstract Bytes API possibility. The second test verifies a 200-byte
fragmented message has its own unique assembly allocation while the socket lives.
These tests use an in-memory stream, not a live exchange or a latency benchmark.

Default tungstenite 0.28.0 values are 128 KiB read_buffer_size, 16 MiB max_frame_size
and 64 MiB max_message_size. These are library defaults, not Strait's accepted
operating limits. The read buffer can reserve/grow for frames; read_buffer_size is
not a hard retained-allocation ceiling. Frame/message maximums bound logical sizes,
not by themselves the exact retained allocation after BytesMut/Vec growth. Handshake
leftovers and TLS buffers are separate resources to bound during integration.

Conclusion: direct Bytes ownership transfer to the writer is lifetime-safe and
requires no wrapper content copy, but charging only `len()` is demonstrably unsafe
for the repository's retained-memory budget. The current explicit-copy fallback
remains justified. No arbitrary native Bytes fast import or guessed backing bound
was added. Removing that fallback requires a validated conservative bound or tracked
allocation provenance from the actual adapter; fragmentation is not a zero-copy
escape hatch. Production code was unchanged by this investigation.

Commands passed: `cargo test --locked --test ws_buffer_ownership` (two tests),
`cargo clippy --locked --test ws_buffer_ownership -- -D warnings`, formatting and
documentation diff checks. Performance runs are not relevant to these ownership
assertions; allocation/latency behavior under real transport remains separate evidence.

## Native versus copied receive: offline backlog experiment

The investigation continued with `examples/ws_payload_profile.rs`, using the exact
locked receive implementation. Two nonfragmented binary fixtures (100 and 4096
bytes) each contain 10000 messages. The read buffer is configured to 16384 bytes,
frame/message limits to 8192, and all outputs remain in a 10000-slot raw Bytes ring
until the socket is dropped. This intentionally models substantial downstream
retention; it is not the current production queue configuration or a network test.
Both variants use identical parsing and ring operations. One moves returned Bytes,
the other uses Bytes::copy_from_slice to detach them. The order is native, copy,
copy, native. Sources are prebuilt outside counting; queue and receive allocations
are included. This probe bypasses Payload accounting to investigate backing behavior,
not to introduce an unchecked production admission path.

```sh
STRAIT_PROFILE_ALLOCATIONS=1 cargo run --locked --release --example ws_payload_profile -- 10000
```

| Payload | Native elapsed, ms (two runs) | Copied elapsed, ms (two runs) | Native outstanding requested bytes | Copied outstanding requested bytes |
| --- | --- | --- | ---: | ---: |
| 100 bytes | 2.398 / 0.870 | 2.284 / 2.433 | 2356980 | 1320384 |
| 4096 bytes | 55.534 / 34.378 | 14.105 / 17.269 | 82427996 | 41280384 |

Outstanding values are allocated minus freed requested layout bytes at the snapshot,
including the same ring storage, after dropping the socket and before dropping queued
messages. They are not RSS, allocator overhead or peak memory. Reallocation old/new
sizes are included by the existing probe counters. Allocation counts were 248 native
versus 10004 copied for the 100-byte case, but 9998 versus 10004 for 4096 bytes.
Full counts are in `/tmp/strait-ws-native-copy.log`.

The small-message timing varies with order/cache/host conditions and is inconclusive.
Under this large retained 4096-byte backlog, native transfer both retained roughly
twice the requested memory and took longer despite avoiding the application copy.
The library's BytesMut reserve/growth and replacement/copy paths remain active when
previous outputs pin buffers. Raw movement at the application boundary therefore
cannot be equated with eliminating allocations or copies across receive processing.
Allocator instrumentation is enabled in these runs, and no per-message tail, stack
profile, TLS, real socket arrival or actual reader/writer consumer is measured.
Do not generalize the result to low-backlog live traffic or all message sizes.

### Integration decision and constraints

For the stock tungstenite 0.28.0 adapter, do not select unconditional native shared
Bytes as the default. Retain independently accountable storage as the integration
baseline. Native transfer remains a candidate for representative low-backlog traffic,
subject to the same limits and fairness/failure tests, not an assumed latency win.
A proven exclusive allocation can avoid a content copy if its real capacity is
recovered and charged; is_unique alone does not report capacity or guarantee a
particular conversion cost.

A native shared fast path needs all of these, before admission:

- Bound frame and assembled message sizes, connections, TLS/read/write storage,
  partial-message assembly, queue count/age and simultaneous recovery independently.
- Track whole backing allocations, not just view lengths. Reserve per-connection and
  aggregate backing credits before allocating/growing storage. Credits must remain
  held until the last socket/frame/control/queued/in-process owner releases backing.
- Sharing one allocation across messages must not release credit when only the first
  message drops. Counting the whole allocation per message is safe only with a proven
  upper bound, and can be excessively conservative; deduplicated leases are preferable
  only when allocation identity and all lifetimes can actually be tracked.
- On exhausted backing admission, retire/invalidate independently of full data queues;
  do not silently drop, overwrite increments or allocate beyond the budget. Account
  for old/new buffer overlap during rollover and cleanup/reclamation thread costs.
- Treat loss of provenance as rejection or an explicitly bounded copy fallback, never
  as permission to substitute len for retained bytes.

The public Message::Binary(Bytes) API provides no full-backing capacity/identity
report. read_buffer_size is not a backing credit limit. A tracked native adapter
therefore needs a reviewed library extension or bounded backing-owner mechanism;
it is not achieved by flipping queue representation or changing a few buffer sizes.
Do not add a large library fork, custom framing parser, unsafe pointer introspection
or unbounded pool to meet this aspiration without the existing evidence gates.

Before promoting that mechanism, compare normal and delayed consumers, mixed message
sizes, fragmentation, quiet/noisy connections and recovery. Measure complete handoff
tails, offered/delivered counts, actual outstanding backing, allocation/reclamation,
CPU/headroom and control response without the allocator profiler attached. The
stock-copy baseline is concrete; the fully tracked native mode is not implemented.
The current evidence does not justify claiming that native Bytes is universally
better or production-accepted.

The follow-up [isolated reserve experiment](websocket-reserve-experiment.md)
compares stock and modified library code at three retention windows, with allocation
counting separated from timing. It refines the backlog-only finding above: native
handoff can win with prompt consumption. The candidate reserve change reduces
unnecessary buffer growth, but does not supply allocation provenance or remove the
retained-memory admission requirement. No production dependency patch is installed.
