# Isolated WebSocket reserve experiment

## Question and candidate

Does tungstenite 0.28.0's receive reservation cause avoidable growth/copying when
previous binary messages retain its shared backing? Does fixing that make native
Bytes handoff preferable to independently copied storage?

The experiment changes exactly one line of a temporary library copy in
`src/protocol/frame/mod.rs`, leaving the project Cargo manifest and lockfile alone:

```rust
// Stock: reserve this many additional bytes, even when payload is buffered.
self.in_buffer.reserve(len);
// Candidate: reserve only the missing payload bytes.
self.in_buffer.reserve(len.saturating_sub(self.in_buffer.len()));
```

Here `len` is the validated frame payload length, after header consumption. If
payload bytes are missing, the candidate still requests enough capacity to hold
the whole payload. If already buffered, it can split immediately without first
requesting extra capacity. Header handling, frame/message size validation,
fragment assembly and public ownership APIs are unchanged. This is an experimental
patch, not a production dependency override or a complete backing-budget mechanism.

## Reproduction and correctness

Apply the repository's [performance](testing.md) and [ownership](engineering.md)
contracts when interpreting this experiment. Run from the repository root:

```sh
python3 scripts/experiments/ws_reserve.py --output /tmp/strait-reserve-run --rounds 3
```

Use a fresh output directory. The script requires cached dependencies, works offline,
copies the exact locked registry source, saves `reserve.patch`, builds separate
stock/candidate projects and runs both regression suites before timing. Only those
temporary projects use a Cargo patch. They pin tungstenite 0.28.0, bytes 1.12.1 and
rtrb 0.4.0. Raw test/build/timing/allocation logs remain in the output directory.

Both variants pass six integration tests from
[backing ownership](../tests/ws_buffer_ownership.rs) and
[receive boundaries](../tests/ws_receive_boundaries.rs): shared backing lifetime,
fragmented assembly ownership, short reads alternating with WouldBlock, zero-length
and extended-length frames, exact limits, interleaved Ping, split UTF-8, excessive
frame/assembled sizes and partial-payload EOF. The short-read matrix uses steps
1/2/7/64/8192 and read buffers 1/14/128/16384 bytes. The candidate also passed all
41 upstream library unit tests, first with the copied upstream lockfile (bytes
1.9.0), then with its temporary lockfile updated to bytes 1.12.1:

```sh
cargo update --offline --manifest-path /tmp/strait-reserve-experiment/tungstenite-patched/Cargo.toml -p bytes --precise 1.12.1
cargo test --offline --manifest-path /tmp/strait-reserve-experiment/tungstenite-patched/Cargo.toml --lib
```

The upstream dev dependencies were fetched separately for that additional check;
the reproduction script does not fetch them or run the upstream unit suite.
These finite regressions provide evidence, not exhaustive protocol/fuzz coverage.

## Workload and measurement

The [probe](../examples/ws_payload_profile.rs) prebuilds 10000 unmasked binary frames
of either 100 or 4096 bytes, with read buffer 16384 and frame/message limits 8192.
It compares moving native Bytes with `Bytes::copy_from_slice`. A raw Bytes SPSC
ring deliberately bypasses production Payload admission to examine library storage.
Retention windows are 0 (immediate pop/drop), 64 and 10000 (all messages retained).
A read temporarily overlaps the previous retained window before eviction. This is
a synchronous, single-threaded in-memory receive test; it does not model the actual
reader/writer execution, TCP, TLS, exchange arrivals or book processing.

Each executable alternates native/copy/copy/native. Each round alternates library
variants stock/candidate/candidate/stock; three rounds produce 12 samples per cell.
Compilation finishes before measured runs. Elapsed time covers socket/ring setup,
receipt, conversion and processing-time releases, then socket drop; final retained
queue cleanup is outside that interval. These are whole-run elapsed times, not
per-message latency distributions. No separate warmup phase is claimed.

Timing runs disable allocation counters; the shared allocator wrapper still delegates
to System and checks a disabled flag. Separate instrumented runs count allocations,
reallocations and frees. Outstanding requested bytes are allocated minus freed layout
sizes after socket drop, while queued messages still live; they include ring storage
and exclude prebuilt wire input. They are neither peak memory nor RSS, and do not
include allocator internal overhead. Disabled-counter zeros are not allocation claims.

Environment: unpinned Darwin 24.6 x86_64, Rust 1.97.1, default release profile,
uncontrolled host background load. Final raw reports: `/tmp/strait-reserve-final/`.
Earlier exploratory runs overlapping compilation are excluded from final results.

Whole-run medians in milliseconds (10000 messages per sample; lower is better):

| Retained window | Payload bytes | Stock native | Stock copy | Candidate native | Candidate copy |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 100 | 0.952 | 1.797 | 0.923 | 1.700 |
| 0 | 4096 | 4.902 | 5.883 | 4.920 | 5.576 |
| 64 | 100 | 0.976 | 1.761 | 0.907 | 1.679 |
| 64 | 4096 | 8.005 | 6.580 | 6.435 | 6.439 |
| 10000 | 100 | 1.832 | 2.037 | 1.360 | 2.055 |
| 10000 | 4096 | 37.837 | 16.988 | 25.842 | 15.839 |

Variation is substantial: for 4096-byte messages with full retention, stock native
ranges 25.051–47.976 ms, candidate native 16.610–35.845 ms, stock copy
12.491–19.774 ms and candidate copy 13.203–17.244 ms. With immediate consumption,
stock/candidate native medians differ by only 0.018 ms and ranges overlap broadly;
there is no demonstrated reserve-change speedup in that cell. At window 64,
candidate native/copy are effectively tied in these measurements. Small differences
should not determine policy on this unpinned host.

Separate allocation runs, window 10000 (two repetitions agree on counts):

| Payload bytes | Mode | Alloc calls, stock → candidate | Outstanding requested bytes, stock → candidate |
| ---: | --- | ---: | ---: |
| 100 | Native | 248 → 128 | 2356980 → 1355096 |
| 100 | Copy | 10004 → 10004 | 1320384 → 1320384 |
| 4096 | Native | 9998 → 6670 | 82427996 → 55078000 |
| 4096 | Copy | 10004 → 10004 | 41280384 → 41280384 |

Stock native adds one realloc call in each size, while the candidate adds none.
Stock copy adds two/one realloc calls for 100/4096 bytes, candidate copy none.
The full-backlog 4096-byte candidate native median falls about 32%, and its
outstanding requested bytes about 33%, relative to stock native. It still retains
about 33% more requested memory than copied output and has a higher run median.
This supports pursuing the reserve fix, while rejecting a blanket native-is-best
conclusion. Allocation counts alone also cannot establish a latency winner.

## Interpretation and next gate

The candidate specifically removes unnecessary receive-buffer reservation. It does
not eliminate BytesMut rollover/copying while old outputs pin backing, nor the Vec
assembly path for fragmented messages. The best handoff policy depends on retention
and message sizes. Prompt consumption and deep backlog must be evaluated separately.

Keep the stock-library, independently accountable copy as the integration baseline.
Carry the missing-bytes reserve change forward as a concrete candidate for real
transport A/B, rather than accepting a production fork from this experiment alone.
Native shared backing still needs the provenance/credit mechanism described in
[Bytes payload constraints](bytes-payload.md#integration-decision-and-constraints).
The reserve change does not make `Bytes::len()` a whole-backing size.

Before selection, measure actual paired-thread TLS receive-to-publication tails,
mixed sizes, fragmented traffic, delayed consumers, multiple connections and control
response under burst/recovery. CPU/stack/syscall profiles, peak backing overlap,
fuzz/soak coverage and production-host acceptance remain missing. No definite new
ownership or input-bound violation was found in this isolated scope; evidence remains
incomplete for production acceptance. Neither variant is established as universally
optimal.

## Why copy directly into Bytes?

The existing fallback validates the source view length before allocation and uses
`Bytes::copy_from_slice` to make independent immutable storage. Writer parsing borrows
`&[u8]` from that owned handle. An intermediate `Vec<u8>` is unnecessary for this
interface; `source.to_vec().into()` also copies and may be a reasonable construction,
but adds no mutability benefit once frozen. This experiment does not compare those
two copy constructors or establish a speed advantage of one over the other.
Vec or BytesMut remains appropriate when mutable assembly is actually needed.

Directly constructing Bytes does not mean borrowing the WebSocket buffer or avoiding
the content copy. It gives independently owned backing; moving that handle through
the SPSC adds no further content copy. Source storage may coexist with the new copy,
so transport memory and transient overlap still require their own limits.

## Repository validation

Formatting, all-target/all-feature Clippy with warnings denied, 52 correctness
tests, doc tests, rustdoc with warnings denied and all-target/all-feature benchmark
compilation passed. Local Markdown links and whitespace were checked. Contract,
performance and security review covered the experiment/probe and receive regressions;
the existing dirty-tree implementation was preserved. No production transport,
dependency version or unsafe allocator implementation was changed by this experiment.
Advisory scanning, Miri/fuzz runs and production performance acceptance were not
performed for this experiment; the unmeasured transport/resource cases above remain
evidence gaps.
