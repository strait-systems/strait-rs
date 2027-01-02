# Roadmap

## Current status

Binance Spot has an [offline protocol core](../tests/fixtures/binance/spot/README.md#offline-protocol)
and [offline benchmarks](engineering/testing.md#component-benchmarks).
Runtime supports dedicated worker lifecycle and optional Linux CPU placement.
The pipeline coordinates local depth FIFOs and reader lifecycles.
A [binary WebSocket reader](engineering/connections.md#binary-websocket-reader)
supports a single connection attempt with loopback tests.
The [L2 book](../src/book/l2.rs) supports offline replay and
[configurable depth checks](architecture.md#ordered-book-actions). USDⓈ-M is scaffolding.
No live connector or integrated book has passed acceptance.

**Next work** is to compare pinned and unpinned scheduling on Linux and
develop [exchange connectors](#phase-4--exchange-connectors).

## Development principles

- Phases group deliverables. The book can start once its input contract is
  defined. Spot and USDⓈ-M can develop and test protocols in parallel.
  Phase 5 brings the execution, delivery, book and connector work together.
- Check a deliverable when its implementation and tests land. A phase also
  needs its acceptance criteria and applicable [engineering](engineering/guidelines.md)
  and [security](engineering/security.md) checks.
- Measure each hot path from its first implementation. Retain fixtures, runnable
  benchmarks, profiles, resource limits, baselines and evidence gaps under the
  [testing workflow](engineering/testing.md#continuous-benchmarking-and-profiling).
- Apply the [connection acceptance matrix](engineering/connections.md#acceptance-and-observability)
  cumulatively through Phases 4–7 as each capability becomes available.

## Phase 0 — Shared Market Data

**Goal** · Let both products emit ordered actions without a shared wire protocol.

- [x] Define [exact prices, quantities, scales and levels](../src/market_data/numeric.rs).
- [x] Identify [instruments](../src/market_data/instrument.rs) by venue, product and symbol with explicit units and precision.
- [x] Define [snapshot replacement, absolute updates and zero-quantity deletion](../src/market_data/action.rs).
- [x] Define [immutable view metadata](../src/market_data/view.rs) for version, cycle, validity, freshness and timing.

**Acceptance** · Tests distinguish the two BTCUSDT products, reject inexact values
and preserve scale context. Both connectors can use the shared actions while
keeping sequence and recovery rules local.

## Phase 1 — Runtime

**Goal** · Run each pipeline on its own dedicated worker.

- [x] Start [workers](../src/runtime/worker.rs), confirm readiness, report panic or exit and join on shutdown.
- [x] Verify requested [pipeline placement](architecture.md#pipeline-placement) before
  worker initialization and report actual CPU placement.
- [ ] Evaluate affinity, NUMA and memory locking against measured workloads. [#21](https://github.com/strait-systems/strait-rs/issues/21)

**Acceptance** · Tests cover partial startup, placement failure, panic and shutdown
timeout. Owners retain outstanding handles until join. Optional platform policies
require evidence before adoption.

## Phase 2 — Pipeline

**Goal** · Deliver ordered inputs with bounded memory and independent failure signals.

- [x] Give each depth reader its own [bounded local FIFO](../src/connector/pipeline/queue.rs).
  Test item and retained-byte limits, ordered delivery and safe reuse across reconnects.
- [x] Validate aggregate item and retained-byte limits in [Pipeline setup](../src/connector/pipeline.rs)
  before allocating FIFOs. Assign stable reader slots with supervisor generations.
  [Failed setup](../tests/pipeline_setup.rs) prevents reception.
- [x] Coordinate pipeline readiness, cancellation and failure propagation.
  [Test reader reconnects](../tests/pipeline_lifecycle.rs) on the same worker
  with the same writer and healthy peers.
- [x] Implement [fair scheduling](architecture.md#fair-scheduling) for 1:1 and N:1
  pipelines. Test rotation, separate receive and processing limits, idle wakeups
  and overruns with a deterministic clock.
- [x] Exercise synthetic mixed, flooded, idle and over-budget turns and
  [investigate clock overhead and throughput](engineering/testing.md#scheduler-cost-under-load). [#20](https://github.com/strait-systems/strait-rs/issues/20)
- [ ] Repeat the [fairness scenarios](engineering/testing.md#pipeline-fairness)
  with live-path components as they land. [#26](https://github.com/strait-systems/strait-rs/issues/26)
- [ ] Recheck throughput and tail latency on a pinned reference worker. [#22](https://github.com/strait-systems/strait-rs/issues/22)
- [ ] Evaluate [phase timing optimizations](https://github.com/strait-systems/strait-rs/issues/19)
  with representative writer work while preserving control progress.
- [x] Measure [synthetic FIFO depth, oldest input age and residence time](engineering/testing.md#synthetic-reader-load).
  [Overflow one source](../tests/pipeline_lifecycle.rs) and verify independent
  failure delivery and progress on healthy peers.

**Acceptance** · Tests verify ordering and safe buffer reuse. A full or idle queue
cannot hide cancellation, peer failure or overflow. Lost continuity stops further
application from the affected cycle.

## Phase 3 — L2 Book

**Goal** · Build an exchange-independent L2 engine testable without sockets.

- [x] Implement bounded snapshot replacement, absolute updates, deletion and best bid/ask.
- [x] [Replay ordered batches](../tests/l2.rs) against an [independent reference book](engineering/testing.md#independent-correctness-reference).

**Acceptance** · Compare all retained levels and best prices after each action.
Test precision, ordering, rejection of shallow or empty sides and capacity failures. See the
[storage baseline](engineering/testing.md#l2-storage). Profile large
Spot batches once the writer integrates the book. [#24](https://github.com/strait-systems/strait-rs/issues/24)

## Phase 4 — Exchange Connectors

**Goal** · Synchronize BTCUSDT independently for both Binance products.

| Deliverable | Spot | USDⓈ-M perpetual |
| --- | --- | --- |
| Depth and snapshot decoding | Implemented offline | Pending |
| Sequence gate and generated interval tests | Implemented offline | Pending |
| WebSocket depth subscription and lifecycle | [Direct BTCUSDT subscription](engineering/connections.md#spot-sbe-diff-depth), supervision pending | Pending |
| Snapshot acquisition | WebSocket API SBE planned | REST planned |
| Bounded replay, supervision and recovery | Pending | Pending |
| Offline connector acceptance | Partial | Pending |

Use the [supervisor handoff](engineering/connections.md#supervisor-handoff)
and [recovery decisions](engineering/connections.md#recovery-decisions) when
designing each Spot interface. Deliver the following steps in order.

1. Subscribe to BTCUSDT depth and report transport and upgrade failures.
2. Correlate bounded snapshot requests, deadlines and venue responses.
3. Give the writer ownership of alignment, bounded replay and invalidation.
4. Exercise one complete attempt against a local server, including shutdown.
5. Supervise replacement on the same worker with bounded retries and
   admission. Verify recovery before integrating consumer publication.

Enforce shared limits from the first retrying implementation. Expand the
connection manager to coordinate multiple connections in Phase 6.

**Acceptance** · Document each feed and test its rules independently. Both products
must pass [offline acceptance](engineering/testing.md#connector-acceptance) and
[Phase 4 connection checks](engineering/connections.md#acceptance-and-observability)
for alignment, gaps, disconnects, overflow, stale inputs, bounded retries and
shutdown. Record per-product decode, sync and queue residence p50, p95, p99
and p99.9. Extend offline Spot fuzz coverage ([#23](https://github.com/strait-systems/strait-rs/issues/23)).
Live checks remain optional.

## Phase 5 — Integration

**Goal** · Publish usable views from one logical writer per instrument.

- [ ] Replay both products through the same engine with separate book instances.
- [ ] Rebuild the [instrument catalog](architecture.md#instrument-identity-and-metadata)
  with reordered symbols and verify that old inputs and views cannot be
  interpreted using the new mapping. [#25](https://github.com/strait-systems/strait-rs/issues/25)
- [ ] Publish ordered `Syncing`, `Live` and `Invalid` transitions and independent freshness.
- [ ] Publish one [latest view](architecture.md#consumer-views-and-validity) per
  instrument and support independent, on-demand reads of complete snapshots.
- [ ] Provide a runnable single-instrument example for each product.

**Acceptance** · Verify full book state, gap and disconnect recovery, inactivity,
catch-up, consumer age checks and [writer progress under consumer stalls](engineering/testing.md#publication-under-load).
Profile queueing and scheduling. Establish
receipt-to-publication and receipt-to-consumer budgets under sustained and burst
load for both products before expanding instrument count.

## Phase 6 — Multi-Instrument

**Goal** · Route multiple subscriptions while isolating each instrument.

- [ ] Route by full identity and validate tick sizes and quantity steps.
- [ ] Bound connection admission, multiplexing, per-instrument work and recovery.

**Acceptance** · Test symbol collisions, bursts, slow consumers, isolated rebuilds
and mass reconnects. Verify fairness, aggregate resource limits and latency
budgets as instrument count grows.

## Phase 7 — Production Hardening

**Goal** · Sustain predictable latency and recovery under load and faults.

- [ ] Add per-venue, product and instrument metrics and bounded tracing.
- [ ] Run stable-runner regression checks and optimize measured bottlenecks.
- [ ] Inject stalls, malformed inputs and reconnect loops during long-running tests.

**Acceptance** · Retain before/after profiles and verify p99/p99.9 budgets,
throughput, memory plateau, CPU headroom, queue pressure, task and socket cleanup
and recovery isolation against the [production criteria](engineering/guidelines.md#production-acceptance).

## Phase 8 — Multi-Exchange

**Goal** · Validate the shared boundaries with OKX after the Binance milestones.

- [ ] Choose the first OKX product and feed. Keep units, snapshot alignment,
  sequencing and recovery rules in the connector.
- [ ] Add offline acceptance, replay, examples and venue-specific profiles.

**Acceptance** · Demonstrate correct reuse of the shared data types and L2 engine
against the selected protocol and verify shared-path budgets before adding venues.
