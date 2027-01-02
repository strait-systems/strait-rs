# Strait

**Low-latency CEX market data connectivity and local order books in Rust.**

> **Status:** Early development. Spot SBE depth/snapshot decoding and a pure sequence
> gate are implemented with offline fixtures. The [L2 book](src/book/l2.rs) is tested
> independently. The [WebSocket reader](src/connector/websocket.rs) runs on
> loopback with the pipeline. An optional [Spot BTCUSDT subscription](docs/engineering/connections.md#spot-sbe-diff-depth)
> supports one connection attempt. Live validation, recovery and book integration
> remain planned. APIs are unstable.

Strait is an open-source Rust project focused on public market data: exchange feeds, snapshot/update synchronization,
sequence validation, local L2 books, and recovery. **Low latency is a core design
requirement**, with particular attention to p99 and p99.9 tail latency from message
receipt to a usable consumer view. Correctness remains mandatory.

Benchmarking and profiling start with the first implemented components and continue
through every development phase; see the [measurement workflow](docs/engineering/testing.md#continuous-benchmarking-and-profiling).
Type design, crate selection, strings/copies, allocation/reclamation, CPU and syscall
costs, queueing, task handoffs, and publication are part of the latency budget. **Single writer per instrument** is the default
mutation model. High-frequency production use is the acceptance target, not a
claim about the current implementation.
Numerical targets will be set from reproducible baselines on documented hardware.
Local microbenchmarks cover Spot SBE decoding, book actions, L2 storage and view metadata.
See [latency requirements](docs/engineering/latency.md).

## High-frequency & Low-latency Design

The first implemented component is the **offline Spot SBE protocol core**:

- **Bounded decoding:** validate message layouts and count/byte limits before using generated accessors.
- **Exact numerics:** checked integer prices/quantities, with conversion factors prepared once per batch.
- **Reusable storage:** preallocate one level buffer and return borrowed views; the small-fixture probe records zero warmed heap allocations.
- **Explicit sequence acceptance:** the gate advances only after the writer’s synchronous book operation succeeds.

Shared [view metadata](src/market_data/view.rs) records the instrument, cycle,
version and publication-time status. Consumers can recheck freshness without
new input. Subscription delivery and publisher health checks remain planned.

See the [Spot protocol and fixtures](tests/fixtures/binance/spot/README.md#offline-protocol) and
[offline benchmarks](docs/engineering/testing.md#component-benchmarks).
Integrated throughput and p99/p99.9 latency remain unmeasured.

## Initial Scope

Initial development targets **Binance Spot** and **Binance USDⓈ-M perpetual
futures** in parallel, starting with `BTCUSDT` in each market. Both connectors share
market data types and an exchange-independent L2 book, while keeping product-specific
protocol rules separate. Instrument identity includes the product type.

Order entry, private account streams, strategies, and risk management are out of scope.
OKX and other exchanges are deferred until the Binance paths are proven.

## Architecture

[![Proposed trading-system context around Strait](docs/architecture.svg)](docs/architecture.md#system-context)

See the [architecture walkthrough and full-size diagram](docs/architecture.md#system-context)
for writer ownership, latest market views, and connection supervision. The diagram
also shows external strategy, OMS, risk, and persistence concepts; these remain
outside Strait's current public market-data scope and are not implemented features.
Failure/recovery flows are omitted from the overview and specified in the contracts.

## Plan

- **Phases 0–2** define shared market data, worker lifecycle and bounded delivery.
- **Phases 3–5** develop the L2 book and Binance connectors, then integrate them
  and measure receipt-to-view latency.
- **Phases 6–8** expand to multiple instruments, verify resilience under load
  and validate the shared engine with OKX.

See the [roadmap](docs/roadmap.md) for current progress and acceptance criteria.

## Development

Keep a single crate with independent `connector::binance::spot` and
`connector::binance::usdm` modules. Rust 1.88 or later is required.

Contributions, bug reports, and design discussions are welcome. Follow the
[Git workflow](CONTRIBUTING.md) for branches, commits and PRs,
along with the documented correctness, latency and validation requirements.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
cargo test --locked --doc --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --all-features
```

AI skill reviews can run on PRs through GitHub Actions; see
[CI setup and report behavior](.github/ai-review.md).

## Documentation

Start with the [documentation guide](docs/README.md) for engineering requirements,
contributor workflows and maintainer setup. See the [architecture](docs/architecture.md)
for module boundaries and the [roadmap](docs/roadmap.md) for planned work.

## License

Licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option.
