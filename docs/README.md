# Strait documentation

Strait covers public market data and local L2 books, starting with Binance Spot
and USDⓈ-M perpetual futures on `BTCUSDT`. Each product owns its protocol and
recovery rules. Each instrument has one writer for book updates and publication.
Order entry, private accounts, strategies and risk management are outside scope.

## Start here

- **Run the current code.** [Replay Spot fixtures](engineering/testing.md#spot-sbe)
  and run [component benchmarks](engineering/testing.md#component-benchmarks).
- **Understand the design.** [Architecture](architecture.md) maps the proposed
  data flow, state ownership and worker lifecycle to Rust modules.
- **Plan a contribution.** The [roadmap](roadmap.md) tracks the remaining work,
  including live connections, recovery and shared book integration.

## Engineering requirements

| When working on | Read |
| --- | --- |
| State ownership, resource use and implementation rules | [Engineering](engineering/guidelines.md) |
| Types, dependencies, timing boundaries, freshness and load budgets | [Latency](engineering/latency.md) |
| Fixtures, correctness checks, benchmarks and profiling | [Testing](engineering/testing.md) |
| Connection lifecycle, sequence continuity, retries and capacity | [Connections](engineering/connections.md) |
| Untrusted inputs, task supervision, dependencies and CI trust | [Security](engineering/security.md) |

## Repository workflow

See [Contributing](../CONTRIBUTING.md) for branches, checks and reviews.
