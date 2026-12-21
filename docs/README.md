# Documentation Guide

For a quick introduction to the implemented low-latency mechanisms and their evidence,
start with the [design walkthrough](low-latency-design.md).
Read [design and scope](design.md) for project direction, then [architecture](architecture.md)
for modules and data flow. Before implementing a component, read its applicable
contracts below. The repository has a partial Spot connector with protocol decoding, bounded
transport/writer integration, recovery and local freshness checks. Consumer book
publication and broader pipeline acceptance remain incomplete.

## Design and Engineering

| Document | Owns |
| --- | --- |
| [Design and scope](design.md) | Concise project boundaries and design decisions |
| [Low-latency design walkthrough](low-latency-design.md) | Visitor overview of implemented mechanisms, evidence, tradeoffs, and planned architecture |
| [Architecture](architecture.md) | System context diagram, scope boundaries, module responsibilities, data flow, and initial interfaces |
| [L2 market data contract](market-data-contract.md) | Shared snapshot and increment rules, venue normalization and rejection behavior |
| [Production engineering](engineering.md) | Single-writer ownership, implementation rules, string/allocation/CPU/syscall requirements |
| [Latency requirements](latency.md) | Day 0 operating contract, type/crate evaluation, timing boundaries, workloads, budgets, and regression policy |
| [Testing and performance](testing.md) | Executable correctness evidence, benchmark/profile workflow, fixtures, and implementation gates |
| [Paired execution probe](paired-execution.md) | Dedicated reader/runtime and polling writer skeleton, affinity policy, lifecycle tests and synthetic load evidence |
| [Bytes payload](bytes-payload.md) | Immutable payload ownership, retained-memory accounting, migration tests and measurements |
| [WebSocket reserve experiment](websocket-reserve-experiment.md) | Isolated stock/candidate buffer-reservation comparison, receive regression tests and retention-sensitive results |
| [WebSocket transport](websocket-transport.md) | Single-attempt receive/control owner, dedicated reader runtime, local-server faults and initial TCP measurements |
| [Multi-connection load probe](websocket-multi-load.md) | Shared/dedicated reader and writer-group comparisons, planned-arrival delays, control RTT and overload evidence |
| [Session foundations](session-foundations.md) | Implemented single-attempt lifecycle/queue/watchdog primitives, initial measurements, and integration gaps |
| [Connections](connections.md) | Connection lifecycle, backoff/jitter, sequence continuity, stale detection, and aggregate capacity |
| [Security and resilience](security.md) | Untrusted input, task supervision, supply chain, and security verification |
| [Roadmap](roadmap.md) | Implementation phases and milestone acceptance |
| [Spot SBE](spot-sbe.md) | Selected feed/schemas, implemented protocol-core scope, replay and evidence |
| [Spot writer](spot-writer.md) | Bounded L2 engine, single-instrument decode/sync/apply ownership, local socket integration and initial performance evidence |

Keep detailed requirements in their owning document. Other documents summarize and
link to them; skill instructions apply these contracts rather than maintain copies.
Architecture can specify an initial interface while the engineering contract states
the invariant that every implementation of it must preserve.

## Contributor Tooling

[Shared agent skills](contributing/agent-skills.md) explains the portable skill
sources, Codex/Claude discovery, invocation, and layout validation. Agent routing
is defined in [AGENTS.md](../AGENTS.md).

## Maintainer Setup

- [AI review](maintainers/ai-review.md): credentials, opt-in switch, PR eligibility,
  report publication, and review disposition.
- [Branch protection](maintainers/branch-protection.md): remote rulesets, required
  checks, and the feature → `dev` → `main` PR flow.

These setup guides are for repository maintainers. Remote GitHub settings are not
activated by documentation or local workflow validation alone.

- [Spot initial snapshot catch-up](spot-recovery.md): bounded retained increments, retry tickets and independent snapshot-result ingress.

- [Spot persistent snapshot session](spot-snapshot-session.md): WebSocket API acquisition, bounded shared admission, deadlines and local integration evidence.

- [Spot single-attempt bootstrap](spot-bootstrap.md): raw stream startup, dedicated reader/writer ownership, admission and joined shutdown.

- [Spot supervisor 图解](spot-supervisor.md): 状态机、退出时序、generation/cycle 隔离、typed failure 与 bounded full-jitter retry。

The [Spot freshness prototype](spot-freshness.md) adds independent idle watchdog checks,
local timing evidence and use-time freshness evaluation; immutable consumer book
publication and production latency acceptance remain pending.
