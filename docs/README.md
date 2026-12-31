# Documentation

Documentation for Parqtel, an open-source SRE telemetry store.

**Start here:** [Getting started](getting-started/getting-started.md) ·
[Configuration](operations/configuration.md) ·
[Architecture](development/architecture.md) ·
[Object storage](operations/object-storage.md)

## Getting started

| | |
|---|---|
| [Getting started](getting-started/getting-started.md) | First 15 minutes: install, ingest, query |
| [Tutorials](getting-started/tutorials.md) | Guided walk-throughs of common tasks |
| [FAQ](getting-started/faq.md) | Short answers to common questions |

## Guides

| | |
|---|---|
| [Ingestion on-ramps](guides/ingestion.md) | OTLP, generic JSON, remote_write, Kafka, pipelines, limits |
| [PQL guide](guides/pql-guide.md) | ParQL metrics, ParqtelQL log/trace search, pipelines |
| [Query functions](guides/query-functions.md) | Supported function surface and gaps |
| [MCP](guides/mcp.md) | Model Context Protocol server and its eleven read-only tools |
| [Best practices](guides/best-practices.md) | Sizing and operating guidance |
| [Argo Rollouts](guides/argo-rollouts.md) | Progressive delivery on Kubernetes |
| [Agent on-ramps](../examples/agents/README.md) | Collector, Vector, Fluent Bit and Filebeat configurations |

## Operations

| | |
|---|---|
| [Configuration](operations/configuration.md) | Every knob, environment variable and TOML key |
| [Deployment](operations/deployment.md) | Docker, Kubernetes, Helm, systemd |
| [Object storage](operations/object-storage.md) | S3-compatible, Azure Blob and Google Cloud Storage; catalog, cache and failure modes |
| [Security](operations/security.md) | Auth, OIDC, TLS, datasets, audit, egress |
| [Alerting](operations/alerting.md) | Rules, routes, silences, receivers and delivery metrics |
| [High availability](operations/high-availability.md) | Independent two-replica mode, collector fan-out, alert dedupe and rollback |
| [Edge mode](operations/edge-mode.md) | Single-node topology, sizing and deliberate non-goals |
| [Performance and sizing](operations/performance-sizing.md) | Memory and disk for your ingest rate |
| [Upgrading from 0.6.3](operations/upgrading-to-1.0.md) | Order of work, behaviour changes and rollback |
| [Head-to-head benchmark](performance/comparison.md) | Reproducible query comparison harness |
| [Troubleshooting](operations/troubleshooting.md) | Symptoms, metrics to check, fixes |
| [Known issues](operations/known-issues.md) | Caveats worth knowing before you deploy |

## Development

| | |
|---|---|
| [Architecture](development/architecture.md) | Runtime, write/read paths, storage, security and delivery |
| [Diagrams](development/diagrams.md) | Animated SVG architecture, ingest, query, storage and alert visuals |
| [Developer guide](development/developer-guide.md) | Local setup, conventions, repository layout |
| [Testing](development/testing.md) | Test strategy and how to run each layer |
| [Test plan](development/test-plan.md) | End-to-end scenarios |
| [CI/CD](development/ci-cd.md) | Pipelines, gates, workflow layout |
| [Release process](development/release.md) | Semver policy, cutting and verifying a release, changelog automation |
| [Efficiency plan](development/efficiency-plan.md) | Measured engine performance and optimisation backlog |
| [1.0 qualification report](development/qualification-1.0.md) | Gates measured, failed and not tested for 1.0 |
| [Query planner design](development/query-planner-design.md) | Proposed shared pushdown, explain and execution bounds |
| [R3 findings and Phase 2b design](development/r3-findings.md) | R3 probe evidence, memory conclusion and gated binary-footer design |
| [Memory backlog](development/memory-backlog.md) | Measured query and ingest memory findings |
| [HA pair design record](development/ha-pair-plan.md) | Design and UAT record for the two-replica mode (shipped) |
| [ADR 0001: object storage](development/adr-0001-object-storage.md) | Decision record for the S3-compatible block store (accepted) |
| [ADR 0002: SQL surface](development/adr-0002-sql-surface.md) | Proposed; not pursued in this build |
| [ADR 0003: enterprise forwarding](development/adr-0003-enterprise-forwarding.md) | Proposed; forward blocks to Parqtel Enterprise by reference |
| [Glossary](development/glossary.md) | Terminology |

## Reference

| | |
|---|---|
| [HTTP API](api/openapi.yaml) | OpenAPI 3 description, also served at `/oas` |
| [HTTP API reference](reference/api.md) | Every endpoint, verified against the router |
| [Performance](performance/README.md) | Measured results and how each was obtained |
| [Durability](performance/durability.md) | WAL, flush ordering, crash recovery |
| [Hot path](performance/hot-path.md) | Measured hot-path optimisations |
| [Compaction](performance/compaction.md) | Compaction behaviour and tuning |
| [Block pruning](performance/block-pruning.md) | Time and series pruning inside block files |
| [Query evaluation](performance/query-evaluation.md) | Evaluator cost and measured query paths |
| [Series index](performance/series-index.md) | Lazy series table and its footer format |
| [Log index](performance/log-index.md) | Log skip-index granules and prefilters |
| [Query index research](research/parqtel-query-index-research.md) | Historical research note (2026-11) on index and scan designs |

## Brand

| | |
|---|---|
| [Brand identity](brand/README.md) | Logo system, colour palette, typography, voice, hero copy and asset index |

## Scope

Parqtel is a **metrics, logs and traces store with an SRE console, alerting and
optional object storage**. It is not a general-purpose log aggregator, a
distributed consensus system, or a metrics warehouse replacement. For where it
sits relative to other tools, see the [FAQ](getting-started/faq.md).

## Accuracy

Performance numbers say how they were measured. A figure with no stored output or
benchmark harness is marked UNVERIFIED. Where a measurement showed that an optimisation was not worth doing,
that is recorded too. The
[historical labels-column dictionary experiment](performance/block-pruning.md#row-level-label-storage-historical-dictionary-experiment)
measured **0 %** benefit from Arrow dictionary encoding because Parquet already
dictionary-encodes string columns. New indexed blocks now omit that column.
