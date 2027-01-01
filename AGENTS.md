# AGENTS.md - Parqtel OSS Agent Instructions

## Project Overview

Parqtel is an ultra-lightweight SRE observability engine written in Rust. It ingests OpenTelemetry (OTLP) metrics, logs, and traces and stores them as compressed Apache Parquet files. Single binary, ~15 MB Docker image (scratch-based, no shell).

## Repository Layout

```text
.
├── crates/                  Rust workspace members (one crate per concern)
│   ├── parqtel-core/        data models, storage engine, block index, scanner, compaction, WAL, config
│   ├── parqtel-ingest/      OTLP decoding, block rotation, crash-safe Parquet writing
│   ├── parqtel-query/       PromQL / LogQL execution, label matching, aggregation
│   ├── parqtel-alert/       alert rules, evaluation, state machine, built-in preset packs
│   ├── parqtel-pipeline/    recording rules, stream processing, expression evaluation
│   ├── parqtel-server/      Axum HTTP + gRPC server, handlers, embedded web console (the `parqtel` binary)
│   ├── parqtel-mcp-core/    shared MCP framework (JSON-RPC, rate limiting, tool registry)
│   └── parqtel-mcp-parqtel/ MCP server querying Parqtel metrics, logs, alerts, and topology
├── deploy/
│   ├── compose/             Docker Compose stack (Parqtel, Grafana, Prometheus, load generator, MCP)
│   ├── helm/parqtel/        Helm chart
│   ├── k8s/                 Kubernetes overlays, k3d config and helper scripts
│   └── systemd/             systemd unit
├── docs/                    user, operator and developer documentation (index: docs/README.md)
│   └── api/openapi.yaml     HTTP API description, embedded into the binary
├── rules/                   example alert rules, recording rules, pipelines, preset packs
├── scripts/                 bench/, load/, demo/, k8s/, checks/, release/
├── tests/e2e/               Go end-to-end tests against a Kubernetes deployment
├── examples/                integration examples
├── Dockerfile               production image
└── Makefile                 developer entry points (`make help`)
```

## Build & Test Commands

```bash
make build          # Debug build
make release        # Optimized release build (LTO, stripped)
make test           # cargo test --workspace
make lint           # cargo fmt --check && cargo clippy --workspace --all-targets --locked -- -D warnings (CI's exact command)
make run            # Start server locally (cargo run --bin parqtel -- serve)
make local-up       # Docker compose stack: Parqtel(9090) + Grafana(3000) + Prometheus(9091) + load-generator
make local-rebuild  # Rebuild images from current source and restart (REQUIRED after source changes)
make local-down    # Stop and remove the compose stack
make docker        # Build Docker image
```

## Key Facts (verify before documenting)

- **MSRV**: 1.95 (workspace `Cargo.toml`; the default build enables DataFusion via the `sql` feature, which requires rustc 1.95). Dockerfile `ARG RUST_VERSION=1.95`. CI matrix pins 1.95 — update all three together if bumping.
- **gRPC stack**: tonic 0.13 / prost 0.13 (hyper 1.x + h2 0.4 — RUSTSEC-2026-0258 fixed by the upgrade from tonic 0.11)
- **Arrow stack**: `arrow`/`parquet` 60.x (migrated from arrow2/parquet2 — RUSTSEC-2025-0038). Old arrow2-era Parquet blocks are unreadable by the current reader; wipe the data dir when upgrading across that boundary.
- **Binary name**: `parqtel` (not `parqtel-server`) — the crate is `parqtel-server` but `[[bin]] name = "parqtel"`.
- **Block index**: persisted as `index.json` (JSON sidecar, atomic tmp+rename), not bincode/`index.bin`.
- **Instant queries** (`/api/v1/query`) use a **5-minute lookback window** (`query.lookback_delta_ns`, default 300000000000 — the Prometheus default) — data older than that won't appear until flushed to a block and queried via `query_range`.
- **In-memory buffer**: metrics, logs, and traces are all queryable immediately after ingest via `MemoryBuffer`; the buffer is drained only when the holding block is durable, so buffered + flushed data never double-counts.
- **service.name label**: the scanner and ingest buffer both inject the dedicated `service_name` Parquet column back as the `service.name` label, so PromQL matchers like `http_requests_total{service.name="api"}` work for both buffered and flushed data. Trace decode merges resource attributes into span attributes (span attrs win).
- **OTLP gRPC**: `:4317` by default (`ServerConfig.grpc_bind_address`; empty string disables). tonic server implements all three collector services and routes through the same `ingest_proto` path as HTTP protobuf.
- **Label sets** (`parqtel_core::LabelSet`) are immutable and `Arc`-shared; the fingerprint and compact JSON are cached on the shared value. OTLP decode resolves attributes through `LabelInterner` (bounded, a pure cache). Build them with `try_from_iter`/`with`/`merge`; never assume two equal sets are the same allocation.
- **Memory buffer epochs**: every writer shard has an epoch, buffered metric points carry `(shard, epoch)`, and a finished block removes exactly the sealed epochs (`drop_sealed_metrics`); logs and spans drop the oldest `row_count` rows. The buffer must be fed under the same lock as the writer so both hold one order.
- **WAL ordering**: a block's commit position is the WAL's end taken while every shard is locked; commits and buffer drops are released in flush order (`FlushOrder`). Each block records the WAL span `(from, to]` it covers (Parquet footer key `parqtel.wal_range` + `BlockMetadata.wal_range`); startup runs `advance_wal_commit` after reconcile and before replay, following the chain of spans so rows already in a block are not replayed. Records are numbered by their **end** offset, the same number `append` returns. Logs and traces each own a generic `SerialRotator` instance (one flush in flight, WAL records framed before the lock).
- **Series table**: metric blocks are written series-by-series (then time) and carry `parqtel.series_index` in the Parquet footer (`storage/series_index.rs`; built by `metric_runs_to_block`, written by `write_block_file` for ingest, compaction and the engine). `open_block` parses it once into a `SeriesIndex` (cached, byte-budgeted) and strips the text from the cached footer. `SeriesSelector.equals`/`value_tests` only narrow; `filter` is the full matcher and always decides. Anything that writes a metric block must go through `metric_runs_to_block`; anything that changes the layout must keep `SeriesTable::validate` and the equivalence test (`indexed_scan_equals_unindexed_scan`) passing. Label-set fingerprints must stay process-independent (series limits are applied in fingerprint order).
- **Log skip index**: log blocks carry `parqtel.log_index` (`storage/log_index.rs`, built by `logs_to_block`, per 4096-row granule: time bounds, max severity, bloom over lower-cased body trigrams and attribute/resource `name=value` pairs). `LogColumnPrefilter` conditions (`body_contains_lower`, `attr_equals`, `min_severity`) must be *necessary* conditions of the row predicate; set `exact` only when the predicate is nothing more than severity + body-contains, because the scan then counts and ranks from three columns without calling the row filter. Filters may only skip granules, never decide rows.
- **Scans** (`Scanner::scan_filtered`, `scan_logs_counted_prefiltered`) take pushed-down predicates: a series filter evaluated once per distinct series per block, and a log column prefilter (severity/body) derived only from AND conjuncts. Callers that add a pushdown must keep the full row predicate as the final judge.
- **Compressed OTLP**: HTTP request bodies are gunzipped outside the size limits; gRPC accepts gzip.
- **Tail sampling**: `ingest.tail_sampling` policy (keep_errors, slow_trace_ms, sampling_ratio, per-service overrides) runs AFTER RED derivation — RED metrics see all spans; storage/buffer sees only sampled traces. Decisions are trace-coherent (deterministic trace_id hash); default keeps everything.
- **Span-metrics RED bridge**: server-kind spans automatically derive `traces_service_{requests,errors,duration_ms}_total` metrics (labels: `service`, `operation`, `service.name`) through the normal metrics path — wired in `server.rs` via the `with_span_metrics` channel.
- **Metric block levels**: `m_l0_` = one ingest flush (series-sorted by the final query-visible labels), `m_n_` = a normalised legacy block, `m_l1_` = a coalesced 5-minute window, `m_l2_` = a coalesced 2-hour window built from L1 sources. `storage/stream_compactor.rs` merges L0 → L1 with a streaming k-way merge (one Arrow batch at a time), bounded to 8 sources / 2 groups / 16 M rows per pass, and only when every source's WAL range is at or below the WAL commit point. The output footer records its sources (`parqtel.compacted_sources`); reconcile drops superseded sources after a crash, sources are deleted after a 5-minute grace period. An L0 block alone in its 5-minute window is promoted to L1 on its own once its 2-hour window has also closed (metrics only), so sparse sources do not stay at level zero. A second pass merges completed L1 windows into `m_l2_` (at most two merges per pass, same 16 M-row budget).
- **Scan admission**: one process-wide budget (`query.max_concurrent_scans`, default `min(cpus, 8)`) gates every block scan (`Scanner::try_reserve_scan_slot`); compaction draws from its own `query.compaction_scan_slots` budget (`try_reserve_compaction_slots`). Alert evaluation reads through its own background slots, half the query budget and at most four (`scanner::in_background_slot`), so its reads queue behind each other, never behind queries. Queries wait for the query budget. A scan wider than `query.max_scan_blocks` (default 1024) truncates and reports it. Counters are exported at `/metrics` (`parqtel_scan_*`).
- **Range-query bounds**: `parqtel_query::bounded_step` widens a range step so a query evaluates at most `query.max_samples_per_series` timestamps (`[start,end)`); the server applies it to both engines before executing and adds a `step widened` warning, and `QueryExecutor::execute[_ast]` re-applies it. Input samples are never truncated: `query.max_raw_samples` is a shared `RowBudget` charged as blocks are decoded (`scanner/metrics.rs`), buffered/remote points count first, and exceeding it is `Error::Validation` (HTTP 400). Budget errors must not trigger the indexed-to-full-scan retry.
- **Rollup tiers**: `storage/rollup.rs` builds `rollups/5m` (one block per UTC hour, from raw) and `rollups/1h` (one block per UTC day, from 5m) with their own `BlockIndex` + sidecar; only for `role=all` without `object_store`. Windows are built once, after `max(rollup.settle_secs, block_duration_secs + 300)`; the block footer (`parqtel.rollup`) is the coverage record and lists `skipped` metrics (histograms, summaries, over `rollup.max_points_per_build`) that must still be read from raw. `Bucket::then` merges adjacent buckets exactly, including cross-bucket counter resets. `RetentionHold` stops raw/5m retention from deleting data a successor tier does not yet cover. Rollup filenames use `r5m_`/`r1h_` and live outside the raw data dir listing, so raw reconcile cannot adopt them.
- **Block index sidecar**: `index.json` is `{"blocks": [...]}`. The shared label-value dictionary (10 K values per field, one per signal, not per-block copies) is a sibling `label_values.json`. The loader still accepts the legacy bare-array shape; older binaries cannot parse the new one.
- **Allocator**: `tikv-jemallocator` is the global allocator on non-MSVC targets (linked statically, so the runtime image is unchanged).
- **Releases**: `[workspace.package].version` in `Cargo.toml` is the only hand-edited version; `scripts/release/release_tool.py` writes every other site and `check` enforces agreement across the Helm chart, OpenAPI, README, versioned docs and `Cargo.lock`. `scripts/release/release.sh` (`make cut-release`) drives a release. The block between `<!-- changelog:auto-start -->` and `<!-- changelog:auto-end -->` is generated from conventional commits by git-cliff; CI fails when the committed block is stale (`make changelog` refreshes it). Semver: feat→minor, fix/perf/refactor/build→patch, breaking→minor while `0.x`. Details: `docs/development/release.md`.
- **Process roles**: `server.role` (`--role` / `PARQTEL_ROLE`) selects `all` (default), `writer`, `reader` or `compactor`; a role that does not run a subsystem does not mount its routes. Readers fetch writers' unflushed rows over `POST /internal/v1/buffer` (`query.writer_endpoints` + `query.internal_auth_token`); a writer returns every buffered row in the window (no timestamp cutoff: late rows are buffered beside new ones). With an object store, `OwnershipRegistry` scopes compaction and retention to locally produced blocks so a shard never retires a peer's data — except the compactor, which is the single authority for the bucket and retires the sources it merges (`ObjectCatalog::publish_with_retirements`); a writer or reader that sees a block leave the manifest drops only its own staged/cache copy (`BlockStore::discard_local`), never the bucket object, because the compactor's grace period or retention already owns deletion. Alerts evaluate only on `all` and on a `reader` with `server.alert_evaluator = true`; a routing config that cannot be built aborts startup instead of running with no dispatcher.
- **Reader partial results**: an answer that may miss a writer's unflushed rows carries `x-parqtel-incomplete: true` and `warnings` (writer unreachable or truncated, buffer overflow, stale catalog view, endpoints that never ask writers). Alerts on a reader do not resolve on incomplete data. Writers keep flushed rows for `storage::writer_linger_secs` (three catalog intervals, at most 10 minutes), the same window every node remembers merged-away block names for.
- **Per-principal limits**: `query.max_queries_per_principal` and `query.max_bytes_per_principal` (off by default; counts records decoded from blocks only).
- **Alert rule evaluation**: `tasks.rs` `rule_query` picks the engine as the query API does (aggregated or composed expressions use the AST evaluator over 30 steps ending at now). Span metrics (`traces_service_*`) are one point per span, not cumulative counters: use `sum_over_time`, never `rate`/`increase`. `make test-alert-presets` shortens preset ranges to 1m.
- **Docs**: `docs/development/diagrams.md` indexes the SVG architecture diagrams (the docs use no Mermaid runtime); `make docs-check` (script `scripts/checks/check_docs.py`) validates links, anchors, quoted paths and OpenAPI/router coverage.

## Code Conventions

- **No unsafe**: `#[forbid(unsafe_code)]` workspace-wide
- **No panics**: `unwrap_used`, `expect_used`, `panic` denied by clippy
- **Errors**: `thiserror` for libraries, `anyhow` for binary
- **Async**: Tokio with full features; blocking I/O (Parquet encode, scans) on `spawn_blocking` with pre-acquired semaphore
- **Config**: Figment layered (defaults → TOML → env → CLI)
- **Logging**: tracing + tracing-subscriber
- **Embedded UI**: single-file `crates/parqtel-server/src/ui.html`, no external requests, no frameworks, gzip+ETag served at `/ui`. Budget: ≤1000 KB gzipped (soft limit — keep it lean; it is a single file embedded in the binary). Keep it dependency-free and render-fast (no heavy libraries, no layout thrash on poll updates).

## Key Source Paths

- `crates/parqtel-server/src/main.rs` — configuration and subcommand dispatch; `cli.rs`, `commands.rs`, `server.rs` (serve wiring), `tasks.rs` (background tasks), `recovery.rs` (startup reconcile and WAL replay)
- `crates/parqtel-server/src/router.rs` — Axum routes; `handlers/` — HTTP handlers (`handlers/query/` is the query API); `ui.html` — embedded console
- `crates/parqtel-core/src/storage/` — `scanner/` (block scans), block writer, block/series/log indexes, compaction, retention
- `crates/parqtel-core/src/models/storage/schema.rs` — canonical Parquet schemas (metrics/logs/traces)
- `crates/parqtel-core/src/wal.rs` — write-ahead log
- `crates/parqtel-ingest/src/` — `decode/` (OTLP decoding), `service/` (block rotation, flush ordering, per-signal services), `writer.rs` (Parquet writing); `proto/` — OTLP definitions (compiled by `build.rs`)
- `crates/parqtel-query/src/` — `parser.rs` and `eval/` (PromQL), `logql/` (ParqtelQL), `executor/` (execution per signal), `pipeline*.rs`
- `crates/parqtel-alert/src/` — alert rules, evaluation, state machine
- `rules/` — example rules; `rules/presets/` holds ready-made alert packs, embedded into the binary and inert until copied into the rules dir — validated by `make test-presets-static` and `make test-alert-presets`
- Large modules are directories whose `mod.rs` documents the split; larger unit-test suites sit in a sibling `tests.rs` or `tests/` (see `docs/development/developer-guide.md`)

## Configuration

Layered via Figment (priority: CLI > env > TOML > defaults):
- `PARQTEL_BIND` — Server bind address (default `0.0.0.0:8080`)
- `PARQTEL_DATA_DIR` — Data directory (default `data`)
- `PARQTEL__STORAGE__COMPRESSION` — Compression codec (zstd/snappy/lz4/none)
- `PARQTEL__STORAGE__RETENTION_DAYS` — Retention period
- `RUST_LOG` — Log level

## API Endpoints

- **Ingestion**: gRPC `:4317` (OTLP default; all three collector services) + HTTP `/v1/metrics`, `/v1/logs`, `/v1/traces` (content negotiation: protobuf + JSON) + the `/json` ingest handlers (`/v1/metrics/json`, `/v1/logs/json`, `/v1/traces/json`) + Prometheus remote write `/api/v1/write`
- **Query**: `/api/v1/query`, `/api/v1/query_range` (also under `/promql` and `/parql`), `/api/v1/query_exemplars`, `/api/v1/series`, `/api/v1/metadata`, `/api/v1/sql`, `/api/v1/logs/{stream,tail}`, `/api/v1/labels`, `/api/v1/label/__name__/values`, `/api/v1/label/:name/values`, `/api/v1/logs`, `/v1/logs/count`, `/v1/logs/fields`, `/v1/logs/field_values`, `/v1/correlate`, `/v1/traces/search`
- **Alerts**: `/api/v1/alerts`, `/api/v1/rules`, `/api/v1/alerts/:id/{acknowledge,resolve}`, `/api/v1/alerts/routes`, `/api/v1/alerts/silences`
- **Alert rules**: `/api/v1/rules`, `/api/v1/recording_rules`, `/api/v1/pipelines`
- **Saved searches**: `/api/v1/saved_searches`, `/api/v1/saved_searches/:id`
- **PQL pipelines**: `/v1/search`, `/api/v1/pipelines`
- **Correlation**: `/v1/correlate`
- **Dashboards**: `/api/v1/dashboards`, `/api/v1/dashboards/:id`, `/api/v1/dashboards/:id/render`
- **Internal** (writers, token required): `/internal/v1/buffer`
- **Grafana SimpleJSON**: `/search`, `/query`, `/annotations`, `/tag-keys`, `/tag-values`
- **Ops**: `/health`, `/ready`, `/metrics`, `/oas`, `/ui`, `/debug/pprof/{profile,summary,memory}`, `/api/v1/stats` (storage/buffer/config snapshot), `/api/v1/ingest_rates` (live per-signal rates: current + 60s/5m/15m averages, gap_secs spike/gap detection, per-second sparkline history via `history_secs` param — default 180s, max 900s in-memory wheel)

## Documentation Ships With The Code

Every change updates the documentation it affects **in the same pull request**. A code change with stale docs is not done.

| If the change touches | Update |
|---|---|
| Config keys, defaults, env vars, CLI flags | `docs/operations/configuration.md`, and the Helm values or Compose files that expose them |
| HTTP routes, parameters, response fields, headers | `docs/api/openapi.yaml`, `docs/reference/api.md` |
| Query language or ingestion behaviour | the matching page in `docs/guides/` |
| MCP tools or their environment | `docs/guides/mcp.md` |
| `/metrics` names, failure modes, limits | `docs/operations/troubleshooting.md`, `docs/operations/known-issues.md` |
| Disk format, upgrade or rollback behaviour | `docs/operations/upgrading-to-1.0.md` |
| Components, data flow, storage layout, crate dependencies, release pipeline | `docs/development/architecture.md` and the SVG in `docs/assets/diagrams/` (rules in `docs/development/diagrams.md`; render it and look at it) |
| Facts or conventions agents rely on | this file |

Before pushing:

1. Search the docs for the old name, default or behaviour (`grep -rn "<old>" README.md docs deploy AGENTS.md`) and fix every hit.
2. Run `make docs-check`.
3. In the PR description, list the docs updated, or state why none are affected.

`make docs-check` checks links, anchors, quoted paths and route coverage. It cannot tell whether the text is true, so that is checked by reading it against the code.

## Git and Pull Requests

- Always land changes through a pull request, opened from a branch. Never push to `main` directly.
- Merge pull requests with a merge commit (`gh pr merge --merge`), not squash or rebase, so each branch's commits stay visible on `main`.
- Every commit an agent makes ends with `Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>`.

## Before Pushing to a PR Branch

- **Run `make lint` on the newest stable toolchain before every push.** CI's Lint job installs floating `stable`, which is newer than the MSRV, and new clippy lints appear there first. `make lint` runs CI's exact command, so one target is the source of truth. Run it as `rustup run stable make lint` (or with `cargo +stable`), and fix every error it reports before pushing. A pass on an older toolchain does not prove CI passes.
- **Keep test modules last.** Put `#[cfg(test)] mod tests` at the end of the file. Items after a test module trip `items_after_test_module`, which is denied by `-D warnings`.
- **Check each commit, not only the branch tip.** Build and test each commit on its own when the branch is split into several, so a commit never depends on a later fixup to compile.
- **Regenerate the changelog block after a user-visible commit lands on `main`.** The block goes stale whenever `main` gains a `feat`, `fix`, `perf`, `refactor` or `build` commit, including a merge commit. Run `make changelog` on a branch fresh from `main`, and open a `docs(changelog)` PR for it.
- **Test the crates you touched and their callers, then the whole workspace.** Run the tests of every changed crate and the crates that depend on it. Run `cargo test --workspace` before marking a PR ready.
- **Keep unrelated working-tree changes out of the commit.** Stage only the files for the change. Stash or leave untracked files alone; do not revert them.

## CI Pipeline

- **Lint**: fmt + clippy with `-D warnings`
- **Test**: All workspace tests + doc tests
- **SQL off**: build without the default `sql` feature
- **Parity Matrix**: function parity matrix is up to date
- **Docs Check** and **Release Metadata**: `make docs-check`, version agreement across release sites
- **MSRV**: Checks minimum supported Rust version (1.95 matrix — see Key Facts)
- **Security**: `cargo-audit` (installed via `taiki-e/install-action`, `--deny warnings`) + Trivy filesystem scan
- **Helm**: Lint chart with multiple value files
- **Docker**: Build + smoke test (health check + metrics endpoint)

## Security Notes

- Authentication is optional and off by default (`[auth]`): scoped static bearer tokens (`read`/`write`/`admin`, dataset globs) and OIDC login. When enabled, every data route requires a token or OIDC identity; `/health`, `/ready`, `/ui`, `/oas`, `/` and `/auth/*` stay public. Authorization is enforced by the HTTP router, not by the OTLP gRPC listener, which has no token layer (keep `:4317` on a private listener).
- Auth does not add TLS; pair it with in-process TLS (`server.tls`) or a terminating proxy.
- Ingest load shedding exists (`ingest.max_concurrent_requests`, `429` + `Retry-After`), but there is no per-client ingestion rate limit (recommend an auth proxy for that).
- Export CLI validates output path within data directory
- Container runs as non-root (UID 65532), read-only rootfs, all capabilities dropped

## Known Pitfalls for Agents

- `rg` may be broken locally (missing `libpcre2-8.0.dylib`) — use `grep -n` via bash
- Node may be broken locally (missing `libllhttp`) — validate UI JS via headless Chrome instead
- Headless Chrome: `"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new --disable-gpu --enable-logging=stderr --virtual-time-budget=15000 URL` to catch console errors
- Seeding demo data: OTLP JSON `attributes` must be **arrays of {key, value:{stringValue}}** (not plain objects); metric instant queries need points stamped within the last 5 minutes (`query.lookback_delta_ns`)
