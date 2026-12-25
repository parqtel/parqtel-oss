# Contributing to Parqtel

Thank you for your interest in contributing to Parqtel! We welcome contributions of all kinds: bug reports, documentation improvements, new features, and feedback.

## 1. Our Values
- **Performance**: We strive for the smallest resource footprint and fastest ingestion.
- **Safety**: We use Rust to ensure memory safety and avoid runtime panics.
- **Simplicity**: We prefer simple, explicit solutions over complex abstractions.
- **Inclusivity**: Please read and follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## 2. Reporting Issues
- **Bugs**: Use the [Bug Report](.github/ISSUE_TEMPLATE/bug_report.yml) template. The version, deployment method and a handful of `/metrics` counters are what make a report actionable.
- **Features**: Use the [Feature Request](.github/ISSUE_TEMPLATE/feature_request.md) template to propose new ideas.
- **Security**: Please report security vulnerabilities privately according to our [Security Policy](SECURITY.md).

## 3. Building and Running from Source

Prerequisites: Rust **1.88** (MSRV) and `protoc` for the OTLP schema
(`make build`/`make test` auto-fetch a pinned `protoc` into `.tools/`, or install
`protobuf-compiler` from your package manager).

```bash
git clone https://github.com/parqtel/parqtel-oss.git
cd parqtel-oss
cargo build --release

./target/release/parqtel serve                          # http://localhost:8080/ui
./target/release/parqtel --config <file.toml> serve     # with an explicit config
```

To build the container image locally instead of pulling a release:

```bash
docker build -t parqtel:local .
docker run -p 8080:8080 -p 4317:4317 \
  -v parqtel_data:/data \
  parqtel:local
```

For the full local stack with Grafana, Prometheus and a load generator, use
`make dev-setup` — that publishes Parqtel on `9090`, not `8080`.

### Common `make` targets

```bash
make help          # list every target
make dev-setup     # first-time local stack: copies .env, starts Compose
make build         # debug build (auto-fetches protoc into .tools/)
make release       # optimised build (thin LTO, stripped)
make test          # cargo test --workspace
make lint          # cargo fmt --check + cargo clippy --workspace -- -D warnings
make run           # start the server from source
make docker        # build the production image and report its size
make local-up      # start the Compose stack and wait until healthy
make local-rebuild # rebuild images and restart (required after source changes)
make load          # send synthetic data to localhost:9090
make perf-audit    # release build + full performance audit
make docs-check    # validate links, anchors, quoted paths, OpenAPI coverage
```

Run `make` with no target for the annotated list.

### Project conventions

- **No unsafe code** — `#[forbid(unsafe_code)]` workspace-wide.
- **No panics** — `unwrap`, `expect` and `panic` are denied by clippy.
- **Errors** — `thiserror` in libraries, `anyhow` at the binary boundary.
- **Async** — Tokio; blocking Parquet work runs on `spawn_blocking`.
- **Release profiles** — `release` (thin LTO, symbols stripped, unwinding) for local, CI and container builds; `release-dist` (fat LTO, single codegen unit) for published artifacts.

## 4. Pull Request Process
1. **Fork and Clone**: Create your own fork and clone it locally.
2. **Branch**: Create a feature branch (`git checkout -b feat/my-awesome-feature`).
3. **Prerequisites**: Rust **1.88** (MSRV — the workspace `Cargo.toml`, `Dockerfile`, and `ci.yml` move together) and `protoc` for the OTLP schema (`make build`/`make test` auto-fetch it, or `sudo apt-get install protobuf-compiler`).
4. **Develop**: Make your changes. Ensure you follow the [Developer Guide](docs/development/developer-guide.md).
5. **Test**: Run `make test` (`cargo test --workspace`) to ensure no regressions. CI adds `--locked` and runs doc tests (`cargo test --workspace --doc --locked`).
6. **Lint**: Run `make lint` (`cargo fmt --check` + `cargo clippy --workspace -- -D warnings`). CI is stricter: it adds `--all-targets --locked`, so also run `cargo clippy --workspace --all-targets --locked -- -D warnings` before pushing. `unsafe` code is forbidden workspace-wide.
7. **Commit**: Use [Conventional Commits](https://www.conventionalcommits.org/) (e.g., `feat: add support for S3 storage`) and include `Co-authored-by: parqtel[bot] <373598310+parqtel[bot]@users.noreply.github.com>`. To enable the repository's commit message template and hook automatically:
   ```bash
   git config core.hooksPath .githooks
   git config commit.template .gitmessage
   ```
8. **Submit**: Open a Pull Request against the `main` branch using the [default PR template](.github/PULL_REQUEST_TEMPLATE.md) or a specialized template in [.github/PULL_REQUEST_TEMPLATE/](.github/PULL_REQUEST_TEMPLATE/) (`feature.md`, `bug_fix.md`, `docs.md`, `chore.md`).

### Performance changes

If your PR claims to improve performance, it needs a measurement. State the
number, the command that produced it, and the dataset. "Improves performance"
without a before/after is not reviewable.

The repository has these benchmark harnesses, all runnable in release mode (more are in each crate's `examples/`):

```bash
cargo run --release -p parqtel-core    --example bench_bloom       # pruning and projection
cargo run --release -p parqtel-core    --example probe_labels_size # labels column cost
cargo run --release -p parqtel-query   --example bench_query_concurrency
cargo run --release -p parqtel-query   --example bench_logql
cargo run --release -p parqtel-server  --example perf_bench
```

Results, and the cases where measurement showed a proposed optimisation was not
worth doing, are in [docs/performance/README.md](docs/performance/README.md).
The harness currently runs by hand — see the open item in that doc about adding a
CI gate.

### Breaking changes

Changing a query's results, the on-disk block format, a configuration default,
or the HTTP API is a breaking change even when no signature changes. Say so in
the PR, and put it under **Unreleased** in [CHANGELOG.md](CHANGELOG.md).

### Review

Every PR is reviewed by at least one maintainer. Changes to storage, the write-ahead
log, ingest durability, configuration schema, CI or packaging have explicit owners
in [.github/CODEOWNERS](.github/CODEOWNERS).

## 5. Code Review Criteria
Every PR will be reviewed by at least one maintainer. We look for:
- **Correctness**: Does the code solve the problem?
- **Performance**: Does it introduce unnecessary overhead?
- **Tests**: Are there unit/integration tests for the new logic?
- **Documentation**: Are new features or configuration flags documented?

## 6. Community

- **Discussion**: [GitHub Discussions](https://github.com/parqtel/parqtel-oss/discussions) is where questions and proposals live.
- **Support**: see [SUPPORT.md](SUPPORT.md). Parqtel is maintained by volunteers; there is no guaranteed response time.
- **Security**: report privately per [SECURITY.md](SECURITY.md), not as an issue.

We look forward to your contributions!
