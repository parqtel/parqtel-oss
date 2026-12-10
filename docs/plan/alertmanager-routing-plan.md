# Implementation Plan: Prometheus Alertmanager-Compatible Routing, Grouping, Inhibition & Multi-Channel Notifiers

## 1. Objective & Scope
Replicate core Prometheus Alertmanager routing, grouping, inhibition, silence suppression, and notification lifecycle semantics inside `parqtel-oss`, with native receivers for **Slack**, **PagerDuty**, and **Microsoft Teams** configured via `config/default.toml` (and `PARQTEL__` Figment environment overrides).

---

## 2. Engineering Guardrails (Mandatory)
1. **Rust Safety & Style:**
   - Strictly obey `#[forbid(unsafe_code)]`.
   - Zero `unwrap()`, `expect()`, or `panic!()` in non-test code; pass `make lint` (`cargo fmt --check` + `cargo clippy --all-targets -- -D warnings`).
   - Use `thiserror` for domain/library errors and `anyhow` at the CLI/binary boundary.
   - All network I/O and timer loops must be non-blocking `tokio` async tasks.
2. **Test Coverage (~100% Target):**
   - Achieve near-100% line and branch coverage on every new and modified module.
   - Use deterministic virtual time (`tokio::time::pause()` / `advance()`) for all `group_wait`, `group_interval`, `repeat_interval`, and retry backoff tests.
   - Use local HTTP mock servers (`wiremock` or `mockito`—check `Cargo.toml` dev-dependencies first) to verify exact outbound JSON payloads, headers, HTTP status handling, and retry logic for Slack, PagerDuty, and Microsoft Teams.
   - Verify coverage using `cargo llvm-cov` or `cargo tarpaulin`.
3. **Git Workflow & Pre-Push Gate:**
   - Create and work on branch `feat/alertmanager-routing`.
   - Commit iteratively after each phase passes `make lint` and `make test`.
   - Every commit message **must** include:
     ```text
     Co-Authored-By: Claude <noreply@anthropic.com>
     ```
   - **STOP GATE:** Do **NOT** execute `git push`. Once all offline coding, unit/mock tests, coverage checks, and a local `parqtel serve` smoke verification succeed, pause and ask the user for live Slack, PagerDuty, and Microsoft Teams credentials/webhooks to run end-to-end live tests together before pushing.

---

## 3. Codebase Discovery Checklist (Phase 0)
Before writing code, inspect:
- `Cargo.toml` (existing HTTP clients like `reqwest`, regex crates, `tokio`, `serde`, and test dependencies).
- `config/default.toml` and Figment configuration structs (`PARQTEL__` layered loading).
- Existing alert engine state machine (`Inactive -> Pending -> Firing -> Resolved`), label/tag representation on alerts (`service.name`, `k8s.namespace.name`, custom tags), and evaluation loop (`15s` interval).
- Existing HTTP handlers for `/api/v1/alerts`, `/api/v1/alerts/routes`, `/api/v1/alerts/silences`, and `/api/v1/rules`.

---

## 4. Sub-Agent Workstream Breakdown

### Sub-Agent A: Alertmanager Configuration Schema & Matcher/Routing/Inhibition Engine
1. **Configuration Structs (`[alerting.routing]` in `config/default.toml`):**
   - Support layered Figment config + `${ENV_VAR}` / `{env:...}` secret resolution so API tokens and webhook URLs can be injected via environment variables without hardcoding secrets in TOML.
   - **`global`:**
     - `resolve_timeout`: duration (default `5m`).
     - `http_timeout`: duration (default `10s`).
     - `retry_initial_backoff`: duration (default `1s`), `retry_max_backoff`: duration (default `30s`), `retry_max_attempts`: usize (default `3`).
   - **Hierarchical `route` tree:**
     - Root `RouteConfig` + recursive `routes: Vec<RouteConfig>`.
     - Matchers supporting all four Alertmanager operators on any alert label or source workload tag:
       - `=` (exact string match)
       - `!=` (negative exact match)
       - `=~` (anchored regex match, pre-compiled at config load with validation error on invalid regex)
       - `!~` (negative anchored regex match)
     - `continue: bool` (default `false`; if `false`, stop matching sibling routes after the first child match; if `true`, continue evaluating subsequent sibling routes so a single alert can fan out to multiple teams/channels).
     - `group_by: Vec<String>` (list of label names to aggregate alerts by; support special `"..."` value to disable grouping and treat every unique alert fingerprint as its own group).
     - `group_wait: Duration` (default `30s` — initial buffering window before sending first notification for a new group).
     - `group_interval: Duration` (default `5m` — minimum interval between notifications when new alerts join an already-notified group).
     - `repeat_interval: Duration` (default `4h` — minimum interval before re-sending an unchanged firing group).
     - `receiver: String` (must reference a defined receiver name; validate at startup and fail fast with clear error on dangling receiver references).
   - **Inhibition Rules (`inhibit_rules: Vec<InhibitRule>`):**
     - `source_matchers`: matchers identifying high-priority firing alerts (e.g., `severity="critical"`).
     - `target_matchers`: matchers identifying lower-priority alerts to suppress (e.g., `severity="warning"`).
     - `equal: Vec<String>`: label keys whose values must be identical between the firing source alert and the target alert for inhibition to trigger (e.g., `["cluster", "service.name"]`).
2. **Routing & Suppression Evaluator:**
   - Given an alert's label set:
     1. Check active silences (`/api/v1/alerts/silences`). If silenced, mark suppressed (`suppressed_silence`).
     2. Check active firing alerts against `inhibit_rules`. If inhibited, mark suppressed (`suppressed_inhibit`).
     3. Traverse the `route` tree depth-first, inheriting parent `group_by`, `group_wait`, `group_interval`, `repeat_interval`, and `receiver` whenever a child route omits them, returning all matched `ResolvedRoute` targets.

---

### Sub-Agent B: Stateful Grouping Dispatcher, Deduplication & API Endpoints
1. **Bounded-Memory Grouping Engine:**
   - Key active alert groups by `(route_path_id, group_key_hash)` where `group_key_hash` is a deterministic hash of sorted `(label_key, label_value)` pairs from `group_by`.
   - Enforce a configurable max active group bound (e.g., `max_active_groups`, default `10_000`) with eviction of oldest resolved/idle groups to prevent unbounded memory growth.
   - Implement exact state transitions per group:
     - **New group:** Enter `WaitingInitial` state for `group_wait`, accumulating incoming alerts; flush batch at deadline.
     - **Active group with new alerts:** Wait until `last_notified + group_interval` before flushing delta/updated batch.
     - **Active group unchanged:** Re-notify only once `last_notified + repeat_interval` is reached.
     - **Resolved alerts:** Track resolved members; send resolved notification (when receiver has `send_resolved = true`) and garbage-collect empty/fully-resolved groups after retention window.
2. **Retry & Delivery Worker:**
   - Asynchronous per-receiver dispatch queue with exponential backoff + jitter.
   - Retry transient errors (`429 Too Many Requests` honoring `Retry-After` if present, `500`, `502`, `503`, `504`, network timeouts).
   - Do **not** retry permanent client errors (`400`, `401`, `403`, `404`); log structured error and increment failure metric.
3. **Observability & HTTP APIs:**
   - Expose Prometheus metrics on `/metrics`:
     - `parqtel_alert_notifications_total{receiver, channel, status}` (`status` in `success`, `failure`, `suppressed_inhibit`, `suppressed_silence`)
     - `parqtel_alert_notification_duration_seconds{receiver, channel}`
     - `parqtel_alert_active_groups`
   - Update `GET /api/v1/alerts/routes` to return the active routing tree and configured receivers with all secrets/tokens/webhook URLs redacted (`***REDACTED***`).
   - Add `POST /api/v1/alerts/test_route` accepting `{"labels": {"severity": "critical", "service.name": "checkout"}}` and returning matched routes, receivers, grouping keys, and inhibition/silence status without sending external requests.

---

### Sub-Agent C: Native Receiver Integrations (Slack, PagerDuty, Microsoft Teams)
Define a clean async `Notifier` trait:
```rust
#[async_trait]
pub trait Notifier: Send + Sync {
    fn name(&self) -> &str;
    fn channel_type(&self) -> &'static str;
    fn send_resolved(&self) -> bool;
    async fn send(&self, batch: &NotificationBatch) -> Result<(), NotificationError>;
}