# Parqtel preset alert rules

Battle-tested starting-point alert rules for Kubernetes platforms and the
core components that every cluster depends on. Each preset is a single
YAML file (multi-document) that drops straight into Parqtel's rules
directory.

These presets exist because a greenfield Parqtel install alerts on nothing
by default: you get the engine (threshold evaluation, state machine,
noise suppression, notification routing) but no rules. The packs below are
the rules an SRE team would write in the first week — already shaped to
fit Parqtel's evaluation model, with per-rule runbooks and tuning notes.

## Packs

| File | Scope | Metrics required |
|------|-------|------------------|
| [`kubernetes-cluster.yaml`](kubernetes-cluster.yaml) | Node CPU/memory saturation, node NotReady, CrashLoopBackOff, restart loops, stuck Pending pods, deployment rollout stalls, volume pressure | kube-state-metrics + kubelet + OTel `k8sclusterreceiver` |
| [`coredns.yaml`](coredns.yaml) | DNS SERVFAIL/REFUSED, panics, cache misses, traffic drop | CoreDNS prometheus exporter (`:9153`) |
| [`external-secrets.yaml`](external-secrets.yaml) | Stale ExternalSecrets, sync failures, `Available=False`, never-synced | external-secrets controller + kube-state-metrics (with `externalsecrets`) |
| [`service-red.yaml`](service-red.yaml) | Rate/error/burst/traffic-drop for any traced service | Parqtel span-metrics RED bridge — **no extra instrumentation** |
| [`parqtel-self.yaml`](parqtel-self.yaml) | Ingest stall, query errors, memory, buffer backlog, flush time, compaction lag | Parqtel self-telemetry (`telemetry.otlp_enabled`) |

## Enabling a pack

The five packs are embedded in the binary (`crates/parqtel-alert/src/builtin.rs`)
and controlled by `[alerts.presets]`. The YAML files in this directory are the
source of those embedded packs. Parqtel does not scan `rules/presets/` itself
(`alerts.rules_dir` is read non-recursively), so copying a file is a separate,
optional path.

| Pack key | File | Canary metrics (any one activates the pack in `auto` mode) |
|---|---|---|
| `kubernetes` | `kubernetes-cluster.yaml` | `kube_node_status_condition`, `k8s.node.cpu.utilization` |
| `coredns` | `coredns.yaml` | `coredns_dns_requests_total`, `coredns_dns_responses_total` |
| `external-secrets` | `external-secrets.yaml` | `externalsecret_status_condition`, `externalsecret_created` |
| `service-red` | `service-red.yaml` | `traces_service_requests_total` |
| `parqtel` | `parqtel-self.yaml` | `parqtel_ingested_points_total`, `parqtel_ingest_gap_secs` |

```toml
[alerts.presets]
mode = "auto"              # off | auto (default) | all
include = ["coredns"]      # optional include-only list; wins over exclude
exclude = ["service-red"]  # skipped when include is empty
```

- `auto` (default): a pack activates once one of its canary metrics is seen.
  Startup and a periodic retry check for it. A pack that has activated stays
  active, and a rule you disable or delete over the API is not re-inserted.
- `all`: every selected pack activates at startup.
- `off`: no built-in packs.
- Rules from a pack carry the label `pack=<key>`. A rule id that already exists
  wins over the pack's copy.
- Unknown keys are logged as `unknown built-in alert pack key in config` and
  ignored. Env form: `PARQTEL__ALERTS__PRESETS__INCLUDE=coredns,kubernetes`.

To use a pack file directly instead (for example to edit thresholds), copy it
into the live rules directory:

```bash
cp rules/presets/coredns.yaml rules/          # or your mounted rules volume
docker restart parqtel                         # or: helm upgrade … --reuse-values
```

Set `alerts.rules_dir` (or `PARQTEL__ALERTS__RULES_DIR`) to change the
directory. In Kubernetes, mount the file as a ConfigMap and set
`alerts.rulesDir` to the mount path (the Helm chart supports this via
`extraVolumes` / `extraVolumeMounts`). Copy a file only when you also exclude
its pack key, otherwise the same rule ids load from both places and the file
copy wins.

## Feeding the metrics

Parqtel alerts evaluate **only** against data Parqtel has ingested. The
Kubernetes/CoreDNS/external-secrets metrics come from the standard
pipeline: an OpenTelemetry Collector running the `prometheus` receiver
(scraping kube-state-metrics, kubelet, coredns, the external-secrets
controller) and the `k8s_cluster` receiver, exporting OTLP to Parqtel's
`:4317`. The `service-red` and `parqtel-self` packs need no collector —
span metrics are derived inside Parqtel, and self-telemetry is exported by
Parqtel itself (point `telemetry.otlp_endpoint` at a collector or back at
the instance's own `:4317`).

If a metric is absent, its rules simply do not evaluate — no false
positives, but no coverage either. Verify each pack's metrics are arriving
before relying on it:

```bash
# Does CoreDNS data reach Parqtel?
curl -s 'http://localhost:9090/api/v1/query?query=coredns_dns_requests_total' | jq '.data.result | length'
```

## How evaluation works (and why the queries look like this)

Every 15s the evaluation loop parses each enabled rule's `query`, executes
it over a trailing 5-minute window, and thresholds the **last sample of
every result series** — one alert instance per series (fingerprinted by
the rule id + the series' labels). A condition that stays true for
`for_duration_secs` transitions Pending → Firing and emits a notification
event; the first cycle below the threshold transitions it to Resolved.

Two consequences shape every rule here:

1. **No cross-metric arithmetic.** A rule query is a single selector with
   optional aggregation, so ratios like `errors / requests` are not
   expressible. Error rules threshold absolute rates (`rate(...) > N/s`)
   or window counts (`increase(...[5m]) > N`) instead — tune the numbers
   to your traffic.
2. **`histogram_quantile` is unavailable in alert rules** (the alert loop
   uses the plan path, not the AST engine). Latency-style rules therefore
   use `_sum` rate proxies (see `parqtel-flush-oversubscribed`) rather
   than p95/p99.

Each rule carries a `summary`, a `description` with tuning guidance and
the metric-name fallbacks, and a `runbook` link.

## Validating

```bash
# Static: every preset parses, matches the AlertRule schema, and its query
# is executable by the alert loop (runs in CI via `make test`).
cargo test -p parqtel-alert --test preset_rules

# End-to-end: boots Parqtel, loads the presets, proves rules fire on
# threshold crossings and recover when they clear.
scripts/checks/test_alert_presets.sh
```

The end-to-end script exercises one rule per distinct query shape — plain
gauge threshold, matcher-restricted gauge, `increase()` over a counter, and
the `<` operator — plus the Pending → Firing → Resolved state transitions.
It needs `curl`, `jq`, and `python3`.

## Tuning checklist

- **Severity** is `warning` (investigate soon) or `critical` (page now).
- **for_duration_secs** controls flap resistance: short for symptoms that
  self-heal, longer for noisy signals.
- **Thresholds** are conservative defaults, not universal truths. The
  CPU/memory utilization rules assume 0–1 ratios from the OTel
  `k8sclusterreceiver`; if you collect byte gauges instead, swap the query
  to the byte metric and set the value to the matching fraction of capacity.
- **noise_suppression_threshold** is honoured. A rule that has fired at least
  three times is suppressed when its noise score is at or above the threshold
  (rule value, else `alerts.noise_suppression_threshold`, default `0.7`). A
  value of `1.0` disables suppression for the rule.
