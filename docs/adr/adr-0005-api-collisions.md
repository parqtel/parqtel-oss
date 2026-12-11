# ADR-0005: API collisions on /api/v1/rules and /api/v1/alerts, and the Grafana prefix

Status: proposed, for G2 review.

## Context

Prometheus and Parqtel use the same GET paths for different response shapes.

- `GET /api/v1/rules` and `GET /api/v1/alerts` are mounted by Parqtel's alert-evaluator role (`crates/parqtel-server/src/router.rs:258-263`, `:304-311`). Their handlers are `list_rules` (`crates/parqtel-server/src/handlers/alerts.rs:287`) and `list_alerts` (`:35`).
- Parqtel's rules response is a flat array of its own rule records (`compat/research/api-compat.md`, row for `GET /api/v1/rules`). Prometheus returns `{"status","data":{"groups":[...]}}` (`web/api/v1/api.go:2184-2235`).
- Parqtel also owns POST, PUT and DELETE on `/api/v1/rules` and `/api/v1/rules/:id` (`router.rs:309-311`). Those verbs are not in Prometheus, so they do not collide, but they share the path prefix.
- Grafana's Prometheus datasource calls `GET /api/v1/rules` during Explore init, reads `res.data.data.groups`, and catches errors (`compat/research/grafana-traffic.md`, Explore section, `packages/grafana-prometheus/src/datasource.ts:144-203`). It also calls `GET /api/v1/status/buildinfo` on Save & test, which parqtel does not mount.

The brief (§6.2) pins language by URL prefix because Grafana's datasource does not reliably send extra request parameters. This ADR does not re-verify that claim against Grafana's source; `compat/research/grafana-traffic.md` covers the call paths only.

## Options

| Option | Effect on existing Parqtel clients | Effect on Grafana and Prometheus clients |
|---|---|---|
| A. Keep Parqtel shapes at `/api/v1/{rules,alerts}`; expose Prometheus shapes under `/prometheus/api/v1/...` and by `Accept`/header negotiation; point Grafana at the prefix (recommended) | No change | Work through the prefix without changes to Grafana's URL structure beyond the datasource base URL |
| B. Flip defaults: Prometheus shapes at `/api/v1/{rules,alerts}`, Parqtel shapes moved to `/parqtel/api/v1/...` | Breaks every existing caller of the Parqtel shapes, including the UI and MCP | Works with no URL change for Grafana |
| C. Header negotiation only (no prefix) | No change | Requires every client to send the header. Grafana does not expose custom headers per request, so this does not help Grafana |

## Decision

Option A, as the brief recommends. Specifics:

- Prometheus-shaped handlers mount under `/prometheus/api/v1/` (the prefix is a choice; the brief names `/prometheus/api/v1/...` as the example). The full Prometheus query surface uses the same prefix.
- Header negotiation is additive: `Accept: application/vnd.prometheus+json` (or a parqtel header) picks the Prometheus shape on the unprefixed path. It does not change the default. The brief's header `X-Parqtel-Query-Language` (ADR-3) is a separate concern for query language, not response shape.
- The operator sets the Grafana datasource base URL to the prefixed path. The datasource health check and Explore init (both listed above) then hit Prometheus shapes.
- The POST, PUT and DELETE rule CRUD stays under `/api/v1/rules` because Prometheus has no equivalent verbs there.

Why not B: the UI, the MCP server (`crates/parqtel-mcp-parqtel`) and existing API consumers depend on the current shapes. Moving them breaks working clients. Option A breaks none.

## Consequences

- Two response shapes exist for one GET path depending on the prefix. Docs must state which prefix is which, and `docs/api/openapi.yaml` must list both.
- The prefixed routes are mounted under the same role gate as their unprefixed counterparts (`router.rs:258-263`), so a reader-only role still will not serve rules. This is a known limitation (`api-compat.md` notes it).
- Prometheus endpoints outside the collision (`/api/v1/query`, `/api/v1/labels`, `/api/v1/series`) are served on both the prefix and the unprefixed path where the shapes already agree. Only the colliding paths need the prefix.

## Migration and risk

- Risk: a client on the Prometheus shape at the unprefixed path silently gets the Parqtel shape. Mitigation: the header negotiation test is part of W6.
- Risk: the Grafana Explore init reads `data.groups`. Against the Parqtel shape it gets an error, which Grafana catches (per the research above), so the failure is silent. The e2e test in W6 (`tests/e2e`) must check Explore against the prefix.

## Human review

- Confirm the prefix name (`/prometheus/api/v1/`). The brief gives it as an example.
- Confirm that Grafana datasource configuration is changed by the operator; parqtel cannot do it.
