# R4 handoff — CloseWhale

Status: complete. Wrote endpoint-by-endpoint Prometheus v3.16.0 comparison, route shape collisions and ADR-5 alternatives, rule-file loader comparison, and Grafana Prometheus datasource traffic analysis.

Files touched: `compat/research/api-compat.md`, `compat/research/grafana-traffic.md`, `compat/handoffs/CloseWhale.md`.

Commands run: targeted `cat`, `sed`, `grep`, `ls`, `curl` + `jq` reads of Parqtel source, `/tmp/prom` API source/docs, and Grafana Prometheus datasource at pinned commit `eb7c6046`; `mkdir -p compat/handoffs`. No tests, builds, lint, or live HTTP/browser traffic.

Open items: Grafana enclosing UI event timing and real Parqtel `1+1` health-query behavior are explicitly marked `[INFERENCE]`; ADR-5 needs a decision on route migration versus separate compatibility surface. No source code changed.
