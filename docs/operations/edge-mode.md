# Edge / single-node mode

Parqtel's default shape is a single small process with a local data directory.
That is a product, not a limitation to apologise for: one binary, one disk, no
external services, useful on a laptop, a single VM, or a sidecar host.

## Topology

![Edge topology: OTLP producers and Grafana or MCP clients connect to one Parqtel process that owns a local Parquet data directory and an optional S3 upload](../assets/diagrams/edge-topology.svg)

Recommended settings for an edge host:

```toml
[storage]
block_duration_secs = 300          # shorter pre-flush window, lower RAM
retention_days = 3

[ingest]
buffer_max_points = 1000000
buffer_max_bytes = 536870912       # 512 MiB estimate
series_limit_per_metric = 100000

[auth]
enabled = false                    # only on a trusted host/network
```

Put the listener behind the host firewall or a local reverse proxy when the
network is not trusted. TLS and scoped bearer tokens are available if needed.

## Deliberate non-goals

- No replication or sharding in edge mode itself. Those exist as separate
  Helm topologies (see below). There is no writer fencing on a shared bucket;
  give every writer a unique `server.node_id`.
- No per-tenant isolation. Use one instance per team/dataset if that matters.
- No DataFusion/SQL surface. PromQL, ParqtelQL, and the API are the contract.
- The console is a query/alert surface, not a full dashboard builder. Use
  Grafana for durable production dashboards.
- No GCS/Azure object storage. S3-compatible endpoints only.

## When to leave edge mode

Two multi-node shapes are implemented in the Helm chart:

- [Independent replica pair](high-availability.md) (`ha.enabled`): two
  separate PVC-backed pods, each ingesting everything. Costs double, no
  shared state.
- [Sharded writers and readers](deployment.md#sharded-writers-and-stateless-readers)
  (`mode: sharded`): `server.role` splits writer, reader and compactor over
  one S3 bucket. Use it when ingest outgrows one disk or reads outgrow one pod.

Outside Kubernetes, the same roles can be run by hand with `--role`, an
object store, and `query.writer_endpoints` on the readers.

## Operating checks

```bash
curl -s localhost:8080/health
curl -s localhost:8080/ready
curl -s localhost:8080/metrics | grep -E 'parqtel_(buffer|scan|ingest_rejected_total|series_rejected_total)'
```

Watch buffer drops, series rejections, scan admission skips, and RSS. A flat
RSS with a rising drop counter means the ingest rate exceeds the configured
budget; raise it or shorten the block duration.
