# Object storage

Parqtel can keep Parquet blocks in an S3-compatible bucket, an Azure Blob
container or a Google Cloud Storage bucket and share their
catalog across nodes. Local disk remains the WAL staging area and the read
cache: Parquet reading needs `Seek`, so a remote block is materialised into the
cache before a scan opens it.

![Object storage: Node A writes final Parquet names, uploads and publishes a CAS catalog; Node B polls, adopts and reads through a bounded LRU cache; compaction and retention retire only writer-owned blocks](../assets/diagrams/object-storage.svg)

## What is supported

| Capability | Status |
|---|---|
| S3 and S3-compatible endpoints (MinIO, Ceph, R2) | Yes |
| AWS credential chain (instance role, env, profile) | Yes |
| Static access/secret keys | Yes |
| Upload on block close | Yes |
| Shared catalog: a folded snapshot plus append-only deltas | Yes |
| Multi-node block adoption | Yes |
| Several writers on one prefix (`server.role`: writer, reader, compactor) | Yes, with a unique `server.node_id` per writer and a single compactor |
| Writer leases | Yes: one live process per `server.node_id` and one compactor per prefix. A replaced process cannot publish, and objects are deleted only once unlisted |
| Azure Blob Storage (`provider = "azure"`) | Yes |
| Google Cloud Storage (`provider = "gcs"`) | Yes |
| Object Lock / immutability policy | Not enforced by Parqtel |
| SSE-KMS | Depends on bucket policy; not managed by Parqtel |

Object storage is **not** a distributed consensus system. Each publishing node
holds a lease (`_catalog/leases/`), renewed every `catalog_interval_secs`. A
second process with the same name waits three intervals to see whether the
holder is alive, then refuses to start. A lease left by a crash is taken over
after that wait, and a clean shutdown releases it. A catalog change counts only
once the publisher's lease object lists it, and a takeover rewrites that object,
so a replaced process cannot publish however long it was paused. It stops and
reports not ready. A block object is deleted only once the catalog no longer
lists it, so a replaced process cannot delete what is still in use, and only
after it has gone unlisted for five minutes, so a query on another node can
finish reading it. Pending
deletes are kept under `deferred/` in the cache directory and resume after a
restart. A node that loses that directory in the window leaves the object
behind, and a writer that returns much later could list it again, so give the
compactor a persistent volume. Supported shapes on one prefix:

- one `role = "all"` node, optionally with extra read-only nodes; or
- the sharded topology: N `writer` nodes, each with a unique `server.node_id`,
  any number of `reader` nodes, and exactly one `compactor`
  ([Deployment](deployment.md#sharded-writers-and-stateless-readers)).

Do not run two compactors, or two nodes with the same `node_id`, on one prefix.

## Minimal configuration

```toml
[object_store]
enabled = true
bucket = "parqtel-blocks"
region = "eu-north-1"
prefix = "prod"
cache_dir = "/var/lib/parqtel/cache"
cache_bytes = 4294967296
catalog_interval_secs = 5
# Deadlines on remote calls; these are the defaults.
request_timeout_secs = 30
retry_timeout_secs = 180
```

Credentials come from the standard AWS chain. To pin static credentials:

```toml
access_key = "<access key id>"
secret_key = "<secret access key>"
```

`${ENV_VAR}` is **not** expanded in `[object_store]`; the string is passed to
the S3 client as written. Use the AWS credential chain (`AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` in the environment), or set
`PARQTEL__OBJECT_STORE__ACCESS_KEY` and `PARQTEL__OBJECT_STORE__SECRET_KEY`.
Do not commit secrets to TOML.

For MinIO or another local S3 endpoint:

```toml
endpoint = "http://minio:9000"
region = "us-east-1"
```

`http://` enables plaintext for that endpoint. Use `https://` outside a trusted
network.

S3 requests are path-style (`<endpoint>/<bucket>/<key>`). For virtual-hosted
style, set `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true` and, when you set `endpoint`,
include the bucket in it (`https://<bucket>.s3.example.com`). This is read from
the environment only and has no TOML key.

Profiles in `~/.aws/config` and `~/.aws/credentials` are not read. Use keys,
web identity, or container or instance credentials.

## Azure Blob Storage and Google Cloud Storage

```toml
[object_store]
enabled = true
provider = "azure"       # or "gcs"; the default is "s3"
bucket = "parqtel-blocks" # the Azure container, or the GCS bucket
prefix = "prod"
```

Azure reads the standard `AZURE_STORAGE_*` variables and managed identity. To
pin a key, set `access_key` to the storage account name and `secret_key` to the
account key. GCS reads `GOOGLE_APPLICATION_CREDENTIALS`,
`GOOGLE_SERVICE_ACCOUNT*` and workload identity, and rejects `access_key` and
`secret_key`. `endpoint` overrides the service URL.

With Azure managed or workload identity, name the storage account in
`access_key` (or `AZURE_STORAGE_ACCOUNT_NAME`) and leave `secret_key` unset.

In the Helm chart only `mode: sharded` has `objectStore` values.
`existingSecret` must hold the variables of the chosen provider; see
`values.yaml`. For workload identity, leave it empty and set
`serviceAccount.annotations` and `podLabels` as your cloud requires.

Every provider must honour conditional writes. Startup probes this and refuses a
store that ignores them.

### Tested backends

| Backend | How | Result |
|---|---|---|
| In-memory | every `cargo test` | full contract |
| MinIO (S3 API) | local container | full contract |
| Azurite (Azure API) | local container, generated account | full contract |
| `tustvold/fake-gcs-server` (`fsouza/fake-gcs-server`, 1.56.0 included, rejects the client's uploads) | local container, `PARQTEL_CONTRACT_UNCONDITIONAL=1` | ignores create preconditions, so only reads, writes and the startup refusal are checked; conditional writes on GCS are untested |
| Ceph RGW 19.2.9 | local container, one in-memory OSD, no authentication between daemons | full contract and the scale cycle |
| AWS S3, Azure, GCS | live services | **not tested** |

The suite is `crates/parqtel-core/tests/object_store_contract.rs`; its header
shows how to point it at a service.

## Bucket policy

The identity needs, on the configured prefix:

- `s3:PutObject`
- `s3:GetObject` (also authorizes HEAD)
- `s3:DeleteObject`
- `s3:AbortMultipartUpload` (discards the parts of an upload that failed)
- `s3:ListBucket` on the bucket, restricted to the prefix

Example policy (replace account, bucket and prefix):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::parqtel-blocks",
      "Condition": {"StringLike": {"s3:prefix": ["prod/*"]}}
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::parqtel-blocks/prod/*"
    }
  ]
}
```

Parqtel writes:

```text
<prefix>/<block>.parquet
<prefix>/_catalog/manifest.json
<prefix>/_catalog/deltas/<id>.json
```

`manifest.json` is the snapshot. Each change a writer makes is one small
immutable object under `deltas/`, created with a conditional create under a
unique name, so writers never contend and a publish does not read or rewrite the
snapshot. The bucket does **not** need versioning for this to work, but
versioning makes accidental deletion recoverable.

## Write path

1. The ingest flush writes the Parquet block to a temporary path.
2. The temporary file is renamed to its final block name.
3. `BlockStore::publish` uploads the final object: one PUT below 64 MiB, 8 MiB parts at or above it. See ADR 0001 for how no-overwrite holds on the multipart path.
4. The local catalog task publishes metadata as one delta object. A reader lists the deltas, then sends the snapshot's last ETag in `If-None-Match`, so an unchanged snapshot costs a 304 with no body (`parqtel_catalog_not_modified_total`), and a delta body it already holds is not fetched again.

A multipart upload that fails is aborted. One cut off by a crash or a killed
process is not: its parts stay in the bucket, are billed, and do not appear in
an object listing. Parqtel does not sweep them. Add a lifecycle rule that does,
for example on S3:

```json
{
  "Rules": [
    {
      "ID": "abort-incomplete-uploads",
      "Status": "Enabled",
      "Filter": {"Prefix": "prod/"},
      "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}
    }
  ]
}
```

It removes only unfinished uploads, never a block. `put-bucket-lifecycle-configuration`
replaces the bucket's whole lifecycle configuration, so merge this with any
rules already there.

The upload is deliberately **after** the rename. A `.tmp_` key is never a
readable block, and compaction never sees a half-written name.

A delta lists blocks to add, keys to retire, and a writer's committed WAL
positions. Every delta is idempotent, so no ordering or cursor is needed: adds
are a set union keyed by filename, a retired key stays retired (block keys are
never reused) and beats an add, and commit positions only move forward. The
catalog also:

- records a `writer` on each block (`server.node_id`, default `HOSTNAME`);
- lets a writer retire only blocks it wrote; the compactor can also retire the
  sources it merges (`publish_with_retirements`);
- folds deltas into the snapshot with one compare-and-swap, then deletes exactly
  the deltas it applied. The compactor does this on every sync tick, and any other publisher
  does it on its sync tick once more than 64 deltas are waiting (a flush only
  appends), so a deployment with no compactor still bounds
  what a new reader lists. Retired keys stay in the snapshot as `tombstones` for
  one fold so a late add of a retired key is still ignored;
- retries a refused conditional create or a lost snapshot swap up to 16 times
  with jittered 5-200 ms backoff.

A block key is never re-added after it is retired: the retire wins for good, which is safe because block keys are unique ULIDs. A fold takes a create-only lock object (`_catalog/fold.lock`, 30 s TTL) so that publishers crossing the threshold together do not each download the snapshot; the lock saves work and the snapshot swap still decides correctness.

Readers list the deltas before they read the snapshot, and a fold deletes
deltas only after its swap lands, so a reader that holds an older snapshot never
sees a view with blocks missing.

**Upgrade every node together.** A node from before this change reads only
`manifest.json` and ignores `deltas/`, so it would not see blocks that newer
nodes published, and a rolling upgrade would hide them from old readers.

A reader polls the catalog every `catalog_interval_secs`, adopts keys it has not
seen, and marks its sidecar dirty. Local indexes remain authoritative for the
local cache; the manifest is the cross-node catalog.

## Read path and cache

`BlockStore::open` downloads the object into `cache_dir` if it is absent, then
opens that file. The cache is LRU-bounded by `cache_bytes`.

Two safety properties matter:

- **A missing object is not a query failure.** The scan treats it as not found,
  records a warning, and continues with the remaining blocks.
- **Eviction never removes the block currently being opened.** A quota smaller
  than one block still serves that query; the cache may temporarily exceed the
  quota by the size of the active block.

A corrupt Parquet object is different: the footer decode fails and the query
returns an error. Remove or replace the object, or narrow the range to exclude
it. See [Troubleshooting](troubleshooting.md).

## Compaction and retention

Compaction and retention operate through the same `BlockStore`:

- merged sources are read through the cache;
- the output is written and published like any other block;
- sources are deleted from the bucket and local cache after the five-minute
  query grace period;
- a writer retires only blocks it wrote: the scoped ownership registry limits
  both compaction and retention to locally produced keys. The `compactor` role
  is the exception: it is the single authority for the prefix and retires the
  sources it merges;
- a reader fetches the writers' unflushed rows over
  `POST /internal/v1/buffer` (`query.writer_endpoints`), so object storage alone
  does not decide query recency. A reader lists a new block only at its next
  catalog sync, so a writer with an object store and
  `query.internal_auth_token` keeps flushed rows for three
  `catalog_interval_secs` (15 s by default, at most 10 minutes) and returns them to readers that do
  not name the block. Those rows count toward the buffer limits for that time.

Retention also keeps an expired object for five minutes after the catalog drops
it. A merged source therefore stays in the bucket for at least ten minutes, and
longer while compaction passes or catalog ticks are delayed. This
is intentional: a query already running against it must still find it.

## Restart and multi-node behaviour

Startup reconciliation covers the local data directory and the local sidecar.
With object storage enabled, the catalog task then:

1. publishes local metadata for blocks present on local disk;
2. reads the manifest;
3. adopts remote keys into the local index;
4. materialises a block only when a query first opens it.

A writer that died between writing a flushed block and uploading it rebuilds
the block from its write-ahead log at startup and deletes the local file. A block
the catalog lists but the bucket no longer holds still halts startup.

A merged block whose upload never finished is uploaded at startup.

Remote blocks that this node adopted are **not** republished as local. This
prevents a reader from resurrecting a block the writer has retired.

A second node with an empty data directory can query the shared prefix after
one catalog interval. It does not need a copy of the bucket, only read access
and cache space for the blocks it touches.

## Range reads

A block of 4 MiB or more that is not already whole in the cache is read by byte range: the scan fetches 1 MiB aligned chunks holding the footer, the index region and the pages of the row groups and columns it selects, through an in-memory cache. A cold single-series query fetched about 3 MiB from a 21 MB block (14.9%) and from a 152 MB block (2.1%); the cost is nearly fixed, so the saving is large only for big blocks (see `docs/performance/scale-baseline.md`). Chunks are held in memory, a quarter of `object_store.cache_bytes` and at most 256 MiB per process, on top of the footer and index cache budgets. Smaller blocks are downloaded whole into the disk cache. Compaction still reads whole objects.

## Failure behaviour

| Failure | Behaviour |
|---|---|
| Invalid credentials | Process starts; catalog uploads/polls log repeated auth errors; local ingest continues |
| Wrong region | Process starts; catalog logs an incorrect-region/redirect warning |
| Missing bucket | Process starts; catalog logs 404s; local ingest continues |
| Temporary S3 outage | Upload/catalog calls retry on the next tick; local blocks remain authoritative |
| Missing block object | Query skips it with a warning; other blocks return normally |
| Corrupt block object | Query returns an error for that scan; remove or replace the object |
| Cache disk full | Cache materialisation fails; query fails for that remote block. Free space or raise the cache disk |
| Cache eviction race | Active block is retained; another cached block is evicted |

Readiness (`/ready`) checks the local storage path, not S3 reachability. It
returns `503` with `"writer lease lost"` once a publishing node has been fenced
off its catalog lease, so the orchestrator restarts it. `/api/v1/stats` reports
the same condition as `writer_lease_lost`. The
object-store metrics are `parqtel_object_store_*` (GET and PUT requests and
bytes) and `parqtel_catalog_*` (manifest size, reads, sync time and CAS
retries); see [troubleshooting](troubleshooting.md). Alert on the catalog and
upload warnings in the log as well.

## Docker and TLS trust

The runtime image is `scratch` based and ships `ca-certificates.crt` at the
standard path. A custom CA must be mounted **at that same path**; do not mount
a single file at `/etc/ssl/certs` and expect it to replace the bundle.

```bash
docker run \
  -v /path/to/ca-bundle.crt:/etc/ssl/certs/ca-certificates.crt:ro \
  ...
```

On Linux, `SSL_CERT_FILE=/path/to/ca.crt` also works and names the certificates
to trust **instead of** the system bundle. It has no effect on macOS, where the
system keychain decides.

## Verification checklist

```bash
# 1. Upload: final names, no .tmp_ keys
aws s3 ls --recursive s3://parqtel-blocks/prod/ | head

# 2. Catalog exists and is normal JSON (the snapshot exists once a fold has run)
aws s3 cp s3://parqtel-blocks/prod/_catalog/manifest.json - | jq '.generation, (.blocks|length)'
aws s3 ls s3://parqtel-blocks/prod/_catalog/deltas/ | wc -l   # waiting for a fold

# 3. Restart with an empty cache and query over the block range
curl -sG http://localhost:8080/api/v1/query_range \
  --data-urlencode 'query=up' --data-urlencode 'start=...' --data-urlencode 'end=...' --data-urlencode 'step=60'

# 4. Second node with a different empty data dir
PARQTEL__OBJECT_STORE__ENABLED=true \
PARQTEL__OBJECT_STORE__BUCKET=parqtel-blocks \
PARQTEL__OBJECT_STORE__PREFIX=prod \
parqtel --data-dir /var/lib/parqtel-node-b serve
```

For a full local execution runbook, including an OTLP loader, restart/cache
purge, compaction, bad credentials, missing objects and a second node, see the
QA results in the project workspace (outside this repository).

## Limits and operational rules

- Unique `node_id` per writer and one compactor per prefix, enforced at startup
  by the lease. A node whose `node_id` changes on every restart (a Deployment's
  pod name) never waits for its predecessor.
- The manifest is eventually consistent for readers; expect one
  `catalog_interval_secs` propagation delay.
- Compaction and retention run on the writer (`role = "all"`) or on the single
  `compactor`, never on readers.
- The cache is a read cache, not a second durable copy. Losing it is safe.
- Retention deletes objects; bucket lifecycle rules must not delete live
  blocks behind Parqtel's back.
- One process serves one dataset, and each dataset needs its own `prefix`.
  The first writing node records its `server.dataset` in
  `<prefix>/_catalog/dataset`, and a node with another dataset refuses to start.
  Until that object exists, a node that does not publish, such as a reader,
  sees an empty catalog.
- To rename a dataset, stop **every** reader, writer and compactor on the
  prefix, delete `<prefix>/_catalog/dataset`, then start them all with the new
  name. A running node does not check the object again, so a rolling rename
  would leave both names using the prefix. Reuse a prefix only for the same
  owner of the data: its existing blocks become the new dataset's.
- S3 request cost scales with block fan-out and cache misses. Keep the L1
  rollup healthy so queries touch fewer blocks.
