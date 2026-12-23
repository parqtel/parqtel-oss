# ADR 0001: Object storage uses a block-store seam, not `StorageEngine`

Status: accepted and implemented. Later revisions allow several writers per prefix (see
[object-storage.md](../operations/object-storage.md)); the missing writer fencing noted below still applies.

## Context

The server's live read/write path is `IngestionService`/`LogIngestionService` →
`BlockWriter`/`SerialRotator` → `BlockIndex` + `Scanner`. `parqtel-core` also
contains a `StorageEngine` trait with a `ParquetStorageEngine` implementation,
but the server does not use it: that engine keeps a private in-memory index and
bypasses the WAL, memory buffer, shared index, compaction and retention.

Adding S3/GCS/Azure behind `StorageEngine` would therefore change an unused
code path. It would not make a server query read from a bucket.

## Decision

Introduce a `BlockStore` seam used by the code that actually owns blocks:

```rust
pub trait BlockStore: Send + Sync {
    fn open(&self, key: &Path) -> Result<File>;
    fn delete(&self, key: &Path) -> Result<bool>;
    fn head(&self, key: &Path) -> Result<Option<BlockObject>>;
    fn list(&self, prefix: &Path) -> Result<Vec<BlockObject>>;
    fn publish(&self, key: &Path) -> Result<()>;
}
```

* The WAL and staging remain local. Blocks are uploaded after the local file is
  durable; the local copy is a read cache, not the source of truth.
* `BlockIndex` remains the query-facing catalog in local mode. In shared mode a
  versioned manifest is authoritative.
* Scans, compaction and retention call `BlockStore`, never a bucket SDK
  directly.
* `ParquetStorageEngine` stays as the embedder/test backend and is not extended.

## Implementation status

P2-02 is implemented: `storage::block_store` defines the trait,
`LocalBlockStore` implements it, the server installs one at startup, and the
scanner and retention paths read/delete through it.

P2-03 is implemented: `ObjectBlockStore` uploads on close and serves reads
from a bounded cache. P2-04 is implemented: `ObjectCatalog` keeps a generation
and CAS version for the catalog manifest; writers merge by block key, and
the server's catalog task publishes local blocks and adopts remote ones.
P2-05 is implemented: compaction and retention read/delete through
`BlockStore`, and catalog blocks carry a writer field so retirement is scoped
to the node that owns them. The 2026-11 object-storage QA found and fixed
temporary-name uploads, local staging resurrection, an encoded catalog key,
trace-block reconciliation and active-cache eviction; those fixes are part of
the current implementation.

## Upload and overwrite

A block under 64 MiB uploads in one `PutMode::Create` PUT, which the store
refuses if the key exists. A block of 64 MiB or more uploads in 8 MiB parts, two
in flight, so publish memory is bounded by the part size and a block can exceed
the 5 GB single-PUT limit.

`object_store` 0.14 has no create-only mode for completing a multipart upload:
`PutMultipartOptions` carries no `mode`. No-overwrite on that path therefore
rests on the key. A block key embeds a ULID, so an object already at a key is
the same block uploaded by an earlier attempt. The multipart path runs a `HEAD`
first and adopts an existing object of the same length; a different length is an
error and the stored bytes are kept. A multipart upload that never completes
leaves no object, so a crash mid-upload is retried from the start. The window
between the `HEAD` and the completion is closed by the same property: two
uploads of one key write identical bytes.

## Shared catalog

`index.json` relies on atomic rename, which an object store does not provide.
Phase 2 therefore adds a per-signal manifest:

```json
{
  "generation": 42,
  "writer_lease": "node-a",
  "blocks": [{"key": "...", "start_timestamp_ns": 0, "end_timestamp_ns": 0,
              "row_count": 0, "size_bytes": 0, "writer": "node-a"}]
}
```

Writers do not rewrite that manifest. Each change is one immutable delta object
under `_catalog/deltas/`, created with a conditional create; a fold applies the
listed deltas to the manifest with one conditional PUT on `generation` and then
deletes them. The `writer_lease` shown above existed only in the first design and
is gone: a block is owned by its `writer` field. Readers list deltas, then read
the manifest, and keep the last good view. Compaction publishes a new
generation that removes sources and adds the merged block; readers must finish
in-flight scans against the old generation (grace period), then the sources are
deleted.

## Failure modes to cover in P2-02…P2-05

- Torn upload: uploaded object is invisible until the manifest references it.
- Duplicate flush after crash: local WAL replay may produce the same block key;
  the manifest treats the key as idempotent and keeps one entry.
- Compaction race: two writers compact the same sources; the CAS loser retries
  from the new manifest.
- Query during delete: a reader pins the old manifest generation; deletion waits
  for the pin/grace period.
- Cache pressure: query pins prevent eviction of blocks being scanned; cache
  bytes are bounded and reported.

## Consequences

- P2-02 is a refactor with parity tests in local mode; no behavior change.
- P2-03 added S3 and a local read cache; uploads happen after the final rename.
- P2-04 added the shared catalog; readers can adopt blocks, but it is not a
  writer lease.
- P2-05 ported compaction/retention and is where most object-store edge cases
  live.
- The Helm single-writer guard remains because there is **no writer fencing**.
  At the time of this decision, one writer per prefix was the supported topology. The
  sharded roles later added several writers, each with a unique `node_id`, and one compactor.
- GCS and Azure Blob are still out of scope; the seam is generic, but only S3 is
  wired.
