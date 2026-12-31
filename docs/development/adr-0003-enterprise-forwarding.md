# ADR 0003: Forward telemetry to Parqtel Enterprise by block reference

Status: proposed, for review. Nothing here is implemented. This record decides the transport,
the durability contract and the API shape, and lays out the build order. Code follows in a
separate change after review.

## Context

A Parqtel OSS node should forward everything it ingests to a Parqtel Enterprise tenant: metrics
first, then logs and traces. Forwarding runs continuously, a shipment follows every block flush,
and a restart at any point must lose nothing and ingest nothing twice.

What already exists on each side decides most of the design.

**OSS write path.** Rows are appended to the WAL and acknowledged, a flush snapshots the WAL
position, the Parquet block is written and renamed, the commit file advances, and covered segments
are deleted (`crates/parqtel-core/src/wal.rs`, module docs). `WalWriter::commit` calls
`remove_covered_segments` straight after the local block commits. **Once a block is on disk its WAL
rows are gone**, so the WAL cannot be the replay source for a remote acknowledgement that arrives
later. The committed Parquet block is the only durable copy of those rows.

**OSS deletes blocks in three places.** Retention unlinks expired blocks
(`crates/parqtel-core/src/storage/retention.rs`, line 181). The compactor deletes the sources of a merge
after publishing the merged block (`crates/parqtel-core/src/storage/compactor.rs`, lines 271 and 408). The
stream compactor deletes superseded sources after a five-minute grace
(`crates/parqtel-core/src/storage/stream_compactor.rs`, line 1659). Any forwarding design has to stop all three from
removing a block that enterprise has not yet ingested.

**OSS already uploads blocks.** ADR 0001 introduced the `BlockStore` seam
(`crates/parqtel-core/src/storage/block_store.rs`). `ObjectBlockStore::publish` uploads a finished block with
`PutMode::Create` and treats `AlreadyExists` as success once `head` confirms the object, so a
re-upload after a crash is a no-op, not a second copy. Block filenames carry a random UUIDv4
(`crates/parqtel-ingest/src/writer.rs`, `m_l0_{start}_{end}_{uuid}.parquet`), which makes every block key unique
and immutable. (The comment at `crates/parqtel-core/src/storage/block_store.rs`, line 564, calls this a ULID; it is a
UUIDv4. Both are unique, which is what matters here.)

**Enterprise ingests over HTTP, with tenancy.** Paths marked "enterprise:" are in the
parqtel-enterprise repository, not this one. The enterprise server serves OTLP `POST /v1/metrics`,
`/v1/logs`, `/v1/traces` and their `/json` variants (enterprise: parqtel-server/src/router.rs,
lines 124–130). Each route requires the `DataIngest` permission (enterprise:
parqtel-server/src/authz.rs, line 94), resolves the tenant only from the authenticated
`AuthContext.org_id`, never from a header (enterprise: parqtel-server/src/handlers/ingest.rs,
line 20), and is metered by a per-tenant daily quota (enterprise:
parqtel-server/src/middleware/quota.rs). Ingest API keys use the `pqt_ing_` prefix (enterprise:
parqtel-auth/src/apikey.rs). The handlers write through `StorageBackend::write_*_batch`, which is
backed by Aether, ClickHouse, SereneDB or Parquet (enterprise: parqtel-core/src/engine/). Enterprise serves **no gRPC**: `aether.proto`'s
`IngestService` exists there only as a generated client for the external Aether engine. Enterprise
already depends on `object_store` with AWS, GCP and Azure features.

**No dedup exists on either side.** Neither the OTLP handlers nor `aether.proto` carry a source
id, batch sequence or idempotency key. A batch resent after a crash would be written twice.

## Requirements

1. **Signals.** Metrics, logs and traces, in that delivery order. Metrics ship first; logs and
   traces follow the same mechanism with no new transport.
2. **Ship on every flush.** A block becomes eligible to forward as soon as its local commit lands.
   No time-window batching on top of the flush.
3. **No loss across restarts.** A crash of the OSS node, the enterprise server, or the link between
   them, at any point, must not drop a committed row.
4. **No duplicates across restarts.** A block delivered twice, for any reason, must be ingested
   once.
5. **Tenant safety.** Forwarded data lands only in the tenant the ingest key belongs to, under that
   tenant's quota.
6. **Bounded local cost.** Forwarding must not hold blocks forever when enterprise is down: the
   hold is bounded by size and age, with an explicit, observable outcome when the bound is hit.

## Options considered

**Baseline: HTTP OTLP to the existing `/v1/*` routes.** Re-encode each flushed block back into
OTLP protobuf and POST it. This needs no enterprise change, but it pays the Parquet-to-OTLP
re-encode on every flush. It also expands the data on the wire, because OTLP repeats attribute
keys and labels per point that Parquet's dictionary and zstd encoding store once. And it has no
dedup: a retried POST is ingested twice. It is the reference point, not a candidate.

**Option A: gRPC streaming with zstd.** Add a gRPC service to enterprise and stream batches from
the flush path, with tonic's zstd compression. A stream amortises connection setup and gives
the lowest latency per batch. It needs three new pieces:
- an enterprise gRPC listener and a TLS and auth path parallel to the HTTP one;
- zstd in both tonic builds (OSS has only `gzip` enabled, and enterprise's tonic 0.11 has neither);
- a replay source. The WAL is deleted on local commit, so A must re-read rows from the committed
  Parquet block on restart and re-encode them into the stream message. That means A carries the
  same block-retention hold as option B, plus a decode and re-encode step that B avoids.

**Option B: block references through `parqtel-server` (recommended).** Upload each committed
block, unchanged, to object storage with the existing `ObjectBlockStore::publish`. Then call one
new authenticated `parqtel-server` endpoint with the block's key, checksum and sequence number.
Enterprise fetches the object, decodes its rows and writes them through its own
`StorageBackend` into the caller's tenant. It does **not** adopt the file as one of its blocks:
adoption would work only on the Parquet backend, needs the OSS and enterprise block schemas to
match, and would skip the tenant enforcement the write path applies. The block bytes cross
the network once, already compressed by Parquet's per-column zstd. The control call carries a few
hundred bytes. `PutMode::Create` on a unique key stops a second upload only. It does nothing about a block
being ingested twice. That is the job of enterprise's dedup on `(org_id, source_id, block_key)`,
described under Durability.

## Comparison table

Sizes and costs are per flushed block. "Measured" cites a repo source. "Estimate" marks an
engineering estimate that the implementation must measure before this ADR is accepted.

| Dimension | Baseline: HTTP OTLP | A: gRPC + zstd | B: block reference |
|---|---|---|---|
| Latency, flush to enterprise ack | one POST round trip, plus re-encode. Estimate: tens of ms | one stream message, no new connection. Estimate: lowest, single-digit ms on a warm stream | object upload, then one control call. Estimate: 50–300 ms, set by the object PUT (estimate) |
| OSS CPU | decode Parquet, encode OTLP, then gzip | decode Parquet, encode proto, then zstd | none beyond the upload; the block bytes are sent unchanged |
| Enterprise CPU | decode OTLP, write rows | decompress, decode proto, write rows | fetch the object, then decode the whole Parquet block (decompress and decode every column) and write rows. Memory holds one decoded block, bounded by the OSS block size. Estimate: comparable to decoding OTLP, since columnar decode is cheaper per row than protobuf (estimate) |
| OSS memory | one OTLP batch in memory | one stream message, plus the decoded rows | streams the file from disk; no decode |
| Egress bytes from OSS | OTLP is larger than Parquet per row, because attribute keys and labels repeat per point. Estimate: several times the Parquet size | zstd over proto narrows the gap but does not reach columnar encoding. Estimate: larger than Parquet | the Parquet block size (`BlockMetadata.size_bytes`, measured at flush), plus a few hundred bytes of control |
| Ingress bytes at enterprise | as egress | as egress | control call only to `parqtel-server`. The block is read from object storage, often in-region and free of internet egress (estimate) |
| Durability on restart | none: no replay source, no dedup | needs a block hold plus re-encode, then dedup on sequence | block hold, idempotent upload, then dedup on `(source_id, block_key)` |
| Duplicate ingestion | yes, on any retry | no, with the new sequence fields | no |
| Operational complexity | lowest: no enterprise change | highest: a new gRPC listener, a second TLS and auth path, zstd in both tonic builds | moderate: a bucket and a credential policy, plus one new HTTP route that reuses existing authz and quota |
| Fits enterprise today | yes | no gRPC server exists | yes: `object_store` is already a dependency, and the route sits beside `/v1/*` |

## Decision

**Adopt option B**: forward by block reference through `parqtel-server`.

It is the only option that adds no re-encode, sends the smallest wire payload, and reuses the
existing durability pieces on both sides: the idempotent `ObjectBlockStore::publish`, and
enterprise's tenant authz and quota. A's latency advantage is real but small next to a flush
interval. And A still needs the same block hold, because the WAL cannot replay after a local
commit, so its durability work is a superset of B's.

Keep the baseline as a fallback for nodes that cannot reach a bucket, documented as
at-least-once.

## Durability and exactly-once design

The unit of delivery is one committed Parquet block. Each block moves through three states,
recorded durably on the OSS node in a forward ledger, one per signal, beside the WAL
(`data_dir/forward/<signal>/ledger`):

1. **pending:** committed locally, not yet uploaded. Assigned the next `batch_seq` for this
   `(source_id, signal)` at the moment the local WAL commit lands.
2. **uploaded:** `ObjectBlockStore::publish` returned `Ok`. The object exists under its unique key.
3. **acked:** enterprise returned `ForwardBlockResponse` with this `batch_seq` at or below
   `acked_seq`. The block may now be released to retention and compaction.

Rules that make this exactly-once:

- **The hold.** Retention (`crates/parqtel-core/src/storage/retention.rs`), the compactor (`crates/parqtel-core/src/storage/compactor.rs`)
  and the stream compactor (`crates/parqtel-core/src/storage/stream_compactor.rs`) skip any block whose ledger state
  is not `acked`. **Only flush blocks are forwarded**: the ledger is written only from the rotator's
  flush path, so compaction outputs (`m_l1_`, `m_l2_`) and rollups (`m_n_`) never enter it.
  Forwarding them would re-ship rows their L0 sources already sent. Their rows reach enterprise
  through the L0 sources, and enterprise runs its own compaction and rollups. The compactor also
  must not *merge* a block that is not acked: merging would
  produce a new key that enterprise has never seen, and orphan the reference that is in flight.
- **Sequence assignment is durable before upload.** `batch_seq` is written to the ledger together
  with the block key before the upload starts, so a restart re-sends the same `(key, seq)` pair,
  never a new one.
- **Upload is idempotent.** `publish` uses `PutMode::Create`. A re-upload of the same key after a
  crash returns `AlreadyExists`, and `head` confirms it. This path already exists and is tested
  (`publish_retry_after_a_crash_adopts_the_uploaded_block` and
  `publish_never_overwrites_an_existing_block` in `crates/parqtel-core/src/storage/block_store.rs`).
- **Ingest is idempotent.** No enterprise backend has a transaction that spans a dedup record and
  the row write, so atomicity has to come from the write itself, keyed by `block_key`:
  - **Parquet backend:** enterprise writes the ingested rows as one block whose filename is derived
    from `(org_id, source_id, block_key)`, where `block_key` is the UUID in the OSS L0
    filename (not a ULID, whatever the old comment in `crates/parqtel-core/src/storage/block_store.rs` says), using the existing write-then-rename. Forwarded
    blocks bypass the shared rotator, which mixes rows from many requests into one block and so
    cannot give a per-block commit. The rename is the
    commit, and an existing file with that name is the dedup record. A crash before the rename
    leaves nothing; a crash after it is seen as a duplicate on retry.
  - **ClickHouse backend:** proposed change: the insert sets `insert_deduplication_token =
    block_key`, which makes ClickHouse drop a repeated insert of the same block. Enterprise does not
    set this token today.
  - **SereneDB and Aether backends:** neither has an idempotency key. Enterprise writes a dedup
    *intent* row `(org_id, source_id, block_key, state = writing)` before the backend write, and
    marks it `done` after. A retry that finds `done` acks without writing. A retry that finds
    `writing` means a crash mid-write, and the rows may be partly present. On SereneDB, which is
    SQL, enterprise deletes rows tagged with that `block_key` and rewrites them; this needs a
    `block_key` column (a schema change). Aether has no delete-by-tag, so it is **at-least-once**
    until Aether's `IngestService` gains an idempotency key.

  After the write commits, enterprise records `(org_id, source_id, signal, batch_seq, block_key,
  block_sha256)` in a dedup table, which `acked_seq` and the fast duplicate check read. Losing that
  record in a crash is safe, because the retry reaches the idempotent write above and the record is
  rebuilt. A repeat call with a known key returns the stored ack without ingesting again. A known key
  arriving with a different checksum is rejected: the key is supposed to be immutable, so a
  mismatch means corruption or a bug.
- **In-order acks.** Each block is acked by key, and enterprise also returns `acked_seq`: the
  contiguous low-water mark, meaning the highest `batch_seq` for which every lower sequence is
  either ingested or skipped. An out-of-order block is still deduped by key. Release happens only
  up to the contiguous prefix.
- **Skipped sequences.** A block dropped by a hold bound never reaches enterprise. Without a
  signal, its sequence stays a gap, `acked_seq` stops there, and every later block stays held
  until it is dropped too. So the sender reports each dropped sequence to enterprise. It sends
  the sequences in `skipped_seqs` on its next `ForwardBlockRequest` and on `ForwardStatus`, and
  enterprise counts them as received for the low-water mark. The sender keeps sending a skipped
  sequence until enterprise confirms it in `acked_seq`. Enterprise records skipped sequences
  durably and idempotently, the same way it records ingested blocks, so a repeat is harmless.
- **Resume.** On start, the sender reads the ledger and re-drives every `pending` and `uploaded`
  block in `batch_seq` order. It then calls `ForwardStatus` once to learn enterprise's `acked_seq`,
  and marks every block at or below it as acked without re-sending.

Crash table, same shape as the WAL's:

| Crash after | Result |
|---|---|
| local commit, before `batch_seq` written | block is not in the ledger. On start, the sender lists the committed flush blocks in the local index that are absent from the ledger (a set difference on block key; UUIDv4 keys have no order), sorts them by `(start_ns, key)`, and assigns them sequences. Nothing lost |
| `batch_seq` written, before upload | re-uploaded with the same key and sequence |
| upload, before ingest call | `publish` returns `AlreadyExists`, then the ingest call is made. One object |
| ingest committed, before the ack is received | re-sent call hits the dedup table, which returns the stored ack. One copy |
| ack received, before ledger update | `ForwardStatus` on start returns `acked_seq`, so the block is marked acked without re-sending |

## Proto changes

Enterprise serves HTTP, not gRPC, so the new contract is a protobuf message posted to a new
`parqtel-server` route, `POST /v1/forward/blocks`, with `Content-Type: application/x-protobuf`.
This matches how `/v1/metrics` takes OTLP protobuf over HTTP today. It is a new file,
enterprise: parqtel-server/proto/forward/v1/forward.proto, so it collides with no existing field numbers.
`aether.proto` is not changed.

```proto
syntax = "proto3";

package parqtel.forward.v1;

enum Signal {
  SIGNAL_UNSPECIFIED = 0;
  SIGNAL_METRICS = 1;
  SIGNAL_LOGS = 2;
  SIGNAL_TRACES = 3;
}

// One committed Parquet block, already uploaded to the tenant's bucket.
message ForwardBlockRequest {
  // Stable identity of the OSS node; survives restarts (persisted in the forward ledger).
  string source_id = 1;
  Signal signal = 2;
  // Monotonic per (source_id, signal), assigned when the block committed locally.
  uint64 batch_seq = 3;
  // Object key under the tenant prefix; immutable once written.
  string block_key = 4;
  // SHA-256 of the object bytes; a known key with a different hash is rejected.
  bytes block_sha256 = 5;
  uint64 size_bytes = 6;
  uint64 row_count = 7;
  int64 start_ns = 8;
  int64 end_ns = 9;
  // Sequences the sender dropped before upload (hold bound). Enterprise treats them as received
  // for the low-water mark, so one drop does not stall every later block. Repeated until
  // acked_seq passes them.
  repeated uint64 skipped_seqs = 10;
}

message ForwardBlockResponse {
  // Highest sequence for which every lower sequence has been ingested.
  uint64 acked_seq = 1;
  // True when this block_key was already ingested; no rows were written again.
  bool duplicate = 2;
  uint64 rows_ingested = 3;
}

// Restart handshake: where to resume.
message ForwardStatusRequest {
  string source_id = 1;
  Signal signal = 2;
  // Dropped sequences not yet confirmed by acked_seq (same meaning as in ForwardBlockRequest).
  repeated uint64 skipped_seqs = 3;
}

message ForwardStatusResponse {
  uint64 acked_seq = 1;
}
```

`ForwardStatus` is `POST /v1/forward/status` with the same encoding. Both routes take the tenant
from `AuthContext.org_id`, exactly like `/v1/metrics`. The request carries no tenant field, so a
caller cannot name another tenant.

## Security

- **Transport.** Both calls go over HTTPS to `parqtel-server` (TLS 1.2 or later), the same listener
  as `/v1/*`. The upload uses the object store's HTTPS endpoint, with TLS enforced by
  `object_store`.
- **Ingest authentication.** A `pqt_ing_` key, with the `DataIngest` permission, which is already
  enforced per route in enterprise's parqtel-server/src/authz.rs. The tenant comes from the key, never from the request body.
- **Storage authentication.** The OSS node uploads with credentials scoped to its tenant's
  prefix only, write-once (`PutObject`, no `DeleteObject`, no list outside the prefix).
  Enterprise reads with its own read credential. Preferred: enterprise mints short-lived,
  prefix-scoped upload credentials per source, so no long-lived bucket key sits on the OSS node.
  The minting endpoint is an open question.
- **Integrity.** `block_sha256` is checked by enterprise after reading the object and before
  ingesting it, so a corrupted or swapped object is rejected rather than ingested.
- **Quota.** `/v1/forward/blocks` is metered by enterprise's parqtel-server/src/middleware/quota.rs on `row_count` and
  `size_bytes`, the same daily quota as OTLP ingest. A rejection is surfaced to the sender as a
  retryable error that keeps the block held.

## Failure modes

| Failure | Behaviour |
|---|---|
| Enterprise unreachable | blocks stay `pending` or `uploaded` and held. The sender retries with exponential backoff and jitter. Local ingest is unaffected |
| Hold bound reached (size or age) | the oldest held blocks are marked `dropped` in the ledger, released to retention, and their sequences are sent in `skipped_seqs` so the low-water mark can pass them. This is the only loss path. It is explicit, observable and configurable |
| Bucket unreachable | upload fails and the block stays `pending`, retried like the above |
| Quota exceeded | enterprise returns 429. The block stays held and is retried after the quota window |
| Checksum mismatch | enterprise rejects with 409. The sender re-uploads under a new key and logs an error, since this indicates corruption |
| Compaction wants to merge a held block | compaction skips it until it is acked. Merging an acked block is safe, because enterprise holds its rows and the merged block is not re-forwarded |
| Clock skew | sequences, not timestamps, order delivery, so skew does not affect dedup or resume |
| Two OSS nodes with the same `source_id` | rejected at registration. `source_id` is generated once and persisted in the ledger. A collision is a config error and is surfaced |
| WAL replay after a crash | the replay re-creates blocks with **new** keys for rows the WAL still held. This is safe: those rows were never committed, so they were never forwarded |

## Implementation plan

Each step lists the crates and files it touches and the test that proves it. Metrics ship first;
logs and traces follow in steps 7 and 8.

1. **Forward ledger (OSS).** A durable per-signal ledger with records of `(batch_seq, block_key,
   state)` and an fsync'd append. Touches a new `parqtel-core` storage module, `forward_ledger`,
   and registers it in `crates/parqtel-core/src/storage/mod.rs`. *Test:* unit tests for append,
   reopen and state transitions, and a torn-tail recovery test in the style of the WAL tests.
2. **Sequence on commit (OSS, metrics).** After `WalWriter::commit`, record the committed block in
   the ledger as `pending`. Touches `crates/parqtel-ingest/src/service/rotator.rs` (`flush_locked`, `publish`).
   *Test:* every committed metrics block gets exactly one ledger entry with a contiguous sequence.
3. **Block hold (OSS).** Retention, the compactor and the stream compactor skip un-acked blocks.
   Touches `crates/parqtel-core/src/storage/retention.rs`, `crates/parqtel-core/src/storage/compactor.rs` and `crates/parqtel-core/src/storage/stream_compactor.rs`.
   *Test:* with forwarding enabled and enterprise down, retention and compaction leave every
   un-acked block on disk. Once acked, both proceed.
4. **Forward route (enterprise).** `POST /v1/forward/blocks` and `/v1/forward/status`, with the new
   `forward.proto`, authz `DataIngest`, quota metering, a read from object storage, a checksum check
   and a dedup table, all in one transaction with the row publish. Touches
   these enterprise files under parqtel-server/: src/router.rs, src/authz.rs,
   src/middleware/quota.rs, a new src/handlers/forward.rs, the new proto/forward/v1/forward.proto
   and its build script. *Test:*
   the same request twice returns `duplicate = true` on the second call and ingests rows once. A
   known key with a different hash returns 409. A key from another tenant's prefix is rejected.
5. **Sender (OSS, metrics).** A background task that drives `pending` to `uploaded` to `acked`:
   upload through `ObjectBlockStore::publish`, call `/v1/forward/blocks`, apply `acked_seq`, and run
   `ForwardStatus` on start. Touches a new `parqtel-server` module, `forward.rs`, plus
   `crates/parqtel-server/src/server.rs` (task start) and `crates/parqtel-core/src/config/server.rs` (endpoint, key,
   bucket, hold bounds). *Test:* end-to-end, against an in-memory `object_store` and a stub
   enterprise route.
6. **Kill-and-restart test (both).** Ingest a fixed set of metrics rows, then `kill -9` the OSS node
   at each crash point in the durability crash table, using a fault-injection hook at each step.
   Restart and let the sender drain. Also restart enterprise between ingest and ack. *Test asserts:*
   the enterprise row count equals the rows ingested, **zero lost**, and every `(series, timestamp)`
   appears exactly once, **zero duplicated**. Lives in `tests/` as a new
   `forward_crash_recovery` integration test. This is the acceptance gate for the feature.
7. **Logs.** Extend steps 2, 3 and 5 to the logs rotator and writer. *Test:* the kill-and-restart
   test parameterised on `Signal::Logs`.
8. **Traces.** The same for traces. *Test:* the kill-and-restart test on `Signal::Traces`.
9. **Docs and metrics.** Operations doc for the new config, and the
   `forward_pending_blocks`, `forward_acked_seq` and `forward_dropped_blocks_total` metrics.
   *Test:* `make docs-check`, plus a metrics-endpoint test asserting the three series exist.

## Decisions

- **Upload credentials:** enterprise mints short-lived, prefix-scoped upload credentials per
  source. The OSS node holds no long-lived bucket key.
- **Hold bounds:** when a size or age bound is reached, the oldest held blocks are dropped. Each
  drop is logged and counted in `forward_dropped_blocks_total`. Local ingest is never throttled.

## Open questions

- **Upload credentials.** Should enterprise mint short-lived, prefix-scoped upload credentials per
  source, through a new endpoint, or does the OSS node hold a static bucket credential? Minting is
  safer, but adds one more call and its own failure mode.
- **Hold bounds.** What default size and age bound for held blocks, and is drop-oldest acceptable
  when the bound is reached, or should local ingest apply backpressure instead?
- **Bucket ownership.** Is the bucket enterprise-owned, with a per-tenant prefix, or customer-owned,
  with enterprise granted read? The answer changes the credential model and who pays for storage
  and transfer.
- **Telling logs and traces flush blocks apart.** Metrics flush blocks carry the `m_l0_` prefix.
  Logs and traces keep the `logs_` and `traces_` prefixes after compaction, so the restart scan
  cannot tell a flush block from a compacted one by name alone. Options are a new `_l0_` prefix,
  or reading the compacted-sources footer that the stream compactor already writes. Decide before
  step 7.
- **Aether exactly-once.** The Aether backend has no idempotency key. Either Aether's
  `IngestService` gains one, or forwarding to an Aether-backed tenant is documented as
  at-least-once.
- **Blocks after ingest.** Should enterprise delete the uploaded object once it has ingested the
  rows, or keep it as its own block, avoiding a re-encode if enterprise's storage is also Parquet?
- **Latency target.** Is a flush-plus-upload latency of a few hundred ms acceptable, or does some
  tenant need sub-second, which would favour option A?
- **Measurements.** Every value marked as an estimate in the comparison table must be measured
  (block size against the equivalent OTLP payload, and upload latency per cloud) before this ADR
  moves to accepted.
