#!/usr/bin/env python3
"""Checks what a reader returns while writers are flushing to object storage.

Two writers, a compactor and one reader run as local processes over one bucket.
While the writers ingest, the reader is queried continuously: every batch
acknowledged before a query started must be returned exactly once.

Spans are checked for missing ids only, because trace search removes duplicates.

Needs the same environment as scale_cycle.py:

    PARQTEL__OBJECT_STORE__ENDPOINT=http://127.0.0.1:9000 \\
    PARQTEL__OBJECT_STORE__BUCKET=parqtel AWS_ACCESS_KEY_ID=minioadmin \\
    AWS_SECRET_ACCESS_KEY=minioadmin \\
        scripts/checks/live_reader.py --bin target/release/parqtel
"""
import argparse
import collections
import json
import os
import secrets
import shutil
import tempfile
import threading
import time

from scale_cycle import SEED, Node  # also puts scripts/bench on the path
from harness import BATCH, NS, Client, log_payload, log_record, span_payload  # noqa: E402

# Each batch owns its own slice of data time, so one query returns one batch.
SLICE_NS = NS // 10


def records(batch, base_ns):
    out = [log_record(SEED, batch * BATCH + i, base_ns) for i in range(BATCH)]
    for i, record in enumerate(out):
        record["ts"] = base_ns + batch * SLICE_NS + i * (SLICE_NS // BATCH)
    return out


def check(client, base_ns, batch):
    """Returns (missing logs, repeated log rows, missing spans) for one batch."""
    wanted = {f"{batch * BATCH + i + 1:016x}" for i in range(BATCH)}
    # Half a record of slack on each side absorbs float rounding of the bounds.
    start = base_ns + batch * SLICE_NS - SLICE_NS // BATCH // 2
    window = {"start": f"{start / NS:.6f}", "end": f"{(start + SLICE_NS - 1_000) / NS:.6f}"}
    body, _, _ = client.get("/api/v1/logs", {"query": "{}", "limit": 10000, **window})
    ids = collections.Counter(bytes(r["span_id"]).hex() for r in body["data"]["logs"])
    body, _, _ = client.get("/v1/traces/search", {"limit": 10000, **window})
    spans = {s["span_id"] for s in body["data"]["spans"]}
    return len(wanted - ids.keys()), sum(ids.values()) - len(ids), len(wanted - spans)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--batches", type=int, default=200)
    parser.add_argument("--pause", type=float, default=0.3, help="seconds between batches")
    parser.add_argument("--catalog-interval", type=int, default=5)
    parser.add_argument("--compaction-interval", type=int, help="default: the server's")
    args = parser.parse_args()
    for name in ("PARQTEL__OBJECT_STORE__ENDPOINT", "PARQTEL__OBJECT_STORE__BUCKET"):
        if not os.environ.get(name):
            parser.error(f"{name} is required")

    root = tempfile.mkdtemp(prefix="parqtel-live-")
    shared = {
        "PARQTEL__OBJECT_STORE__ENABLED": "true",
        "PARQTEL__OBJECT_STORE__PREFIX": f"live-{secrets.token_hex(4)}",
        "PARQTEL__OBJECT_STORE__CATALOG_INTERVAL_SECS": str(args.catalog_interval),
        "PARQTEL__QUERY__INTERNAL_AUTH_TOKEN": secrets.token_hex(16),
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": "6000",
        "PARQTEL__LOGS__ROW_GROUP_SIZE": "2000",
        "PARQTEL__STORAGE__TRACES__MAX_ROWS_PER_BLOCK": "6000",
        "PARQTEL__STORAGE__TRACES__ROW_GROUP_SIZE": "2000",
    }
    if args.compaction_interval:
        for signal in ("STORAGE", "LOGS"):
            shared[f"PARQTEL__{signal}__COMPACTION_INTERVAL_SECS"] = str(args.compaction_interval)
    writers = [
        Node(args.bin, root, f"writer-{i}", {**shared, "PARQTEL__SERVER__ROLE": "writer"})
        for i in range(2)
    ]
    nodes = list(writers)
    ok = False
    try:
        for writer in writers:
            writer.start()
        nodes.append(
            Node(args.bin, root, "compactor", {**shared, "PARQTEL__SERVER__ROLE": "compactor"}).start()
        )
        reader = Node(
            args.bin,
            root,
            "reader",
            {
                **shared,
                "PARQTEL__SERVER__ROLE": "reader",
                "PARQTEL__QUERY__WRITER_ENDPOINTS": json.dumps([w.url for w in writers]),
            },
        ).start()
        nodes.append(reader)

        # Old enough that the compaction windows are complete, so blocks can
        # be merged while the writers are still ingesting.
        base_ns = (int(time.time()) - 3 * 3600) * NS
        acked, failed = [], []

        def load():
            try:
                for batch in range(args.batches):
                    client = Client(writers[batch % 2].url, None)
                    rows = records(batch, base_ns)
                    client.post("/v1/logs", log_payload(rows))
                    client.post("/v1/traces", span_payload(rows))
                    acked.append(batch)
                    time.sleep(args.pause)
            except Exception as error:  # reported by the main thread
                failed.append(error)

        thread = threading.Thread(target=load, daemon=True)
        thread.start()
        client = Client(reader.url, None)
        queries, bad = 0, []
        step = 0
        while True:
            done = not thread.is_alive()
            seen = list(acked)
            if seen:
                # The newest batches cross the flush boundary; one older batch a
                # round covers blocks that have since been merged.
                step += 1
                for batch in {*seen[-25:], seen[step % len(seen)]} if not done else set(seen):
                    missing, repeated, missing_spans = check(client, base_ns, batch)
                    queries += 2
                    if missing or repeated or missing_spans:
                        bad.append((batch, len(seen), missing, repeated, missing_spans))
            if done:
                break
        if failed:
            raise SystemExit(f"FAIL ingest: {failed[0]}")
        print(f"  ..  {len(acked)} batches, {queries} reader queries, {len(bad)} wrong answers")
        for batch, total, missing, repeated, missing_spans in bad[:10]:
            print(
                f"  FAIL batch {batch} with {total} acked: missing={missing} "
                f"repeated={repeated} missing_spans={missing_spans}"
            )
        if bad:
            totals = [sum(b[i] for b in bad) for i in (2, 3, 4)]
            raise SystemExit(
                "FAIL totals: missing={} repeated={} missing_spans={}".format(*totals)
            )
        ok = True
    finally:
        for node in nodes:
            node.stop(kill=not ok)
        if ok:
            shutil.rmtree(root)
        else:
            print(f"logs kept in {root}")
    print("live reader check passed")


if __name__ == "__main__":
    main()
