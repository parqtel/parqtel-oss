#!/usr/bin/env python3
"""Rolls a sharded deployment on one bucket back to an older binary.

Two writers, a compactor and a reader run the new binary (--bin) and take log
records, including blocks that a compactor merges. Every new node is stopped
and the same nodes start on the old binary (--old-bin), as the upgrade guide
says. The old reader must return every acknowledged record exactly once; then
old writers take more records and the old reader must return those too.

0.6.3 readers are known to miss unflushed rows from writers, so the old
writers are stopped cleanly, which publishes their rows, before the last read.

    scripts/checks/sharded_rollback.py --bin target/release/parqtel \\
        --old-bin parqtel-0.6.3 --minio-data $D
"""
import argparse
import json
import os
import pathlib
import secrets
import shutil
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "bench"))
from harness import NS, Client  # noqa: E402
from paused_compactor import catalog, log_keys, merged, wait_for  # noqa: E402
from scale_cycle import Node, send, settle  # noqa: E402

AGO_SECS = 3600


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True, help="the new binary")
    parser.add_argument("--old-bin", required=True, help="the binary to roll back to")
    parser.add_argument("--minio-data", required=True)
    parser.add_argument("--batches", type=int, default=16)
    args = parser.parse_args()
    for name in ("PARQTEL__OBJECT_STORE__ENDPOINT", "PARQTEL__OBJECT_STORE__BUCKET"):
        if not os.environ.get(name):
            parser.error(f"{name} is required")
    bucket = os.environ["PARQTEL__OBJECT_STORE__BUCKET"]
    prefix = f"rollback-{secrets.token_hex(4)}"
    root = tempfile.mkdtemp(prefix="parqtel-rollback-")
    shared = {
        "PARQTEL__OBJECT_STORE__ENABLED": "true",
        "PARQTEL__OBJECT_STORE__PREFIX": prefix,
        "PARQTEL__OBJECT_STORE__CATALOG_INTERVAL_SECS": "2",
        "PARQTEL__QUERY__INTERNAL_AUTH_TOKEN": secrets.token_hex(16),
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": "3000",
        "PARQTEL__LOGS__ROW_GROUP_SIZE": "1000",
        "PARQTEL__LOGS__COMPACTION_INTERVAL_SECS": "2",
        "PARQTEL__STORAGE__COMPACTION_INTERVAL_SECS": "2",
    }

    def nodes_for(binary):
        writers = [Node(binary, root, f"writer-{i}", {**shared, "PARQTEL__SERVER__ROLE": "writer"})
                   for i in range(2)]
        compactor = Node(binary, root, "compactor", {**shared, "PARQTEL__SERVER__ROLE": "compactor"})
        reader = Node(binary, root, "reader", {
            **shared, "PARQTEL__SERVER__ROLE": "reader",
            "PARQTEL__QUERY__WRITER_ENDPOINTS": json.dumps([w.url for w in writers])})
        return writers, compactor, reader

    running = []
    ok = False
    state = lambda: catalog(args.minio_data, bucket, prefix)
    try:
        writers, compactor, reader = nodes_for(args.bin)
        for node in (*writers, compactor, reader):
            running.append(node.start())
        base_ns = (int(time.time()) - AGO_SECS) * NS
        acked = set()
        for batch in range(args.batches):
            ids = send(Client(writers[batch % 2].url, None), base_ns, batch)
            assert ids, "a new writer refused a batch"
            acked |= ids
        settle(reader, base_ns, acked, "new version")
        wait_for("the compactor to merge", lambda: merged(log_keys(state())), 120)
        print(f"  ..  new version: {len(log_keys(state()))} log blocks listed, "
              f"{len(merged(log_keys(state())))} merged")

        # Stop every new node; clean stops flush what the writers buffered.
        for node in running:
            node.stop()
        running.clear()
        print("  ..  every new node stopped")

        writers, compactor, reader = nodes_for(args.old_bin)
        for node in (*writers, compactor, reader):
            running.append(node.start())
        settle(reader, base_ns, acked, "rolled back", timeout=120)

        for batch in range(args.batches, args.batches + 6):
            ids = send(Client(writers[batch % 2].url, None), base_ns, batch)
            assert ids, "an old writer refused a batch"
            acked |= ids
        # Old readers may miss rows still buffered on writers: stop the writers
        # cleanly so their rows are published, then read.
        for writer in writers:
            writer.stop()
        settle(reader, base_ns, acked, "rolled back, after new writes", timeout=120)
        ok = True
        print("sharded rollback check passed")
    finally:
        for node in running:
            node.stop(kill=not ok)
        if ok:
            shutil.rmtree(root)
        else:
            print(f"logs kept in {root}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
