#!/usr/bin/env python3
"""Pauses a compactor until another takes its lease, then resumes it.

Over one bucket: a writer, compactor A and a reader. The writer publishes log
blocks whose 30-minute merge window has already closed, so a compactor merges
them. A is stopped with SIGSTOP and compactor B is started on the same prefix.
B must wait out A's lease, take it, and commit a merge. A is then resumed with
SIGCONT, and must:

- report the lease lost (`/ready` 503, `writer_lease_lost` true), and
- publish nothing: the manifest may change only through B's merges.

Throughout, the reader must return every acknowledged record exactly once.
The manifest is read from the MinIO data directory, so --minio-data is the
host directory mounted at the container's /data.

    D=$(mktemp -d); mkdir -p $D/parqtel; chmod -R 777 $D
    docker run -d --name pq-minio -p 127.0.0.1:19000:9000 \\
        -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \\
        -v $D:/data cgr.dev/chainguard/minio server /data
    PARQTEL__OBJECT_STORE__ENDPOINT=http://127.0.0.1:19000 \\
    PARQTEL__OBJECT_STORE__BUCKET=parqtel AWS_ACCESS_KEY_ID=minioadmin \\
    AWS_SECRET_ACCESS_KEY=minioadmin \\
        scripts/checks/paused_compactor.py --bin target/release/parqtel --minio-data $D
"""
import argparse
import json
import os
import pathlib
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "bench"))
from harness import BATCH, NS, Client  # noqa: E402
from scale_cycle import Node, send, settle  # noqa: E402

# Log merge windows are 30 minutes; records from an hour ago sit in a closed one.
AGO_SECS = 3600
# A lease is taken over after three missed renewals; B is paused for about two
# intervals while A runs alone, so this leaves one interval of margin.
INTERVAL = 3


def read_json(path):
    """A small object as MinIO stores it: inline in `xl.meta` in a directory named after the key."""
    meta = pathlib.Path(path) / "xl.meta"
    if not meta.is_file():
        return None
    raw = meta.read_bytes()
    start = raw.find(b'{"')
    while start != -1:
        try:
            return json.JSONDecoder().raw_decode(raw[start:].decode("utf-8", "ignore"))[0]
        except ValueError:
            start = raw.find(b'{"', start + 1)
    return None


def catalog(minio_data, bucket, prefix):
    """The blocks the catalog lists, as a reader would fold them.

    The manifest, then every delta whose publisher's lease head lists it, in
    no particular order: adds and retires are keyed, and a merge never adds a
    key it retires. Returns (log keys, committed delta names by publisher).
    """
    root = pathlib.Path(minio_data) / bucket / prefix / "_catalog"
    keys = {b["key"] for b in (read_json(root / "manifest.json") or {}).get("blocks", [])}
    committed = {}
    for lease in (root / "leases").glob("*"):
        head = read_json(lease) or {}
        committed[lease.name] = set(head.get("committed", []))
    retired = set()
    for delta_dir in (root / "deltas").glob("*.json"):
        delta = read_json(delta_dir) or {}
        publisher = delta.get("publisher")
        if publisher is not None and delta_dir.name not in committed.get(publisher, set()):
            continue
        keys |= {b["key"] for b in delta.get("add", [])}
        retired |= set(delta.get("retire", []))
    logs = {k for k in keys - retired if k.rsplit("/", 1)[-1].startswith("logs_")}
    return logs, committed


def log_keys(state):
    return state[0] if state else set()


def merged(keys):
    return {k for k in keys if k.rsplit("/", 1)[-1].startswith(("logs_l1_", "logs_l2_"))}


def ready(node):
    try:
        urllib.request.urlopen(f"{node.url}/ready", timeout=5).close()
        return True
    except urllib.error.HTTPError as error:
        return error.code != 503
    except (urllib.error.URLError, ConnectionError, TimeoutError):
        return False


def lease_lost(node):
    body = json.load(urllib.request.urlopen(f"{node.url}/api/v1/stats", timeout=5))
    found = body.get("object_store") or body.get("data", {}).get("object_store") or {}
    return found.get("writer_lease_lost")


def wait_for(what, check, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.5)
    raise SystemExit(f"FAIL: {what} within {timeout} s")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--minio-data", required=True)
    parser.add_argument("--batches", type=int, default=24)
    args = parser.parse_args()
    for name in ("PARQTEL__OBJECT_STORE__ENDPOINT", "PARQTEL__OBJECT_STORE__BUCKET"):
        if not os.environ.get(name):
            parser.error(f"{name} is required")
    bucket = os.environ["PARQTEL__OBJECT_STORE__BUCKET"]
    prefix = f"pause-{secrets.token_hex(4)}"

    root = tempfile.mkdtemp(prefix="parqtel-pause-")
    shared = {
        "PARQTEL__OBJECT_STORE__ENABLED": "true",
        "PARQTEL__OBJECT_STORE__PREFIX": prefix,
        "PARQTEL__OBJECT_STORE__CATALOG_INTERVAL_SECS": str(INTERVAL),
        "PARQTEL__QUERY__INTERNAL_AUTH_TOKEN": secrets.token_hex(16),
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": "3000",
        "PARQTEL__LOGS__ROW_GROUP_SIZE": "1000",
        # The default is 3,600 s: nothing would merge during the run.
        "PARQTEL__LOGS__COMPACTION_INTERVAL_SECS": "2",
        "PARQTEL__STORAGE__COMPACTION_INTERVAL_SECS": "2",
    }
    writer = Node(args.bin, root, "writer-0", {**shared, "PARQTEL__SERVER__ROLE": "writer"})
    reader_env = {**shared, "PARQTEL__SERVER__ROLE": "reader",
                  "PARQTEL__QUERY__WRITER_ENDPOINTS": json.dumps([writer.url])}
    # A holds the lease first; its compaction is held off until B has started.
    a = Node(args.bin, root, "compactor-a", {**shared, "PARQTEL__SERVER__ROLE": "compactor"})
    b = Node(args.bin, root, "compactor-b", {**shared, "PARQTEL__SERVER__ROLE": "compactor"})
    nodes = [writer]
    ok = False
    try:
        writer.start()
        nodes.append(a.start())
        base_ns = (int(time.time()) - AGO_SECS) * NS
        acked = set()
        half = args.batches // 2
        for batch in range(half):
            ids = send(Client(writer.url, None), base_ns, batch)
            assert ids, "the writer refused a batch"
            acked |= ids
        reader = Node(args.bin, root, "reader", reader_env).start()
        nodes.append(reader)
        settle(reader, base_ns, acked, "before the pause")

        state = lambda: catalog(args.minio_data, bucket, prefix)
        wait_for("compactor-a to merge the first half",
                 lambda: merged(log_keys(state())), 120)
        a.process.send_signal(signal.SIGSTOP)
        # New blocks in the same closed window, for the successor to merge.
        for batch in range(half, args.batches):
            ids = send(Client(writer.url, None), base_ns, batch)
            assert ids, "the writer refused a batch"
            acked |= ids
        wait_for("the second half to be published",
                 lambda: len(log_keys(state()) - merged(log_keys(state()))) >= 2, 60)
        paused = state()
        a_commits = set(paused[1].get("compactor", set()))
        print(f"  ..  paused compactor-a: {len(log_keys(paused))} log blocks listed, "
              f"{len(merged(log_keys(paused)))} merged, {len(a_commits)} compactor deltas committed")

        # B waits out three lease intervals before it may take the name.
        nodes.append(b)
        started = time.time()
        b.start()
        print(f"  ..  compactor-b took the lease after {time.time() - started:.1f} s")
        after_b = wait_for(
            "compactor-b to commit a merge",
            lambda: (lambda s: s if merged(log_keys(s)) - merged(log_keys(paused)) else None)(state()),
            180,
        )
        print(f"  ok  compactor-b committed a merge: {len(merged(log_keys(after_b)))} merged blocks listed")
        settle(reader, base_ns, acked, "after compactor-b's merge")

        # B is paused too, for less than its lease takes to expire, so nothing
        # B does can change the catalog while A runs. More blocks in the closed
        # window give a resumed A something it would merge.
        for batch in range(args.batches, args.batches + 6):
            ids = send(Client(writer.url, None), base_ns, batch)
            assert ids, "the writer refused a batch"
            acked |= ids
        wait_for("the new blocks to be published",
                 lambda: len(log_keys(state()) - merged(log_keys(state()))) >= 2, 60)
        b.process.send_signal(signal.SIGSTOP)
        before = state()
        lease = pathlib.Path(args.minio_data) / bucket / prefix / "_catalog" / "leases" / "compactor"
        head_before = read_json(lease)
        a.process.send_signal(signal.SIGCONT)
        paused_at = time.time()
        wait_for("compactor-a to report the lease lost", lambda: lease_lost(a), INTERVAL)
        if ready(a):
            raise SystemExit("FAIL: compactor-a still reports ready after losing its lease")
        # A runs alone for the rest of two intervals, still inside B's lease.
        time.sleep(max(0.0, 2 * INTERVAL - (time.time() - paused_at)))
        head_after, after = read_json(lease), state()
        b.process.send_signal(signal.SIGCONT)
        if head_after != head_before:
            raise SystemExit("FAIL: the compactor lease head changed while only compactor-a ran")
        if log_keys(after) != log_keys(before):
            raise SystemExit(f"FAIL: the catalog changed while only compactor-a ran: "
                             f"+{log_keys(after) - log_keys(before)} -{log_keys(before) - log_keys(after)}")
        print("  ok  compactor-a resumed alone: lease lost, /ready 503, "
              "lease head and listed blocks unchanged")
        settle(reader, base_ns, acked, "after compactor-a resumed alone")
        log_a = pathlib.Path(a.dir, "server.log").read_text(errors="ignore")
        if "lease taken by another process" not in log_a:
            raise SystemExit("FAIL: compactor-a never logged losing its lease")
        settle(reader, base_ns, acked, "after compactor-a resumed")

        # A third compactor while B is alive and renewing must refuse to start.
        c = Node(args.bin, root, "compactor-c", {**shared, "PARQTEL__SERVER__ROLE": "compactor"})
        env = {**os.environ, **c.env, "PARQTEL_BIND": f"127.0.0.1:{c.port}",
               "PARQTEL_DATA_DIR": c.dir, "PARQTEL__SERVER__NODE_ID": c.name,
               "PARQTEL__SERVER__GRPC_BIND_ADDRESS": "", "RUST_LOG": "warn"}
        raced = subprocess.run([args.bin, "serve"], env=env, capture_output=True, text=True,
                               timeout=60)
        if raced.returncode == 0 or "another live process" not in raced.stderr + raced.stdout:
            raise SystemExit(f"FAIL: compactor-c started beside a live compactor "
                             f"(exit {raced.returncode})")
        print(f"  ok  compactor-c refused to start beside a live compactor (exit {raced.returncode})")
        settle(reader, base_ns, acked, "after compactor-c was refused")
        ok = True
        print("paused compactor check passed")
    finally:
        for node in nodes:
            if node.process and node.process.poll() is None:
                node.process.send_signal(signal.SIGCONT)
            node.stop(kill=not ok)
        if ok:
            shutil.rmtree(root)
        else:
            print(f"logs kept in {root}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
