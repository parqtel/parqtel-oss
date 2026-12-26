#!/usr/bin/env python3
"""Scale-out, scale-in and writer-crash check for a sharded topology on one host.

Runs writers, a compactor and stateless readers as local processes over one
bucket, and compares the log records each reader returns with the ids the
writers acknowledged:

1. two writers ingest; 1 then 3 readers must each return exactly those ids
2. one writer is stopped (scale in); its data must stay readable
3. the other is killed -9 while ingesting and restarted; nothing acknowledged
   may be missing and nothing may appear twice
4. back to one new reader with an empty cache

The bucket must exist. Start a local MinIO first, then:

    PARQTEL__OBJECT_STORE__ENDPOINT=http://127.0.0.1:9000 \\
    PARQTEL__OBJECT_STORE__BUCKET=parqtel AWS_ACCESS_KEY_ID=minioadmin \\
    AWS_SECRET_ACCESS_KEY=minioadmin \\
        scripts/checks/scale_cycle.py --bin target/release/parqtel
"""
import argparse
import json
import os
import pathlib
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "bench"))
from harness import BATCH, NS, Client, free_port, log_payload, log_record  # noqa: E402

SEED = 7
BATCHES = 40


class Node:
    def __init__(self, binary, root, name, env):
        self.binary, self.name = binary, name
        self.dir = os.path.join(root, name)
        os.makedirs(self.dir, exist_ok=True)
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.env = env
        self.process = None

    def start(self):
        env = {
            **os.environ,
            **self.env,
            "PARQTEL_BIND": f"127.0.0.1:{self.port}",
            "PARQTEL_DATA_DIR": self.dir,
            "PARQTEL__SERVER__NODE_ID": self.name,
            "PARQTEL__SERVER__GRPC_BIND_ADDRESS": "",
            "RUST_LOG": os.environ.get("RUST_LOG", "warn"),
        }
        log = open(os.path.join(self.dir, "server.log"), "ab")
        self.process = subprocess.Popen(
            [self.binary, "serve"], env=env, stdout=log, stderr=log
        )
        deadline = time.time() + 60
        while time.time() < deadline and self.process.poll() is None:
            try:
                urllib.request.urlopen(f"{self.url}/health", timeout=1).close()
                return self
            except (urllib.error.URLError, ConnectionError, TimeoutError):
                time.sleep(0.2)
        raise SystemExit(f"{self.name} did not start; see {self.dir}/server.log")

    def stop(self, kill=False):
        if self.process and self.process.poll() is None:
            self.process.kill() if kill else self.process.terminate()
            self.process.wait(timeout=60)


def send(client, base_ns, batch):
    """Sends one batch; returns its span ids, or None if not acknowledged."""
    records = [log_record(SEED, batch * BATCH + i, base_ns) for i in range(BATCH)]
    try:
        client.post("/v1/logs", log_payload(records))
    except (urllib.error.URLError, ConnectionError, TimeoutError, ValueError):
        return None
    return {r["span_id"] for r in records}


def visible(url, base_ns):
    """Every log span id a node returns, with the number of rows returned."""
    client, ids, rows = Client(url, None), set(), 0
    # Late records sit a minute before the rest; 500 ms windows stay under the
    # 10 000 row cap.
    start = base_ns / NS - 70
    end = base_ns / NS + BATCHES * BATCH / 10_000 + 5
    edge = start
    while edge < end:
        upper = edge + 0.5
        body, _, _ = client.get(
            "/api/v1/logs",
            {"query": "{}", "start": f"{edge:.6f}", "end": f"{upper - 1e-6:.6f}", "limit": 10000},
        )
        data = body["data"]
        assert data["total_matched"] <= 10000, "window too wide to list"
        rows += len(data["logs"])
        ids.update(bytes(r["span_id"]).hex() for r in data["logs"])
        edge = upper
    return ids, rows


def settle(node, base_ns, acked, what, extra_ok=frozenset(), timeout=90):
    """Waits until `node` returns every acked id once and nothing unexpected."""
    deadline = time.time() + timeout
    while True:
        ids, rows = visible(node.url, base_ns)
        missing, unexpected = acked - ids, ids - acked - extra_ok
        if not missing and not unexpected and rows == len(ids):
            print(f"  ok  {what}: {node.name} returns {len(acked)} acknowledged ids")
            return
        if time.time() > deadline:
            raise SystemExit(
                f"FAIL {what} on {node.name}: missing={len(missing)} "
                f"unexpected={len(unexpected)} duplicate_rows={rows - len(ids)}"
            )
        time.sleep(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    args = parser.parse_args()
    for name in ("PARQTEL__OBJECT_STORE__ENDPOINT", "PARQTEL__OBJECT_STORE__BUCKET"):
        if not os.environ.get(name):
            parser.error(f"{name} is required")

    root = tempfile.mkdtemp(prefix="parqtel-scale-")
    shared = {
        "PARQTEL__OBJECT_STORE__ENABLED": "true",
        "PARQTEL__OBJECT_STORE__PREFIX": f"scale-{secrets.token_hex(4)}",
        "PARQTEL__OBJECT_STORE__CATALOG_INTERVAL_SECS": "1",
        "PARQTEL__QUERY__INTERNAL_AUTH_TOKEN": secrets.token_hex(16),
        # Small blocks, so flushes happen while batches are still arriving.
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": "6000",
        "PARQTEL__LOGS__ROW_GROUP_SIZE": "2000",
    }
    writers = [
        Node(args.bin, root, f"writer-{i}", {**shared, "PARQTEL__SERVER__ROLE": "writer"})
        for i in range(2)
    ]
    reader_env = {
        **shared,
        "PARQTEL__SERVER__ROLE": "reader",
        "PARQTEL__QUERY__WRITER_ENDPOINTS": json.dumps([w.url for w in writers]),
    }
    nodes = list(writers)
    ok = False
    try:
        for writer in writers:
            writer.start()
        compactor = Node(args.bin, root, "compactor", {**shared, "PARQTEL__SERVER__ROLE": "compactor"})
        nodes.append(compactor.start())
        base_ns = (int(time.time()) - 120) * NS
        acked = set()

        for batch in range(BATCHES // 2):
            ids = send(Client(writers[batch % 2].url, None), base_ns, batch)
            assert ids, "a healthy writer refused a batch"
            acked |= ids
        readers = [Node(args.bin, root, "reader-0", reader_env).start()]
        nodes.append(readers[0])
        settle(readers[0], base_ns, acked, "1 reader")
        for i in (1, 2):
            readers.append(Node(args.bin, root, f"reader-{i}", reader_env).start())
            nodes.append(readers[i])
        for reader in readers:
            settle(reader, base_ns, acked, "3 readers")

        writers[0].stop()
        for reader in readers:
            settle(reader, base_ns, acked, "writer-0 removed")

        # Kill the remaining writer while it is taking and flushing batches.
        attempted, lock = set(), threading.Lock()

        def load():
            client = Client(writers[1].url, None)
            for batch in range(BATCHES // 2, BATCHES):
                records = {f"{batch * BATCH + i + 1:016x}" for i in range(BATCH)}
                with lock:
                    attempted.update(records)
                ids = send(client, base_ns, batch)
                if ids is None:
                    return
                with lock:
                    acked.update(ids)

        before = len(acked)
        thread = threading.Thread(target=load)
        thread.start()
        while thread.is_alive() and len(acked) < before + 7 * BATCH:
            time.sleep(0.001)
        writers[1].stop(kill=True)
        thread.join()
        print(f"  ..  killed writer-1 with {len(acked) - before} rows acknowledged since restart")
        writers[1].start()
        # A batch cut off by the kill may or may not be stored.
        for reader in readers:
            settle(reader, base_ns, set(acked), "after kill -9 and restart", attempted)

        for reader in readers:
            reader.stop()
        fresh = Node(args.bin, root, "reader-new", reader_env).start()
        nodes.append(fresh)
        settle(fresh, base_ns, set(acked), "back to 1 cold reader", attempted)
        ok = True
    finally:
        for node in nodes:
            node.stop(kill=not ok)
        if ok:
            shutil.rmtree(root)
        else:
            print(f"logs kept in {root}")
    print("scale cycle passed")


if __name__ == "__main__":
    main()
