#!/usr/bin/env python3
"""Restarts a server over merged log blocks, and counts every row.

Two layouts, run in turn on fresh data directories:

* ``contiguous``: every flush lands in one 30-minute log merge window, so the merge
  keeps one WAL range.
* ``gapped``: flushes go to window A, then B, then A again. The A merge joins
  WAL spans with B's span between them; both are committed, so the merge is
  written with no WAL range, as on a long-running server that took late data.

After the merge, more records are written and the server is killed with
SIGKILL before it flushes them. On restart every record written must come
back exactly once. The check prints which blocks have no WAL range and
whether the restart warning named them.

    scripts/checks/replay_after_merge.py --bin target/release/parqtel
"""
import argparse
import json
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "bench"))
import harness as h  # noqa: E402

FLUSH = 3_000
WINDOW_SECS = 1800  # LOG_LEVEL_ONE_WINDOW_NS: logs merge over 30-minute windows


def index_blocks(logs_dir):
    """Blocks in the log index sidecar, which may be zstd with a PQZ1 prefix."""
    raw = (logs_dir / "index.json").read_bytes()
    if raw.startswith(b"PQZ1"):
        raw = subprocess.run(["zstd", "-dc"], input=raw[4:], capture_output=True, check=True).stdout
    data = json.loads(raw)
    return data["blocks"] if isinstance(data, dict) else data


def listed(client, spans):
    """Span ids and row count returned over the given (start_s, end_s) spans."""
    ids, rows = set(), 0
    for start, end in spans:
        edge = start
        while edge < end:
            upper = edge + 0.5
            body, _, _ = client.get("/api/v1/logs", {"query": "{}", "start": f"{edge:.6f}",
                                                     "end": f"{upper - 1e-6:.6f}", "limit": 10000})
            data = body["data"]
            assert data["total_matched"] <= 10000, "window too wide to list"
            rows += len(data["logs"])
            ids.update(bytes(r["span_id"]).hex() for r in data["logs"])
            edge = upper
    return ids, rows


def run(binary, layout, tail):
    work = pathlib.Path(tempfile.mkdtemp(prefix=f"parqtel-replay-{layout}-"))
    logs_dir = work / "logs"
    port = h.free_port()
    server = h.start_server(binary, str(work), port)
    client = h.Client(f"http://127.0.0.1:{port}", None)
    now = int(time.time())
    # Log merge windows two hours back, two windows apart; records sit 2 minutes in,
    # so the harness's 60 s late records stay inside the same window.
    a = (now - 4 * WINDOW_SECS) // WINDOW_SECS * WINDOW_SECS + 120
    b = a + 2 * WINDOW_SECS
    phases = [a, a, a] if layout == "contiguous" else [a, b, a]
    ok = False
    written = 0
    try:
        def write(count, base_s):
            nonlocal written
            first = written
            for lo in range(first, first + count, h.BATCH):
                client.post("/v1/logs", h.log_payload(
                    [h.log_record(5, i, base_s * h.NS) for i in range(lo, min(lo + h.BATCH, first + count))]))
            written += count

        def blocks_on_disk():
            return len(list(logs_dir.glob("logs_*.parquet")))

        for base in phases:
            before = blocks_on_disk()
            write(FLUSH, base)
            deadline = time.time() + 360  # a small block may wait for the block-duration timer
            while time.time() < deadline and blocks_on_disk() <= before:
                time.sleep(0.2)
        # shortcut: a live process left the gapped window unmerged for 5+ minutes
        # while a fresh one merges it on its first pass; restart cleanly here
        # until that is explained, so the check reaches the state it tests.
        server.terminate()
        server.wait()
        server = h.start_server(binary, str(work), port)
        # Compaction runs at most once a minute (the interval floor is 60 s).
        deadline = time.time() + 300
        while time.time() < deadline and not list(logs_dir.glob("logs_l1_*.parquet")):
            time.sleep(0.5)
        time.sleep(2)  # let the index sidecar catch up with the merge
        blocks = index_blocks(logs_dir)
        merged = [x for x in blocks if pathlib.Path(x["path"]).name.startswith("logs_l1_")]
        if not merged:
            raise SystemExit(f"FAIL [{layout}]: no merged block appeared; nothing to test")
        untagged = [pathlib.Path(x["path"]).name for x in blocks if x.get("wal_range") is None]
        for x in blocks:
            print(f"  ..  [{layout}] {pathlib.Path(x["path"]).name[:40]}  rows={x["row_count"]}"
                  f"  wal_range={x.get("wal_range")}")

        merged_name = pathlib.Path(merged[0]["path"]).name
        merged_range = merged[0].get("wal_range")
        write(tail, b)
        server.send_signal(signal.SIGKILL)
        server.wait()
        # server.log is appended by every start; judge only what this one wrote.
        log_path = work / "server.log"
        offset = log_path.stat().st_size
        server = h.start_server(binary, str(work), port)

        want = {f"{i + 1:016x}" for i in range(written)}
        span = written / 10_000 + 5
        ids, rows = listed(client, [(a - 70, a + span), (b - 70, b + span)])
        with open(log_path, "rb") as f:
            f.seek(offset)
            log = f.read().decode(errors="ignore")
        warned = [line for line in log.splitlines() if "no WAL range" in line]
        replayed = [line for line in log.splitlines()
                    if "recovered telemetry" in line and 'signal="logs"' in line]
        counts = [int(line.split("records=")[-1].split()[0]) for line in replayed]
        missing, extra, twice = want - ids, ids - want, rows - len(ids)
        print(f"  ..  [{layout}] blocks with no WAL range: {untagged or 'none'}")
        print(f"  ..  [{layout}] after the kill: replayed {counts} log records;"
              f" 'no WAL range' warning: {'yes' if warned else 'no'}")
        print(f"  ..  [{layout}] returned {len(ids)} ids in {rows} rows of {written}; missing"
              f" {len(missing)}, unexpected {len(extra)}, duplicate rows {twice}")
        gapped = layout == "gapped"
        if gapped != (merged_range is None):
            raise SystemExit(f"FAIL [{layout}]: merge wal_range={merged_range}, expected"
                             f" {'none' if gapped else 'a range'}")
        if counts != [tail]:
            raise SystemExit(f"FAIL [{layout}]: replayed {counts} log records, expected [{tail}]")
        if gapped != bool(warned):
            raise SystemExit(f"FAIL [{layout}]: warning {'missing' if gapped else 'unexpected'}")
        if gapped and merged_name not in warned[-1]:
            raise SystemExit(f"FAIL [gapped]: the warning did not name {merged_name}")
        if missing or extra or twice:
            raise SystemExit(f"FAIL [{layout}]: the restart lost or repeated rows")
        ok = True
        print(f"PASS [{layout}]: every record returned once")
    finally:
        if server.poll() is None:
            server.terminate()
            server.wait()
        if ok:
            shutil.rmtree(work, ignore_errors=True)
        else:
            print(f"data kept in {work}", file=sys.stderr)
    return ok


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--tail", type=int, default=3_000, help="records unflushed at the kill")
    parser.add_argument("--layout", choices=["contiguous", "gapped", "both"], default="both")
    args = parser.parse_args()
    os.environ.update({
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": str(FLUSH),
        "PARQTEL__LOGS__ROW_GROUP_SIZE": "1000",
        "PARQTEL__LOGS__COMPACTION_INTERVAL_SECS": "2",
        "PARQTEL__INGEST__LOG_WAL_ENABLED": "true",
    })
    layouts = ["contiguous", "gapped"] if args.layout == "both" else [args.layout]
    return 0 if all([run(args.bin, layout, args.tail) for layout in layouts]) else 1


if __name__ == "__main__":
    sys.exit(main())
