#!/usr/bin/env python3
"""Acknowledged data must survive kill -9 and clean restarts, exactly once.

Runs one node with its default relative data directory and small blocks, sends
logs, spans and metric points while killing it, and after every restart checks
for each signal: every acknowledged id is returned, nothing is returned that was
never sent, and nothing is returned twice.

    scripts/checks/crash_recovery.py --bin target/release/parqtel
"""
import argparse
import os
import pathlib
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "bench"))
import harness as h  # noqa: E402

BATCH = 100
SERIES = 10
# A query returns at most 10,000 rows, so a run sends fewer than that.
BATCHES_PER_CYCLE = 15


def start(binary, work):
    port = h.free_port()
    env = {
        **os.environ,
        "PARQTEL_BIND": f"127.0.0.1:{port}",
        "PARQTEL__SERVER__GRPC_BIND_ADDRESS": "",
        "PARQTEL__STORAGE__MAX_ROWS_PER_BLOCK": "400",
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": "400",
        "PARQTEL__STORAGE__ROW_GROUP_SIZE": "200",
        "PARQTEL__LOGS__ROW_GROUP_SIZE": "200",
        "RUST_LOG": "warn",
    }
    env.pop("PARQTEL_DATA_DIR", None)
    log = open(work / "server.log", "ab")
    process = subprocess.Popen([binary, "serve"], cwd=work, env=env, stdout=log, stderr=log)
    client = h.Client(f"http://127.0.0.1:{port}", None)
    deadline = time.time() + 60
    while time.time() < deadline and process.poll() is None:
        try:
            urllib.request.urlopen(f"{client.url}/health", timeout=1).close()
            return process, client
        except OSError:
            time.sleep(0.05)
    sys.exit(f"server did not start; see {work}/server.log")


def batch(number, base_ns):
    """The requests of one batch, one per signal, with ids from its number."""
    records = [
        {**h.log_record(1, i, base_ns), "body": f"crash-{i:06d}", "span_id": f"{i + 1:016x}"}
        for i in range(number * BATCH, (number + 1) * BATCH)
    ]
    points = [
        {
            "timeUnixNano": str(base_ns + (number * BATCH + i) * 1_000_000),
            "asDouble": 1.0,
            "attributes": [h.attr("series", str(i % SERIES))],
        }
        for i in range(BATCH)
    ]
    metric = {"name": "crash_value", "gauge": {"dataPoints": points}}
    metrics = {
        "resourceMetrics": [
            {"resource": h.resource("crash"), "scopeMetrics": [{"metrics": [metric]}]}
        ]
    }
    ids = range(number * BATCH, (number + 1) * BATCH)
    return [
        ("logs", "/v1/logs", h.log_payload(records), {f"crash-{i:06d}" for i in ids}),
        ("spans", "/v1/traces", h.span_payload(records), {f"{i + 1:016x}" for i in ids}),
        ("points", "/v1/metrics", metrics, {f"point-{i}" for i in ids}),
    ]


def send(client, numbers, base_ns, acked, attempted, progress):
    for number in numbers:
        for signal_name, path, payload, ids in batch(number, base_ns):
            attempted[signal_name] |= ids
            progress.release()
            try:
                client.post(path, payload)
            except OSError:
                return
            acked[signal_name] |= ids


def stored(client, base_ns):
    """What each signal returns: ids for logs and spans, a count for points."""
    start_s, end_s = base_ns // h.NS - 60, base_ns // h.NS + 3600
    window = {"start": start_s, "end": end_s, "limit": 10_000}
    logs, _, _ = client.get("/api/v1/logs", {"query": "crash", **window})
    spans, _, _ = client.get("/v1/traces/search", window)
    points, _, _ = client.get(
        "/api/v1/query", {"query": "count_over_time(crash_value[1h])", "time": base_ns // h.NS + 600}
    )
    for name, body in (("logs", logs), ("spans", spans)):
        if body.get("warnings"):
            sys.exit(f"{name}: partial result {body['warnings']}")
    return (
        [r["body"] for r in logs["data"]["logs"]],
        [s["span_id"] for s in spans["data"]["spans"]],
        sum(int(float(s["value"][1])) for s in points["data"]["result"]),
    )


def check(label, client, base_ns, acked, attempted):
    logs, spans, points = stored(client, base_ns)
    failures = []
    for name, got in (("logs", logs), ("spans", spans)):
        unique = set(got)
        if len(unique) != len(got):
            failures.append(f"{name}: {len(got) - len(unique)} duplicates")
        if missing := acked[name] - unique:
            failures.append(f"{name}: {len(missing)} acknowledged missing, e.g. {min(missing)}")
        if unknown := unique - attempted[name]:
            failures.append(f"{name}: {len(unknown)} never sent, e.g. {min(unknown)}")
    if not len(acked["points"]) <= points <= len(attempted["points"]):
        failures.append(
            f"points: {points}, acknowledged {len(acked['points'])}, sent {len(attempted['points'])}"
        )
    counts = f"logs {len(logs)}/{len(acked['logs'])} spans {len(spans)}/{len(acked['spans'])} " \
        f"points {points}/{len(acked['points'])}"
    print(f"  {'FAIL' if failures else 'ok':<5}{label}: {counts} returned/acknowledged")
    for failure in failures:
        print(f"       {failure}")
    return not failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    parser.add_argument("--cycles", type=int, default=6)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()
    binary = os.path.abspath(args.bin)
    rng = random.Random(args.seed)
    work = pathlib.Path(tempfile.mkdtemp(prefix="parqtel-crash-"))
    base_ns = (int(time.time()) - 300) * h.NS
    keys = ("logs", "spans", "points")
    acked, attempted = ({k: set() for k in keys} for _ in range(2))
    ok = True
    process, client = start(binary, work)
    try:
        for cycle in range(args.cycles):
            clean = cycle % 3 == 2
            numbers = range(cycle * BATCHES_PER_CYCLE, (cycle + 1) * BATCHES_PER_CYCLE)
            progress = threading.Semaphore(0)
            sender = threading.Thread(
                target=send, args=(client, numbers, base_ns, acked, attempted, progress)
            )
            sender.start()
            if clean:
                sender.join()
            else:
                # Kill while a randomly chosen request is in flight.
                for _ in range(rng.randrange(3, 3 * BATCHES_PER_CYCLE)):
                    progress.acquire()
                time.sleep(rng.uniform(0, 0.003))
            process.send_signal(signal.SIGTERM if clean else signal.SIGKILL)
            process.wait(60)
            sender.join()
            process, client = start(binary, work)
            label = f"cycle {cycle + 1} after {'clean stop' if clean else 'kill -9'}"
            ok = check(label, client, base_ns, acked, attempted) and ok
    finally:
        process.kill()
        process.wait()
    if not ok:
        print(f"data kept in {work}")
        return 1
    shutil.rmtree(work)
    print("crash recovery passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
