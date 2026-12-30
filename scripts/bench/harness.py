#!/usr/bin/env python3
"""Seeded OTLP correctness and latency harness for a running parqtel server.

Every record is a pure function of (seed, index), so the expected answer to each
query is computed here by brute force, independently of the server's planner.

    harness.py --bin target/release/parqtel --scale smoke --out report.json
    harness.py --url http://127.0.0.1:8080 --scale regression   # opt-in remote

With --bin it starts a server on a temporary data directory, and after the first
pass restarts it and repeats every check against recovered data. Exit status is
non-zero on any wrong answer. Stdlib only.
"""
import argparse
import concurrent.futures as futures
import hashlib
import json
import os
import platform
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

SCALES = {"smoke": 20_000, "regression": 1_000_000, "full": 10_000_000}
BATCH = 1_000
SERVICES = ["checkout", "cart", "search", "auth", "billing", "catalog", "email", "ads"]
# Zipf-like skew: the first service gets about a third of all records.
WEIGHTS = [1 / (i + 1) for i in range(len(SERVICES))]
SEVERITIES = [(9, "INFO")] * 7 + [(13, "WARN")] * 2 + [(17, "ERROR")]
RARE_EVERY = 997
LATE_EVERY = 113
SPANS_PER_TRACE = 4
SERIES = 200
NS = 1_000_000_000


def rng(seed, i):
    digest = hashlib.blake2b(f"{seed}:{i}".encode(), digest_size=8).digest()
    return random.Random(int.from_bytes(digest, "big"))


def trace_id(seed, group):
    return hashlib.blake2b(f"{seed}:t{group}".encode(), digest_size=16).hexdigest()


def log_record(seed, i, base_ns):
    r = rng(seed, i)
    service = r.choices(SERVICES, WEIGHTS)[0]
    number, text = r.choice(SEVERITIES)
    # Ten records share a timestamp, so ties cross batches and blocks.
    ts = base_ns + (i // 10) * 1_000_000
    if i % LATE_EVERY == 0:
        ts -= 60 * NS
    body = f"request {i} handled status={500 if number >= 17 else 200}"
    if i % RARE_EVERY == 0:
        body += " needle-Überlauf"
    return {
        "ts": ts,
        "service": service,
        "severity": number,
        "severity_text": text,
        "body": body,
        "trace_id": trace_id(seed, i // SPANS_PER_TRACE),
        "span_id": f"{i + 1:016x}",
    }


def attr(key, value):
    return {"key": key, "value": {"stringValue": value}}


def resource(service):
    return {"attributes": [attr("service.name", service)]}


def log_payload(records):
    by_service = {}
    for rec in records:
        by_service.setdefault(rec["service"], []).append(
            {
                "timeUnixNano": str(rec["ts"]),
                "severityNumber": rec["severity"],
                "severityText": rec["severity_text"],
                "body": {"stringValue": rec["body"]},
                "traceId": rec["trace_id"],
                "spanId": rec["span_id"],
            }
        )
    return {
        "resourceLogs": [
            {"resource": resource(s), "scopeLogs": [{"logRecords": v}]}
            for s, v in by_service.items()
        ]
    }


def span_payload(records):
    by_service = {}
    for rec in records:
        by_service.setdefault(rec["service"], []).append(
            {
                "traceId": rec["trace_id"],
                "spanId": rec["span_id"],
                "name": "op",
                "kind": 2,
                "startTimeUnixNano": str(rec["ts"]),
                "endTimeUnixNano": str(rec["ts"] + 2_000_000),
                "status": {"code": 2 if rec["severity"] >= 17 else 1},
            }
        )
    return {
        "resourceSpans": [
            {"resource": resource(s), "scopeSpans": [{"spans": v}]}
            for s, v in by_service.items()
        ]
    }


def metric_value(series, tick):
    return float(tick * 3 + series % 7)


def metric_payload(tick, ts, lo, hi):
    points = [
        {
            "timeUnixNano": str(ts),
            "asDouble": metric_value(s, tick),
            "attributes": [attr("host", f"h{s}"), attr("env", "prod" if s % 4 else "stage")],
        }
        for s in range(lo, hi)
    ]
    metric = {"name": "harness_value", "gauge": {"dataPoints": points}}
    return {
        "resourceMetrics": [
            {"resource": resource("harness"), "scopeMetrics": [{"metrics": [metric]}]}
        ]
    }


class Client:
    def __init__(self, url, token):
        self.url = url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(self, path, payload):
        request = urllib.request.Request(
            self.url + path,
            data=json.dumps(payload).encode(),
            headers={**self.headers, "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.load(response)

    def get(self, path, params):
        url = f"{self.url}{path}?{urllib.parse.urlencode(params)}"
        request = urllib.request.Request(url, headers=self.headers)
        started = time.perf_counter()
        with urllib.request.urlopen(request, timeout=60) as response:
            raw = response.read()
        return json.loads(raw), (time.perf_counter() - started) * 1000, len(raw)


class Expected:
    """Running brute-force answers for the log and span queries."""

    def __init__(self, seed, count, base_ns, limit=100):
        self.limit = limit
        self.queries = {
            "newest_errors": ("severity>=ERROR", lambda r: r["severity"] >= 17),
            "service_errors": (
                "service:checkout severity>=ERROR",
                lambda r: r["service"] == "checkout" and r["severity"] >= 17,
            ),
            "common_text": ("handled", lambda r: True),
            "rare_text": ("needle-überlauf", lambda r: "needle" in r["body"]),
            "no_match": ("zzz-not-there", lambda r: False),
        }
        needle = f"request {count // 2} handled"
        wanted_trace = trace_id(seed, count // 8)
        self.queries["one_record"] = (f'"{needle}"', lambda r: needle in r["body"])
        self.queries["trace_logs"] = (
            f"trace_id:{wanted_trace}",
            lambda r: r["trace_id"] == wanted_trace,
        )
        self.counts = dict.fromkeys(self.queries, 0)
        self.newest = {name: [] for name in self.queries}
        self.wanted_trace = wanted_trace
        self.trace_spans = set()
        self.min_ts, self.max_ts = base_ns, base_ns

    def add(self, rec):
        self.min_ts = min(self.min_ts, rec["ts"])
        self.max_ts = max(self.max_ts, rec["ts"])
        if rec["trace_id"] == self.wanted_trace:
            self.trace_spans.add(rec["span_id"])
        for name, (_, match) in self.queries.items():
            if match(rec):
                self.counts[name] += 1
                top = self.newest[name]
                top.append(rec["ts"])
                if len(top) > 4 * self.limit:
                    top.sort(reverse=True)
                    del top[self.limit :]

    def timestamps(self, name):
        return sorted(self.newest[name], reverse=True)[: self.limit]


def ingest(client, seed, count, base_ns, expected, workers, first=0, first_tick=0):
    def send(start):
        end = min(start + BATCH, first + count)
        records = [log_record(seed, i, base_ns) for i in range(start, end)]
        for path, payload in (("/v1/logs", log_payload), ("/v1/traces", span_payload)):
            client.post(path, payload(records))
        return records

    started = time.perf_counter()
    starts = range(first, first + count, BATCH)
    with futures.ThreadPoolExecutor(workers) as pool:
        # Submit a bounded window so memory does not grow with the scale.
        for window in range(0, len(starts), workers * 4):
            for records in pool.map(send, starts[window : window + workers * 4]):
                for rec in records:
                    expected.add(rec)
    seconds = time.perf_counter() - started
    ticks = max(2, count // (SERIES * 100))
    for tick in range(first_tick, first_tick + ticks):
        ts = base_ns + tick * NS
        client.post("/v1/metrics", metric_payload(tick, ts, 0, SERIES))
    return {
        "logs": count,
        "spans": count,
        "points": ticks * SERIES,
        "seconds": round(seconds, 3),
        "log_and_span_items_per_sec": round(2 * count / seconds),
    }, first_tick + ticks


def checks(client, expected, base_ns, ticks):
    """(name, callable) pairs; each callable returns (error or None, ms, bytes)."""
    window = {"start": expected.min_ts // NS - 1, "end": expected.max_ts // NS + 2}

    def logs(name):
        query = expected.queries[name][0]

        def run():
            body, ms, size = client.get(
                "/api/v1/logs", {"query": query, "limit": expected.limit, **window}
            )
            data = body["data"]
            got = [r["timestamp_ns"] for r in data["logs"]]
            error = None
            if data["total_matched"] != expected.counts[name]:
                error = f"total_matched {data['total_matched']} != {expected.counts[name]}"
            elif got != expected.timestamps(name):
                error = f"newest {len(got)} timestamps differ from the reference"
            elif body.get("warnings"):
                error = f"partial result: {body['warnings']}"
            return error, ms, size

        return name, run

    def trace_lookup():
        body, ms, size = client.get(
            "/v1/traces/search", {"trace_id": expected.wanted_trace, "limit": 1000, **window}
        )
        got = {s["span_id"] for s in body["data"]["spans"]}
        error = None
        if got != expected.trace_spans:
            error = f"spans {sorted(got)} != {sorted(expected.trace_spans)}"
        return error, ms, size

    def latest(name):
        query = expected.queries[name][0]

        def run():
            body, ms, size = client.get(
                "/api/v1/logs",
                {"query": query, "limit": expected.limit, "count": "false", **window},
            )
            got = [r["timestamp_ns"] for r in body["data"]["logs"]]
            error = None
            if got != expected.timestamps(name):
                error = f"latest {len(got)} timestamps differ from the reference"
            elif body.get("warnings"):
                error = f"partial result: {body['warnings']}"
            return error, ms, size

        return f"latest_{name}", run

    last = ticks - 1

    def metric(name, query, want):
        def run():
            body, ms, size = client.get(
                "/api/v1/query", {"query": query, "time": (base_ns + last * NS) // NS + 1}
            )
            got = {
                r["metric"].get("env", ""): float(r["value"][1]) for r in body["data"]["result"]
            }
            return (None if got == want else f"{got} != {want}"), ms, size

        return name, run

    sums = {}
    for s in range(SERIES):
        env = "prod" if s % 4 else "stage"
        sums[env] = sums.get(env, 0.0) + metric_value(s, last)

    fast = [latest(name) for name in ("newest_errors", "service_errors", "common_text")]
    return [logs(name) for name in expected.queries] + fast + [
        ("trace_lookup", trace_lookup),
        metric("metric_selector", 'harness_value{host="h17"}', {"prod": metric_value(17, last)}),
        metric("metric_sum_by", "sum by (env) (harness_value)", sums),
    ]


def percentile(sorted_ms, fraction):
    return round(sorted_ms[round((len(sorted_ms) - 1) * fraction)], 3)


def measure(run_list, requests, concurrency):
    results = {}
    for name, run in run_list:
        with futures.ThreadPoolExecutor(concurrency) as pool:
            outcomes = list(pool.map(lambda _: safe(run), range(requests)))
        errors = sorted({o[0] for o in outcomes if o[0]})
        times = sorted(o[1] for o in outcomes)
        results[name] = {
            "requests": requests,
            "failures": sum(1 for o in outcomes if o[0]),
            "first_error": errors[0] if errors else None,
            "p50_ms": percentile(times, 0.5),
            "p95_ms": percentile(times, 0.95),
            "p99_ms": percentile(times, 0.99),
            "response_bytes": outcomes[-1][2],
        }
    return results


def safe(run):
    try:
        return run()
    except (urllib.error.URLError, TimeoutError, KeyError, ValueError) as error:
        return f"request failed: {error}", 60_000.0, 0


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_server(binary, data_dir, port, grpc_port=None):
    env = {
        **os.environ,
        "PARQTEL_BIND": f"127.0.0.1:{port}",
        "PARQTEL_DATA_DIR": data_dir,
        "PARQTEL__SERVER__GRPC_BIND_ADDRESS": f"127.0.0.1:{grpc_port}" if grpc_port else "",
        "RUST_LOG": os.environ.get("RUST_LOG", "warn"),
    }
    log = open(os.path.join(data_dir, "server.log"), "ab")
    process = subprocess.Popen([binary, "serve"], env=env, stdout=log, stderr=log)
    deadline = time.time() + 60
    while time.time() < deadline:
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1).close()
            return process
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            if process.poll() is not None:
                break
            time.sleep(0.2)
    process.kill()
    raise SystemExit(f"server did not become healthy; see {data_dir}/server.log")


def git_sha():
    out = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    return out.stdout.strip() or None


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--bin", help="server binary to start on a temporary data directory")
    target.add_argument("--url", help="already running server (opt-in; it receives writes)")
    parser.add_argument("--scale", choices=SCALES, default="smoke")
    parser.add_argument("--count", type=int, help="logs (and spans) to ingest; overrides --scale")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--requests", type=int, default=50, help="timed requests per query")
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--workers", type=int, default=4, help="ingest connections")
    parser.add_argument("--out", help="write the JSON report here")
    parser.add_argument(
        "--from-bin",
        help="older server that ingests; --bin then takes over its data directory "
        "(upgrade) and ingests a tenth more, and the older one takes it back (rollback)",
    )
    args = parser.parse_args()
    count = args.count or SCALES[args.scale]
    token = os.environ.get("PARQTEL_TOKEN")
    if args.from_bin and not args.bin:
        parser.error("--from-bin needs --bin")

    data_dir = server = None
    url = args.url
    if args.bin:
        data_dir = tempfile.mkdtemp(prefix="parqtel-harness-")
        port = free_port()
        server = start_server(args.from_bin or args.bin, data_dir, port)
        url = f"http://127.0.0.1:{port}"
    try:
        client = Client(url, token)
        base_ns = (int(time.time()) - 120) * NS
        expected = Expected(args.seed, count, base_ns)
        ingested, ticks = ingest(client, args.seed, count, base_ns, expected, args.workers)
        run_list = checks(client, expected, base_ns, ticks)
        stages = [("after_kill_9", args.bin)]
        if args.from_bin:
            # The older binary's own answers are not what is under test here.
            stages = [("upgraded", args.bin), ("rolled_back", args.from_bin)]
            phases = {}
        else:
            phases = {"live": measure(run_list, args.requests, args.concurrency)}
        for phase, binary in stages if server else []:
            server.send_signal(signal.SIGKILL)
            server.wait()
            server = start_server(binary, data_dir, port)
            phases[phase] = measure(run_list, args.requests, args.concurrency)
            if phase == "upgraded":
                # The older binary must also read what the newer one writes.
                _, ticks = ingest(
                    client, args.seed, count // 10, base_ns, expected, args.workers, count, ticks
                )
                run_list = checks(client, expected, base_ns, ticks)
    finally:
        if server:
            server.terminate()
            server.wait()

    report = {
        "git_sha": git_sha(),
        "binary": args.bin,
        "from_binary": args.from_bin,
        "host": f"{platform.system()} {platform.machine()} cpus={os.cpu_count()}",
        "seed": args.seed,
        "count": count,
        "concurrency": args.concurrency,
        "ingest": ingested,
        "queries": phases,
    }
    if args.out:
        with open(args.out, "w") as out:
            json.dump(report, out, indent=2)
    failed = False
    print(f"ingest: {ingested}")
    for phase, results in phases.items():
        print(f"\n[{phase}] {'query':<18} {'p50':>9} {'p95':>9} {'fail':>5}")
        for name, r in results.items():
            failed |= r["failures"] > 0
            print(f"  {name:<22} {r['p50_ms']:>9} {r['p95_ms']:>9} {r['failures']:>5}")
            if r["first_error"]:
                print(f"    {r['first_error'][:200]}")
    if data_dir:
        if failed:
            print(f"data kept for inspection: {data_dir}")
        else:
            shutil.rmtree(data_dir)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
