#!/usr/bin/env python3
"""Qualification run against the frozen gates in qualification.json.

    qualify.py --plan                                   # sizes and estimates, no I/O
    qualify.py --bin target/release/parqtel --logs 20000 --points 40000 \\
        --series 200 --requests 20 --runs 1             # reduced-scale check
    qualify.py --bin target/release/parqtel --logs 10000000000 --points 0 \\
        --data-dir /big/disk/q                          # 10 B logs
    qualify.py --bin target/release/parqtel --logs 0 --points 10000000000 \\
        --data-dir /big/disk/q                          # 10 B metric points

With --load-rate the warm gates run a second time while the `otlp_load` example
sends mixed OTLP/gRPC traffic at that many items per second. Pick the rate from
what `otlp_load ... mixed` reaches unthrottled on the same machine.

Signals are sized independently. Expected answers come from the generator, not
from the server. Parameters are randomised per request. A wrong, partial or
timed-out answer fails its gate. The verdict is "qualified" only when every gate
passed at the manifest's sizes and method; anything smaller is "reduced scale".
Stdlib only.
"""
import argparse
import concurrent.futures as futures
import hashlib
import json
import os
import pathlib
import platform
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import harness as h  # noqa: E402

DAY_NS = 86_400 * h.NS
CHUNK = 50_000
# The server keeps this many exemplars by default (`ingest.max_exemplars`).
MAX_EXEMPLARS = 100_000
HISTOGRAM = "harness_latency_seconds"
# Only for --plan. Measured with a release build of `b65f851` on the harness data over 10,000
# series, one Apple M1. Blocks and indexes, 2 M then 20 M of each record: 36 then 19 B a log,
# 12.8 then 12.5 B a span, 10.3 B a point both times; seeding at 322,000 log-and-span items/s
# and 516,000 points/s at 20 M. The values are the smaller run's, the larger bound, since only
# two sizes were measured. ITEMS_PER_SEC is kept below both rates. The WAL is not counted; it
# stayed near 0.5 GB at both sizes.
BYTES_PER_LOG, BYTES_PER_SPAN, BYTES_PER_POINT, ITEMS_PER_SEC = 36, 13, 10, 300_000


class Dataset:
    def __init__(self, seed, logs, points, series, now_ns):
        self.seed, self.logs, self.series = seed, logs, series
        self.ticks = points // series if points else 0
        # Both signals fit in one day, so default retention keeps all of it.
        self.log_step = min(1_000_000, DAY_NS // max(1, logs // 10))
        self.tick_step = min(15 * h.NS, DAY_NS // max(1, self.ticks))
        span = max((logs // 10) * self.log_step, self.ticks * self.tick_step)
        self.base = (now_ns - span) // h.NS * h.NS - 120 * h.NS

    def log(self, i):
        record = h.log_record(self.seed, i, self.base)
        late = 60 * h.NS if i % h.LATE_EVERY == 0 else 0
        record["ts"] = self.base + (i // 10) * self.log_step - late
        return record

    def window(self):
        end = self.base + max((self.logs // 10) * self.log_step, self.ticks * self.tick_step)
        return {"start": self.base // h.NS - 61, "end": end // h.NS + 2}


def ingest_logs(url, data, start, stop):
    """Worker: sends records [start, stop) and returns their per-service answers."""
    client = h.Client(url, os.environ.get("PARQTEL_TOKEN"))
    counts, newest = dict.fromkeys(h.SERVICES, 0), {s: [] for s in h.SERVICES}
    for first in range(start, stop, h.BATCH):
        records = [data.log(i) for i in range(first, min(first + h.BATCH, stop))]
        client.post("/v1/logs", h.log_payload(records))
        client.post("/v1/traces", h.span_payload(records))
        for r in records:
            if r["severity"] >= 17:
                counts[r["service"]] += 1
                newest[r["service"]].append(r["ts"])
    return counts, {s: sorted(v, reverse=True)[:100] for s, v in newest.items()}


def ingest_points(url, data, first_tick, last_tick):
    client = h.Client(url, os.environ.get("PARQTEL_TOKEN"))
    for tick in range(first_tick, last_tick):
        for lo in range(0, data.series, 5_000):
            payload = h.metric_payload(
                tick, data.base + tick * data.tick_step, lo, min(lo + 5_000, data.series)
            )
            client.post("/v1/metrics", payload)


def ingest(url, data, workers):
    counts, newest = dict.fromkeys(h.SERVICES, 0), {s: [] for s in h.SERVICES}
    started = time.perf_counter()
    with futures.ProcessPoolExecutor(workers) as pool:
        for at in range(0, data.logs, CHUNK * workers):
            jobs = [
                pool.submit(ingest_logs, url, data, s, min(s + CHUNK, data.logs))
                for s in range(at, min(at + CHUNK * workers, data.logs), CHUNK)
            ]
            for job in jobs:
                part_counts, part_newest = job.result()
                for s in h.SERVICES:
                    counts[s] += part_counts[s]
                    newest[s] = sorted(newest[s] + part_newest[s], reverse=True)[:100]
        log_secs = time.perf_counter() - started
        # One window of ticks at a time keeps series roughly in time order.
        step = max(1, data.ticks // 1000)
        for at in range(0, data.ticks, step * workers):
            jobs = [
                pool.submit(ingest_points, url, data, t, min(t + step, data.ticks))
                for t in range(at, min(at + step * workers, data.ticks), step)
            ]
            for job in jobs:
                job.result()
    total = time.perf_counter() - started
    rates = {
        "log_and_span_items_per_sec": round(2 * data.logs / log_secs) if data.logs else None,
        "metric_points_per_sec": round(data.ticks * data.series / (total - log_secs))
        if data.ticks
        else None,
    }
    return counts, newest, rates


class Exemplars:
    """Exemplar n is on series n % 4, at its own time, linking to one trace."""

    def __init__(self, data):
        self.groups = max(1, data.logs // h.SPANS_PER_TRACE)
        self.count = min(MAX_EXEMPLARS, self.groups)
        self.step = (data.logs // 10) * data.log_step // self.count
        self.base = data.base

    def ts(self, n):
        return self.base + n * self.step

    def group(self, n):
        return n * self.groups // self.count


def ingest_exemplars(url, data):
    client = h.Client(url, os.environ.get("PARQTEL_TOKEN"))
    exemplars = Exemplars(data)
    for first in range(0, exemplars.count, 4_000):
        batch = range(first, min(first + 4_000, exemplars.count))
        points = []
        for route in range(4):
            mine = [n for n in batch if n % 4 == route]
            if not mine:
                continue
            points.append({
                "timeUnixNano": str(exemplars.ts(mine[-1])),
                "count": str(len(mine)),
                "sum": 0.9 * len(mine),
                "bucketCounts": ["0", str(len(mine))],
                "explicitBounds": [0.5],
                "attributes": [h.attr("route", f"r{route}")],
                "exemplars": [{
                    "timeUnixNano": str(exemplars.ts(n)),
                    "asDouble": 0.9,
                    "traceId": h.trace_id(data.seed, exemplars.group(n)),
                    "spanId": f"{exemplars.group(n) * h.SPANS_PER_TRACE + 1:016x}",
                } for n in mine],
            })
        metric = {"name": HISTOGRAM,
                  "histogram": {"aggregationTemporality": 2, "dataPoints": points}}
        client.post("/v1/metrics",
                    {"resourceMetrics": [{"scopeMetrics": [{"metrics": [metric]}]}]})
    return exemplars


def log_gates(data, counts, newest, exemplars):
    window = data.window()
    groups = max(1, data.logs // h.SPANS_PER_TRACE)

    def trace_records(r):
        return records_of(r.randrange(groups))

    def records_of(g):
        first = g * h.SPANS_PER_TRACE
        rows = [data.log(i) for i in range(first, min(first + h.SPANS_PER_TRACE, data.logs))]
        return h.trace_id(data.seed, g), {x["span_id"] for x in rows}

    def logs(client, query, limit, **extra):
        body, ms, _ = client.get(
            "/api/v1/logs", {"query": query, "limit": limit, **extra, **window}
        )
        return body["data"], ms, body.get("warnings")

    def trace_lookup(client, r):
        trace, want = trace_records(r)
        body, ms, _ = client.get("/v1/traces/search", {"trace_id": trace, "limit": 100, **window})
        got = {s["span_id"] for s in body["data"]["spans"]}
        return got == want and not body.get("warnings"), ms

    def newest_filtered(client, r):
        s = r.choice(h.SERVICES)
        got, ms, warn = logs(client, f"service:{s} severity>=ERROR", 100, count="false")
        return [x["timestamp_ns"] for x in got["logs"]] == newest[s] and not warn, ms

    def selective_text(client, r):
        i = r.randrange(data.logs)
        got, ms, warn = logs(client, f'"request {i} handled"', 100)
        return got["total_matched"] == 1 and not warn, ms

    def pruning(client):
        """Work one selective search did, to show the index cut decoding."""
        got, _, _ = client.get(
            "/api/v1/logs",
            {"query": f'"request {data.logs // 2} handled"', "explain": "true", **window},
        )
        return got["data"]["explain"]

    def indexed_count(client, r):
        s = r.choice(h.SERVICES)
        got, ms, warn = logs(client, f"service:{s} severity>=ERROR", 0)
        return got["total_matched"] == counts[s] and not warn, ms

    def trace_to_logs(client, r):
        return drill(client, *trace_records(r))

    def drill(client, trace, want):
        spans, first_ms, _ = client.get("/v1/traces/search", {"trace_id": trace, **window})
        got, ms, warn = logs(client, f"trace_id:{trace}", 100)
        ids = {bytes(x["span_id"]).hex() for x in got["logs"]}
        ok = ids == want == {s["span_id"] for s in spans["data"]["spans"]}
        return ok and not warn, first_ms + ms

    def exemplar_to_logs(client, r):
        # A spike: the exemplars of one series around exemplar n, then its trace.
        n = r.randrange(exemplars.count)
        lo, hi = max(0, n - 200), min(exemplars.count - 1, n + 200)
        half = exemplars.step / 2
        body, first_ms, _ = client.get("/api/v1/query_exemplars", {
            "query": f'{HISTOGRAM}_bucket{{route="r{n % 4}",le="+Inf"}}',
            "start": f"{(exemplars.ts(lo) - half) / h.NS:.6f}",
            "end": f"{(exemplars.ts(hi) + half) / h.NS:.6f}",
        })
        # Every exemplar must link its own span and trace.
        links = {e["labels"]["span_id"]: e["labels"]["trace_id"]
                 for s in body["data"] for e in s["exemplars"]}
        span = lambda m: f"{exemplars.group(m) * h.SPANS_PER_TRACE + 1:016x}"
        want = {span(m): h.trace_id(data.seed, exemplars.group(m))
                for m in range(lo, hi + 1) if m % 4 == n % 4}
        if links != want or body.get("warnings"):
            return False, first_ms
        # Follow the link the server returned; the fixture only says what to expect.
        ok, ms = drill(client, links[span(n)], records_of(exemplars.group(n))[1])
        return ok, first_ms + ms

    checks = {
        "exemplar_to_logs": exemplar_to_logs,
        "trace_lookup": trace_lookup,
        "newest_100_filtered": newest_filtered,
        "selective_text": selective_text,
        "indexed_count": indexed_count,
        "trace_to_logs": trace_to_logs,
    }
    return checks, pruning


def metric_gates(data):
    stage = [s for s in range(data.series) if s % 4 == 0]
    envs = {"stage": stage, "prod": [s for s in range(data.series) if s % 4]}
    offsets = {env: (len(v), sum(s % 7 for s in v)) for env, v in envs.items()}
    last = data.ticks - 1

    def seconds(tick):
        return (data.base + tick * data.tick_step) // h.NS

    def tick_at(ts):
        return min(last, (int(ts * h.NS) - data.base) // data.tick_step)

    def query(client, path, params):
        body, ms, _ = client.get(path, params)
        return body["data"]["result"], ms, body.get("warnings")

    def exact_selector(client, r):
        s, tick = r.randrange(data.series), r.randrange(data.ticks // 2, data.ticks)
        t = seconds(tick) + 1
        got, ms, warn = query(
            client, "/api/v1/query", {"query": f'harness_value{{host="h{s}"}}', "time": t}
        )
        values = [float(x["value"][1]) for x in got]
        return values == [h.metric_value(s, tick_at(t))] and not warn, ms

    def expected_rate(series, end):
        """Prometheus `rate(x[1h])` at `end` seconds, with its extrapolation."""
        end_ns = end * h.NS
        start_ns = end_ns - 3600 * h.NS
        first = max(0, (start_ns - data.base) // data.tick_step + 1)
        final = min(last, (end_ns - data.base) // data.tick_step)
        sampled = (final - first) * data.tick_step / h.NS
        delta = 3.0 * (final - first)
        to_start = (data.base + first * data.tick_step - start_ns) / h.NS
        to_end = (end_ns - data.base - final * data.tick_step) / h.NS
        average = sampled / (final - first)
        if to_start >= average * 1.1:
            to_start = average / 2
        # A counter cannot be extrapolated below zero.
        to_start = min(to_start, sampled * h.metric_value(series, first) / delta)
        if to_end >= average * 1.1:
            to_end = average / 2
        return delta * (sampled + to_start + to_end) / sampled / 3600

    def rate_100(client, r):
        # Hosts h100..h199 and the like: one regex, exactly 100 series.
        hundred = r.randrange(1, max(2, data.series // 100))
        end = r.randrange(seconds(last) - 60, seconds(last) + 1)
        got, ms, warn = query(
            client,
            "/api/v1/query",
            {"query": f'rate(harness_value{{host=~"h{hundred}[0-9][0-9]"}}[1h])', "time": end},
        )
        values = {x["metric"]["host"]: float(x["value"][1]) for x in got}
        want = {f"h{s}": expected_rate(s, end) for s in range(hundred * 100, hundred * 100 + 100)}
        close = values.keys() == want.keys() and all(
            abs(values[k] - v) <= 1e-9 * v for k, v in want.items()
        )
        return close and not warn, ms

    def dashboard(client, r):
        start, end = seconds(0) + 1, seconds(last)
        step = max(1, (end - start) // r.randrange(100, 200))
        # A long-range dashboard asks for pre-aggregated samples: its points move
        # onto 5-minute boundaries, and each is exact at its own time.
        got, ms, warn = query(
            client,
            "/api/v1/query_range",
            {"query": "sum by (env) (harness_value)", "start": start, "end": end, "step": step,
             "preaggregated": "true"},
        )
        warn = [w for w in warn or [] if not w.startswith("preaggregated: ")]
        ok = len(got) == 2 and all(x["values"] for x in got)
        for series in got:
            n, extra = offsets[series["metric"]["env"]]
            ok &= all(float(v) == 3 * n * tick_at(t) + extra for t, v in series["values"])
        return ok and not warn, ms

    return {"exact_selector": exact_selector, "rate_100_series_1h": rate_100,
            "dashboard_24h": dashboard}


def run_gate(url, check, seed, requests, warmup, concurrency):
    token = os.environ.get("PARQTEL_TOKEN")

    def one(n):
        r = random.Random(f"{seed}:{n}")
        try:
            return check(h.Client(url, token), r)
        except Exception as error:  # a timeout or refusal is a failed request
            print(f"    request failed: {error}", file=sys.stderr)
            return False, 60_000.0

    with futures.ThreadPoolExecutor(concurrency) as pool:
        list(pool.map(one, range(-warmup, 0)))
        out = list(pool.map(one, range(requests)))
    times = sorted(ms for _, ms in out)
    return {
        "requests": requests,
        "failures": sum(not ok for ok, _ in out),
        "p50_ms": h.percentile(times, 0.5),
        "p95_ms": h.percentile(times, 0.95),
    }


def searchable_delay(url, data, seconds=30):
    """Time from an acknowledged log to it being searchable, under a steady load."""
    client = h.Client(url, os.environ.get("PARQTEL_TOKEN"))
    stop, rejected = threading.Event(), []

    def load():
        n = 0
        while not stop.wait(0.1):
            records = [h.log_record(data.seed + 1, n + i, h.NS * int(time.time())) for i in range(500)]
            n += 500
            try:
                client.post("/v1/logs", h.log_payload(records))
            except Exception as error:
                rejected.append(str(error))

    thread = threading.Thread(target=load)
    thread.start()
    delays, failures = [], 0
    try:
        end = time.time() + seconds
        n = 0
        while time.time() < end:
            n += 1
            marker = f"probe-{os.getpid()}-{n}"
            record = h.log_record(data.seed, 1, time.time_ns())
            record.update(ts=time.time_ns(), body=marker)
            client.post("/v1/logs", h.log_payload([record]))
            acked, now = time.perf_counter(), int(time.time())
            while True:
                body, _, _ = client.get(
                    "/api/v1/logs", {"query": f'"{marker}"', "start": now - 60, "end": now + 60}
                )
                if body["data"]["total_matched"]:
                    break
                if time.perf_counter() - acked > 10:
                    failures += 1
                    break
                time.sleep(0.02)
            delays.append((time.perf_counter() - acked) * 1000)
            time.sleep(0.2)
    finally:
        stop.set()
        thread.join()
    delays.sort()
    return {
        "requests": len(delays),
        "failures": failures + len(rejected),
        "p50_ms": h.percentile(delays, 0.5),
        "p95_ms": h.percentile(delays, 0.95),
    }


class MixedLoad:
    """Keeps `otlp_load` sending mixed traffic at `rate` items/s until closed."""

    SEGMENT = 30  # seconds; each segment reports what it got accepted

    def __init__(self, generator, grpc_port, rate, connections):
        self.command = [generator, f"http://127.0.0.1:{grpc_port}", "mixed",
                        str(self.SEGMENT), str(connections), str(rate)]
        self.rate, self.segments, self.stop = rate, [], threading.Event()
        self.thread = threading.Thread(target=self.run)

    def run(self):
        while not self.stop.is_set():
            try:
                done = subprocess.run(self.command, capture_output=True, text=True,
                                      timeout=self.SEGMENT * 4)
                found = re.search(r"(\d+) accepted in ([\d.]+)s.*refused by gRPC code \{(.*)\}",
                                  done.stdout)
                if done.returncode or not found:
                    raise RuntimeError(done.stderr.strip()[-200:])
                self.segments.append((int(found[1]), float(found[2]), found[3]))
            except Exception as error:  # a dead loader must fail the run, not end quietly
                self.segments.append((0, self.SEGMENT, f"load generator: {error}"))
                return

    def __enter__(self):
        self.thread.start()
        time.sleep(10)  # reach a steady state before timing anything
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()

    def report(self):
        accepted = sum(a for a, _, _ in self.segments)
        seconds = sum(s for _, s, _ in self.segments)
        return {
            "target_items_per_sec": self.rate,
            "accepted_items_per_sec": round(accepted / seconds) if seconds else 0,
            "seconds": round(seconds),
            "slowest_segment_items_per_sec": min(
                (round(a / s) for a, s, _ in self.segments), default=0),
            "refused": [r for _, _, r in self.segments if r],
        }


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    manifest_path = HERE / "qualification.json"
    manifest = json.loads(manifest_path.read_text())
    targets, method = manifest["targets"], manifest["method"]
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin")
    parser.add_argument("--url", help="already running server (it receives writes)")
    parser.add_argument("--data-dir", help="where the started server keeps data")
    parser.add_argument("--logs", type=int, default=targets["logs"])
    parser.add_argument("--points", type=int, default=targets["points"])
    parser.add_argument("--series", type=int, default=targets["series"])
    parser.add_argument("--requests", type=int, default=method["requests"])
    parser.add_argument("--runs", type=int, default=method["runs"])
    parser.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    parser.add_argument("--load-rate", type=int, help="mixed ingest items/s for a loaded pass")
    parser.add_argument("--load-gen", help="otlp_load binary; default: examples/ beside --bin")
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--out", default="qualification-report.json")
    args = parser.parse_args()
    if args.points and (args.series < 200 or args.points < 2 * args.series):
        parser.error("metrics need at least 200 series and 2 points per series")
    disk = args.logs * (BYTES_PER_LOG + BYTES_PER_SPAN) + args.points * BYTES_PER_POINT
    hours = (2 * args.logs + args.points) / ITEMS_PER_SEC / 3600
    print(
        f"logs={args.logs:,} spans={args.logs:,} points={args.points:,} series={args.series:,}\n"
        f"estimate (upper bound from 2 M and 20 M records): data {disk / 1e9:.0f} GB, "
        f"with compaction headroom {2 * disk / 1e9:.0f} GB, ingest {hours:.1f} h"
    )
    if args.plan:
        return 0
    if not (args.bin or args.url):
        parser.error("--bin or --url is required")
    generator = None
    if args.load_rate:
        if not args.bin:
            parser.error("--load-rate needs --bin, to start the server with gRPC on")
        generator = args.load_gen or str(pathlib.Path(args.bin).parent / "examples" / "otlp_load")
        if not os.path.exists(generator):
            parser.error(f"{generator} not found; build it with `cargo build --release "
                         "-p parqtel-server --example otlp_load`")

    server, data_dir, made = None, args.data_dir, False
    url = args.url
    grpc_port = h.free_port() if generator else None
    load = None
    if args.bin:
        if not data_dir:
            data_dir, made = tempfile.mkdtemp(prefix="parqtel-qualify-"), True
        os.makedirs(data_dir, exist_ok=True)
        free = shutil.disk_usage(data_dir).free
        if free < 2 * disk:
            raise SystemExit(f"{data_dir} has {free / 1e9:.0f} GB free; need {2 * disk / 1e9:.0f} GB")
        port = h.free_port()
        server = h.start_server(args.bin, data_dir, port, grpc_port)
        url = f"http://127.0.0.1:{port}"
    try:
        data = Dataset(manifest["seed"], args.logs, args.points, args.series, time.time_ns())
        counts, newest, rates = ingest(url, data, args.workers)
        checks, pruning, exemplars = {}, None, None
        if args.logs:
            exemplars = ingest_exemplars(url, data)
            gates_for_logs, pruning = log_gates(data, counts, newest, exemplars)
            checks.update(gates_for_logs)
        if args.points:
            checks.update(metric_gates(data))
        results = {}
        if server:
            # A cold pass first: nothing cached by this process.
            server.send_signal(signal.SIGKILL)
            server.wait()
            server = h.start_server(args.bin, data_dir, port, grpc_port)
            results["cold"] = {
                name: run_gate(url, check, 0, method["concurrency"], 0, method["concurrency"])
                for name, check in checks.items()
            }
        for run in range(1, args.runs + 1):
            for label, concurrency in (("c1", 1), (f"c{method['concurrency']}", method["concurrency"])):
                results[f"run{run}_{label}"] = {
                    name: run_gate(
                        url, check, run, args.requests, method["warmup"], concurrency
                    )
                    for name, check in checks.items()
                }
        work = pruning(h.Client(url, os.environ.get("PARQTEL_TOKEN"))) if pruning else None
        results["ingest"] = {"searchable_delay": searchable_delay(url, data)}
        if generator:
            with MixedLoad(generator, grpc_port, args.load_rate, method["concurrency"]) as load:
                for run in range(1, args.runs + 1):
                    results[f"run{run}_c{method['concurrency']}_loaded"] = {
                        name: run_gate(url, check, run, args.requests, method["warmup"],
                                       method["concurrency"])
                        for name, check in checks.items()
                    }
                results["ingest_loaded"] = {"searchable_delay": searchable_delay(url, data)}
    finally:
        if server:
            server.terminate()
            server.wait()

    gates = {}
    warm = f"_c{method['concurrency']}"
    isolated = [r for k, r in results.items() if k.endswith(warm) or k == "ingest"]
    loaded = [r for k, r in results.items() if k.endswith(f"{warm}_loaded") or k == "ingest_loaded"]
    gated = isolated + loaded
    for name, gate in manifest["gates"].items():
        seen = [r[name] for r in gated if name in r]
        if not seen:
            gates[name] = "not measured"
        else:
            ok = all(r["failures"] == 0 and r["p95_ms"] < gate["p95_ms"] for r in seen)
            gates[name] = "pass" if ok else "fail"
    held = load.report() if load else None
    if held:
        # A gate timed under less than the stated load proves nothing.
        ok = not held["refused"] and held["slowest_segment_items_per_sec"] >= 0.95 * args.load_rate
        gates["ingest_load_held"] = "pass" if ok else "fail"
    full = (
        args.logs >= targets["logs"]
        and args.points >= targets["points"]
        and args.series >= targets["series"]
        and args.requests >= method["requests"]
        and args.runs >= method["runs"]
        and held is not None
    )
    if "fail" in gates.values():
        verdict = "failed"
    elif not full:
        verdict = "reduced scale: not a qualification"
    elif "not measured" in gates.values() or manifest["not_covered_here"]:
        verdict = "incomplete: gates outside this runner remain"
    else:
        verdict = "qualified"
    report = {
        "verdict": verdict,
        "gates": gates,
        "not_covered_here": manifest["not_covered_here"],
        "git_sha": h.git_sha(),
        "binary_sha256": sha256(args.bin) if args.bin else None,
        "manifest_sha256": sha256(manifest_path),
        "generator_sha256": sha256(HERE / "harness.py") + ":" + sha256(__file__),
        "host": f"{platform.system()} {platform.machine()} cpus={os.cpu_count()}",
        "dataset": {"logs": args.logs, "points": data.ticks * data.series, "series": args.series,
                    "exemplars": exemplars.count if exemplars else 0},
        "ingest": rates,
        "ingest_load": held,
        "results": results,
        "selective_search_work": work,
    }
    with open(args.out, "w") as out:
        json.dump(report, out, indent=2)
    for name, state in gates.items():
        worst = [max((r[name]["p95_ms"] for r in rows if name in r), default=None)
                 for rows in (isolated, loaded)]
        note = f"; under load: {worst[1]}" if worst[1] is not None else ""
        print(f"  {name:<22} {state:<13} worst p95 ms: {worst[0]}{note}")
    if held:
        print(f"ingest load: {held}")
    print(f"verdict: {verdict}\nreport: {args.out}")
    if made and "fail" not in gates.values():
        shutil.rmtree(data_dir)
    return 1 if "fail" in gates.values() else 0


if __name__ == "__main__":
    sys.exit(main())
