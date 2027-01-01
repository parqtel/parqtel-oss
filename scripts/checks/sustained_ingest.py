#!/usr/bin/env python3
"""Holds a fixed mixed OTLP load while blocks flush and compact, and checks it stays bounded.

A fresh server receives `otlp_load ... mixed` at --rate items/s for --minutes,
with compaction intervals shortened so merges run during the test. Every five
seconds the server's buffer, metric L0 backlog, refused requests and memory are
sampled, while a probe times how long an acknowledged log takes to become
searchable. The run fails if any batch is refused, the probe's p95 exceeds
--delay-ms, or the buffer or backlog in the last third of the run exceeds the
highest value seen in the middle third by more than --growth.

    cargo build --release -p parqtel-server --bin parqtel --example otlp_load
    scripts/checks/sustained_ingest.py --bin target/release/parqtel --rate 200000 --minutes 20
"""
import argparse
import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "bench"))
import harness as h  # noqa: E402

GAUGES = {
    "buffer_points": re.compile(r'^parqtel_buffer_points\{signal="(\w+)"\} (\S+)$'),
    "l0_blocks": re.compile(r'^parqtel_compaction_backlog_blocks\{signal="metrics",level="l0"\} (\S+)$'),
    "rejected": re.compile(r"^parqtel_ingest_rejected_total (\S+)$"),
    "dropped": re.compile(r'^parqtel_buffer_dropped_total\{[^}]*\} (\S+)$'),
    "blocks": re.compile(r'^parqtel_block_index_blocks\{signal="(\w+)"\} (\S+)$'),
}


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def rss_bytes(pid):
    # The server's own RSS gauge reads 0 on macOS; ps works on both.
    done = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    return int(done.stdout.strip() or 0) * 1024


def sample(port, pid):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as response:
        text = response.read().decode()
    out = {"t": time.time(), "buffer_points": 0.0, "dropped": 0.0, "blocks": {},
           "rss_bytes": rss_bytes(pid)}
    for line in text.splitlines():
        for name, pattern in GAUGES.items():
            match = pattern.match(line)
            if not match:
                continue
            if name == "buffer_points":
                out[name] += float(match[2])
            elif name == "dropped":
                out[name] += float(match[1])
            elif name == "blocks":
                out[name][match[1]] = float(match[2])
            else:
                out[name] = float(match[1])
    return out


class Load:
    """Runs `otlp_load ... mixed` in 60-second segments until stopped."""

    SEGMENT = 60

    def __init__(self, generator, grpc_port, rate, connections):
        self.command = [generator, f"http://127.0.0.1:{grpc_port}", "mixed",
                        str(self.SEGMENT), str(connections), str(rate)]
        self.segments, self.errors, self.stop = [], [], threading.Event()
        self.thread = threading.Thread(target=self.run)

    def run(self):
        while not self.stop.is_set():
            done = subprocess.run(self.command, capture_output=True, text=True,
                                  timeout=self.SEGMENT * 4)
            found = re.search(r"(\d+) accepted in ([\d.]+)s.*refused by gRPC code \{(.*)\}",
                              done.stdout)
            if done.returncode or not found:
                self.errors.append(done.stderr.strip()[-300:] or done.stdout.strip()[-300:])
                return
            self.segments.append({"accepted": int(found[1]), "seconds": float(found[2]),
                                  "refused": found[3]})


def probe(client, stop, delays, failures):
    """Times an acknowledged, marked log record until the log search returns it."""
    n = 0
    while not stop.is_set():
        n += 1
        marker = f"sustain-{os.getpid()}-{n}"
        record = h.log_record(7, n, time.time_ns())
        record.update(ts=time.time_ns(), body=marker)
        try:
            client.post("/v1/logs", h.log_payload([record]))
        except Exception as error:  # a refused probe write is a failure, not a retry
            failures.append(f"probe write: {error}")
            continue
        acked, now = time.perf_counter(), int(time.time())
        while True:
            try:
                body, _, _ = client.get("/api/v1/logs", {"query": f'"{marker}"',
                                                         "start": now - 60, "end": now + 60})
                if body["data"]["total_matched"]:
                    break
            except Exception as error:
                failures.append(f"probe read: {error}")
                break
            if time.perf_counter() - acked > 30:
                failures.append(f"{marker} not searchable after 30 s")
                break
            time.sleep(0.02)
        delays.append((time.perf_counter() - acked) * 1000)
        stop.wait(1.0)


def bounded(samples, key, growth):
    """The last third's peak may exceed the middle third's peak by at most `growth`."""
    third = len(samples) // 3
    middle = [s[key] for s in samples[third:2 * third]]
    last = [s[key] for s in samples[2 * third:]]
    if not middle or not last:
        return None, None, False
    limit = max(middle) * (1 + growth) + 1
    return max(middle), max(last), max(last) <= limit


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--load-gen", help="otlp_load binary; default: examples/ beside --bin")
    parser.add_argument("--rate", type=int, default=200_000, help="mixed items/s")
    parser.add_argument("--minutes", type=float, default=20)
    parser.add_argument("--connections", type=int, default=8)
    parser.add_argument("--delay-ms", type=float, default=2000, help="p95 searchable delay bound")
    parser.add_argument("--growth", type=float, default=0.5,
                        help="allowed rise of the last third's peak over the middle third's")
    parser.add_argument("--compaction-interval", type=int, default=60)
    parser.add_argument("--out", default="sustained-ingest.json")
    args = parser.parse_args()
    generator = args.load_gen or str(pathlib.Path(args.bin).parent / "examples" / "otlp_load")
    if not os.path.exists(generator):
        parser.error(f"{generator} not found; build it with `cargo build --release "
                     "-p parqtel-server --example otlp_load`")

    for signal in ("STORAGE", "LOGS"):
        os.environ[f"PARQTEL__{signal}__COMPACTION_INTERVAL_SECS"] = str(args.compaction_interval)
    work = tempfile.mkdtemp(prefix="parqtel-sustain-")
    port, grpc_port = h.free_port(), h.free_port()
    server = h.start_server(args.bin, work, port, grpc_port)
    client = h.Client(f"http://127.0.0.1:{port}", None)
    load = Load(generator, grpc_port, args.rate, args.connections)
    stop, delays, failures, samples = threading.Event(), [], [], []
    prober = threading.Thread(target=probe, args=(client, stop, delays, failures))
    ok = False
    try:
        load.thread.start()
        prober.start()
        end = time.time() + args.minutes * 60
        while time.time() < end and not load.errors:
            if server.poll() is not None:
                failures.append(f"server exited with {server.returncode}")
                break
            samples.append(sample(port, server.pid))
            time.sleep(5)
        stop.set()
        load.stop.set()
        prober.join()
        load.thread.join()
        samples.append(sample(port, server.pid))

        delays.sort()
        accepted = sum(s["accepted"] for s in load.segments)
        seconds = sum(s["seconds"] for s in load.segments)
        refused = [s["refused"] for s in load.segments if s["refused"]]
        checks = {}
        for key in ("buffer_points", "l0_blocks"):
            middle, last, good = bounded(samples, key, args.growth)
            checks[key] = {"middle_peak": middle, "last_peak": last, "bounded": good}
        p95 = h.percentile(delays, 0.95) if delays else None
        report = {
            "git_sha": h.git_sha(),
            "binary_sha256": sha256(args.bin),
            "target_items_per_sec": args.rate,
            "accepted_items_per_sec": round(accepted / seconds) if seconds else 0,
            "slowest_segment_items_per_sec": min(
                (round(s["accepted"] / s["seconds"]) for s in load.segments), default=0),
            "seconds": round(seconds),
            "refused": refused,
            "load_errors": load.errors,
            "rejected_total": samples[-1].get("rejected", 0),
            "buffer_dropped_total": samples[-1]["dropped"],
            "peak_rss_mb": round(max(s.get("rss_bytes", 0) for s in samples) / 1e6),
            "final_blocks": samples[-1]["blocks"],
            "searchable_delay": {"probes": len(delays), "p50_ms": h.percentile(delays, 0.5)
                                 if delays else None, "p95_ms": p95,
                                 "max_ms": delays[-1] if delays else None},
            "checks": checks,
            "failures": failures[:20],
            "samples": samples,
        }
        ok = (not refused and not load.errors and not failures
              and report["rejected_total"] == 0 and report["buffer_dropped_total"] == 0
              and p95 is not None and p95 <= args.delay_ms
              and all(c["bounded"] for c in checks.values()))
        report["verdict"] = "pass" if ok else "fail"
        with open(args.out, "w") as f:
            json.dump(report, f, indent=1)
        summary = {k: v for k, v in report.items() if k != "samples"}
        print(json.dumps(summary, indent=1))
    finally:
        stop.set()
        load.stop.set()
        server.terminate()
        server.wait()
        if ok:
            shutil.rmtree(work, ignore_errors=True)
        else:
            print(f"data kept in {work}", file=sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
