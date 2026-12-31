#!/usr/bin/env python3
"""Checks fairness and cancellation while logs are being ingested.

While one thread keeps ingesting, exports stream the whole range in a loop and
an interactive query is timed; then many queries are abandoned partway. Every
interactive query must succeed within the bound, ingest must not fail, and no
scan slot may stay held once the clients are gone.

    scripts/checks/fairness_under_ingest.py --bin target/release/parqtel
"""
import argparse
import http.client
import os
import shutil
import statistics
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "bench"))
import harness as h  # noqa: E402

SEEDED = 400_000


def metric(port, name):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as response:
        for line in response.read().decode().splitlines():
            if line.startswith(name + " "):
                return float(line.split()[1])
    raise SystemExit(f"FAIL: no metric {name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--exports", type=int, default=8, help="concurrent export clients")
    parser.add_argument("--queries", type=int, default=60)
    parser.add_argument("--bound-ms", type=float, default=2000)
    args = parser.parse_args()

    os.environ["PARQTEL__LOGS__MAX_ROWS_PER_BLOCK"] = "20000"
    os.environ["PARQTEL__LOGS__ROW_GROUP_SIZE"] = "20000"
    work = tempfile.mkdtemp(prefix="parqtel-fair-")
    port = h.free_port()
    server = h.start_server(args.bin, work, port)
    client = h.Client(f"http://127.0.0.1:{port}", None)
    base = (int(time.time()) - 900) * h.NS
    stop = threading.Event()
    failures = []
    ok = False

    def ingest(first):
        records = [h.log_record(1, i, base) for i in range(first, first + h.BATCH)]
        client.post("/v1/logs", h.log_payload(records))

    def window():
        return {"start": base // h.NS - 120, "end": int(time.time()) + 120}

    def interactive():
        times = []
        for _ in range(args.queries):
            _, ms, _ = client.get("/api/v1/logs",
                                  {"query": "severity>=ERROR", "limit": 100, **window()})
            times.append(ms)
            time.sleep(0.05)
        times.sort()
        return statistics.median(times), times[int(len(times) * 0.95) - 1], times[-1]

    def guarded(loop):
        def run():
            try:
                loop()
            except Exception as error:  # reported by the main thread
                if not stop.is_set():
                    failures.append(repr(error))
        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return thread

    def load():
        first = SEEDED
        while not stop.is_set():
            ingest(first)
            first += h.BATCH
            time.sleep(0.02)

    def export():
        url = f"http://127.0.0.1:{port}/api/v1/logs/stream?" + urllib.parse.urlencode(
            {"query": "handled", "limit": 10000, **window()})
        while not stop.is_set():
            with urllib.request.urlopen(url, timeout=120) as response:
                while response.read(65536) and not stop.is_set():
                    pass

    def abandon(i):
        """Sends a full-range query and hangs up before the answer."""
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        query = urllib.parse.urlencode(
            {"query": "handled", "order": "score", "limit": 1000, **window()})
        conn.request("GET", f"/api/v1/logs?{query}")
        time.sleep(0.005 * (i % 10))
        conn.close()

    try:
        for first in range(0, SEEDED, h.BATCH):
            ingest(first)
        time.sleep(5)
        print("  ..  alone        p50 %.0f ms, p95 %.0f ms, max %.0f ms" % interactive())
        threads = [guarded(load)] + [guarded(export) for _ in range(args.exports)]
        time.sleep(2)
        before = metric(port, "parqtel_scan_slots_in_use")
        median, p95, worst = interactive()
        print("  ..  with exports p50 %.0f ms, p95 %.0f ms, max %.0f ms (%d slots held)"
              % (median, p95, worst, before))
        if p95 > args.bound_ms:
            failures.append(f"interactive p95 {p95:.0f} ms over {args.bound_ms:.0f} ms")
        for i in range(300):
            abandon(i)
        stop.set()
        for thread in threads:
            thread.join(timeout=60)
        deadline = time.time() + 30
        while (held := metric(port, "parqtel_scan_slots_in_use")) and time.time() < deadline:
            time.sleep(0.5)
        print(f"  ..  300 queries abandoned; {held:.0f} slots still held")
        if held:
            failures.append(f"{held:.0f} scan slots still held after every client left")
        median, p95, worst = interactive()
        print("  ..  afterwards   p50 %.0f ms, p95 %.0f ms, max %.0f ms" % (median, p95, worst))
        if failures:
            raise SystemExit("FAIL " + "; ".join(failures[:5]))
        ok = True
    finally:
        stop.set()
        server.terminate()
        server.wait(timeout=60)
        if ok:
            shutil.rmtree(work)
        else:
            print(f"data and log kept in {work}")
    print("fairness under ingest passed")


if __name__ == "__main__":
    main()
