#!/usr/bin/env python3
"""Ranked search must give the same totals and scores with and without the
block filter files, which only let it skip blocks.

    scripts/checks/ranked_equivalence.py --bin target/release/parqtel
"""
import argparse
import glob
import os
import pathlib
import shutil
import statistics
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "bench"))
import harness as h  # noqa: E402

COUNT = 100_000


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    binary = os.path.abspath(parser.parse_args().bin)
    os.environ.update(PARQTEL__LOGS__MAX_ROWS_PER_BLOCK="1000", PARQTEL__LOGS__ROW_GROUP_SIZE="1000")
    work = tempfile.mkdtemp(prefix="parqtel-ranked-")
    port = h.free_port()
    server = h.start_server(binary, work, port)
    client = h.Client(f"http://127.0.0.1:{port}", None)
    base = (int(time.time()) - 120) * h.NS
    expected = h.Expected(1, COUNT, base)
    h.ingest(client, 1, COUNT, base, expected, 4)
    time.sleep(5)
    end = expected.max_ts // h.NS + 2
    queries = [
        f'"request {COUNT // 2} handled"',
        "needle-überlauf",
        f"handled {COUNT // 3}",
        "handled -status=200",
        "zzz-not-there handled",
        "handled",
    ]

    def run():
        results = []
        for query in queries:
            params = {"query": query, "order": "score", "limit": 50,
                      "start": end - 86400, "end": end}
            times = []
            for _ in range(5):
                body, ms, _ = client.get("/api/v1/logs", params)
                times.append(ms)
            data = body["data"]
            results.append(((data["total_matched"], [round(s, 9) for s in data["scores"]],
                             sorted(r["body"] for r in data["logs"]), body["warnings"]),
                            statistics.median(times)))
        return results

    try:
        with_filters = run()
        filters = glob.glob(f"{work}/logs/*.filter")
        for path in filters:
            os.rename(path, path + ".off")
        without = run()
    finally:
        server.terminate()
        server.wait()
    failed = 0
    print(f"  {len(filters)} filter files")
    for query, (a, fast), (b, slow) in zip(queries, with_filters, without):
        failed += a != b
        print(f"  {'ok' if a == b else 'FAIL':<5}{query!r:<34} matches={a[0]:<7} "
              f"with={fast:.0f}ms without={slow:.0f}ms")
    if failed or not filters:
        print(f"data kept in {work}")
        return 1
    shutil.rmtree(work)
    print("ranked equivalence passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
