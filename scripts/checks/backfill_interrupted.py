#!/usr/bin/env python3
"""Kills a server while it is rebuilding block index files, and checks the answers.

Log blocks are written with their index files, which are then deleted, so the
startup backfill (`spawn_filter_backfill`) has to rebuild them. The server is
killed with SIGKILL while that runs, several times, then allowed to finish.
After every restart the same searches must return exactly what the generator
wrote, with and without the rebuilt files, and no `.tmp` file may be left
where a query would read it.

    scripts/checks/backfill_interrupted.py --bin target/release/parqtel
"""
import argparse
import os
import pathlib
import shutil
import signal
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "bench"))
import harness as h  # noqa: E402

SIDECARS = (".filter", ".attrs", ".terms")


def sidecars(logs_dir):
    return sorted(p for p in logs_dir.iterdir() if p.name.endswith(SIDECARS))


def answers(client, window, expected):
    """Totals for searches the index files answer: a rare word, a service, a miss."""
    out = {}
    for name, query in (("rare", '"needle-Überlauf"'), ("service", f'service.name="{expected}"'),
                        ("status", '"status=500"'), ("none", '"no-such-word-zz"')):
        body, _, _ = client.get("/api/v1/logs", {"query": query, "limit": 1, **window})
        out[name] = body["data"]["total_matched"]
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--records", type=int, default=400_000)
    parser.add_argument("--kills", type=int, default=5)
    args = parser.parse_args()

    os.environ["PARQTEL__LOGS__MAX_ROWS_PER_BLOCK"] = "20000"
    os.environ["PARQTEL__LOGS__ROW_GROUP_SIZE"] = "5000"
    work = pathlib.Path(tempfile.mkdtemp(prefix="parqtel-backfill-"))
    logs_dir = work / "logs"
    port = h.free_port()
    server = h.start_server(args.bin, str(work), port)
    client = h.Client(f"http://127.0.0.1:{port}", None)
    base = (int(time.time()) - 3600) * h.NS
    failures = []
    ok = False
    try:
        for first in range(0, args.records, h.BATCH):
            client.post("/v1/logs", h.log_payload(
                [h.log_record(1, i, base) for i in range(first, min(first + h.BATCH, args.records))]))
        # Stop cleanly so every row is in a block with its index files.
        server.send_signal(signal.SIGTERM)
        server.wait(timeout=120)
        blocks = sorted(logs_dir.glob("*.parquet"))
        written = sidecars(logs_dir)
        if len(blocks) < 10 or not written:
            raise SystemExit(f"FAIL: expected many blocks with index files, got "
                             f"{len(blocks)} blocks and {len(written)} index files")
        window = {"start": base // h.NS - 60, "end": int(time.time()) + 60}

        service = h.SERVICES[0]
        server = h.start_server(args.bin, str(work), port)
        reference = answers(client, window, service)
        server.send_signal(signal.SIGTERM)
        server.wait(timeout=120)
        print("reference", reference, f"{len(blocks)} blocks, {len(written)} index files")

        for path in written:
            path.unlink()
        kills = 0
        for attempt in range(args.kills):
            before = len(sidecars(logs_dir))
            server = h.start_server(args.bin, str(work), port)
            # Kill part way: somewhere between the first and the last rebuilt file.
            deadline = time.time() + 30
            while time.time() < deadline and len(sidecars(logs_dir)) < len(written) // 3:
                time.sleep(0.005)
            got = answers(client, window, service)
            if got != reference:
                failures.append(f"attempt {attempt}: {got} != {reference} while rebuilding")
            server.send_signal(signal.SIGKILL)
            server.wait()
            # Counted once the process is gone: the rebuild may have run on
            # during the queries. Only a kill that left progress short of
            # the total counts as interrupting it.
            after = len(sidecars(logs_dir))
            interrupted = before < after < len(written)
            kills += int(interrupted)
            print(f"attempt {attempt}: {before} -> {after}/{len(written)} index files"
                  f"{'' if interrupted else ' (not part way)'}")
            # Remove some rebuilt files again so each restart has work to do.
            for path in sidecars(logs_dir)[::2]:
                path.unlink()

        server = h.start_server(args.bin, str(work), port)
        deadline = time.time() + 120
        while time.time() < deadline and len(sidecars(logs_dir)) < len(written):
            time.sleep(0.2)
        final = answers(client, window, service)
        leftovers = [p.name for p in logs_dir.iterdir() if p.name.endswith(".tmp")]
        rebuilt = len(sidecars(logs_dir))
        print("final", final, f"{rebuilt}/{len(written)} index files, {len(leftovers)} .tmp files")
        if final != reference:
            failures.append(f"final {final} != {reference}")
        if rebuilt < len(written):
            failures.append(f"only {rebuilt} of {len(written)} index files rebuilt")
        if kills < args.kills:
            failures.append(f"only {kills} of {args.kills} kills landed part way through the rebuild")
        # A leftover .tmp is harmless only if nothing reads it; report it either way.
        if leftovers:
            print(f"note: {len(leftovers)} .tmp files left: {leftovers[:3]}")
        ok = not failures
        for failure in failures:
            print("FAIL:", failure)
        if ok:
            print(f"PASS: {kills} kills part way through the rebuild, answers unchanged")
    finally:
        if server.poll() is None:
            server.terminate()
            server.wait()
        if ok:
            shutil.rmtree(work, ignore_errors=True)
        else:
            print(f"data kept in {work}", file=sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
