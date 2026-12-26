#!/usr/bin/env python3
"""PromQL label matchers against a brute-force reference.

Series come and go between waves, some lack a label and some carry it empty.
Every matcher form is checked from the memory buffer, after a restart has
flushed it into one block per wave, and with newer points buffered on top.

    scripts/checks/selector_semantics.py --bin target/release/parqtel
"""
import argparse
import itertools
import os
import pathlib
import re
import shutil
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "bench"))
import harness as h  # noqa: E402

METRIC = "sel_value"
HOSTS = ["a", "b", "ab", "A", "a.b", "ü"]
# `None` leaves the label off; an empty value must behave the same.
ZONES = [None, "", "east", "west"]
MATCHERS = [
    ("host", "=", "a"), ("host", "!=", "a"), ("host", "=~", "a.*"), ("host", "!~", "a.*"),
    ("host", "=~", "a.b"), ("host", "=~", "a|b"), ("host", "=", "ü"), ("host", "=", "missing"),
    ("zone", "=", ""), ("zone", "!=", ""), ("zone", "=", "east"), ("zone", "!=", "east"),
    ("zone", "=~", ".*"), ("zone", "=~", ".+"), ("zone", "=~", "east|"), ("zone", "!~", "east|"),
    ("zone", "!~", ".+"), ("nothing", "=", ""), ("nothing", "!=", "x"), ("nothing", "=~", "x"),
    ("service.name", "=", "one"), ("service.name", "!=", "one"), ("service.name", "=~", "o.*"),
]


def matches(labels, matcher):
    name, op, want = matcher
    got = labels.get(name, "")
    if op in ("=", "!="):
        return (got == want) == (op == "=")
    return (re.fullmatch(want, got) is not None) == (op == "=~")


def wave(client, number, ts, seen):
    """Sends one wave; half of its series were not in the previous one."""
    by_service = {}
    for i, (host, zone) in enumerate(itertools.product(HOSTS, ZONES)):
        if (i + number) % 2 and i % 3 == 0:
            continue
        service = "one" if i % 2 else "two"
        labels = {"host": host, "run": str(number // 2)}
        if zone is not None:
            labels["zone"] = zone
        point = {"timeUnixNano": str(ts), "asDouble": number + 1.0,
                 "attributes": [h.attr(k, v) for k, v in labels.items()]}
        by_service.setdefault(service, []).append(point)
        # An empty label is the same series as an absent one.
        identity = tuple(sorted({**{k: v for k, v in labels.items() if v},
                                 "service.name": service}.items()))
        seen[identity] = max(seen.get(identity, 0), number + 1.0)
    client.post("/v1/metrics", {"resourceMetrics": [
        {"resource": h.resource(s), "scopeMetrics": [
            {"metrics": [{"name": METRIC, "gauge": {"dataPoints": points}}]}]}
        for s, points in by_service.items()]})


def check(label, client, now, seen):
    failures = []
    pairs = [(m,) for m in MATCHERS] + [
        (MATCHERS[i], MATCHERS[j]) for i, j in ((2, 9), (1, 12), (3, 20), (5, 11))
    ]
    for selector in pairs:
        text = ",".join(
            f'{n}{op}"{v}"' for n, op, v in selector
        )
        want = {
            key: value for key, value in seen.items()
            if all(matches(dict(key), m) for m in selector)
        }
        body, _, _ = client.get("/api/v1/query", {
            "query": f"last_over_time({METRIC}{{{text}}}[1h])", "time": now // h.NS + 1})
        got = {
            tuple(sorted((k, v) for k, v in s["metric"].items() if v and k != "__name__")):
                float(s["value"][1])
            for s in body["data"]["result"]
        }
        if got != want:
            missing, extra = want.keys() - got.keys(), got.keys() - want.keys()
            wrong = sum(1 for k in want.keys() & got.keys() if want[k] != got[k])
            failures.append(f"{{{text}}}: {len(missing)} missing, {len(extra)} extra, "
                            f"{wrong} wrong values of {len(want)}")
    print(f"  {'FAIL' if failures else 'ok':<5}{label}: {len(pairs) - len(failures)}/{len(pairs)} selectors")
    for failure in failures[:8]:
        print(f"       {failure}")
    return not failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    binary = os.path.abspath(parser.parse_args().bin)
    work = tempfile.mkdtemp(prefix="parqtel-selectors-")
    now = (int(time.time()) - 60) * h.NS
    seen, ok, process = {}, True, None

    def restart():
        nonlocal process
        if process:
            process.terminate()
            process.wait()
        port = h.free_port()
        process = h.start_server(binary, work, port)
        return h.Client(f"http://127.0.0.1:{port}", None)

    try:
        client = restart()
        for number in range(4):
            wave(client, number, now - (10 - number) * h.NS, seen)
            ok = check(f"wave {number + 1}, buffered", client, now, seen) and ok
            client = restart()
            ok = check(f"wave {number + 1}, flushed", client, now, seen) and ok
        wave(client, 4, now, seen)
        ok = check("blocks and buffer together", client, now, seen) and ok
    finally:
        if process:
            process.terminate()
            process.wait()
    if not ok:
        print(f"data kept in {work}")
        return 1
    shutil.rmtree(work)
    print("selector semantics passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
