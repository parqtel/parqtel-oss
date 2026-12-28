#!/usr/bin/env python3
"""Three cross-signal investigations over data with a known answer.

A. error logs -> their traces -> the slow spans -> that service's request rate
C. a latency spike -> its exemplar -> that trace -> its error logs
B. a slow service -> errors nearby in time and resource, with no ids to join on

Run against a throwaway server; it writes to it:

    target/release/parqtel serve &
    scripts/demo/correlation_workflows.py http://127.0.0.1:8080

Each step is an ordinary HTTP API call. Exits non-zero on a wrong answer.
"""
import json
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "bench"))
from harness import NS, Client, attr  # noqa: E402

SLOW_NS = 900_000_000
FAST_NS = 5_000_000


def resource(service, env):
    return {"attributes": [attr("service.name", service), attr("deployment.environment.name", env)]}


def span(trace, span_id, start, duration):
    return {
        "traceId": trace,
        "spanId": span_id,
        "name": "GET /pay",
        "kind": 2,
        "startTimeUnixNano": str(start),
        "endTimeUnixNano": str(start + duration),
        "status": {"code": 1},
    }


def log(ts, body, severity, trace="", span_id=""):
    record = {
        "timeUnixNano": str(ts),
        "severityNumber": severity,
        "body": {"stringValue": body},
    }
    if trace:
        record["traceId"], record["spanId"] = trace, span_id
    return record


def ingest(client, now, run):
    # `run` keeps a second run against the same server from matching the first.
    service = f"payments-{run}"
    traces = [f"{run:08x}{i:024x}" for i in range(1, 11)]
    for env in ("prod", "staging"):
        spans, logs = [], []
        for i, trace in enumerate(traces):
            if env == "staging":
                trace = "f" + trace[1:]
            start = now - (10 - i) * NS
            slow = i < 2
            spans.append(span(trace, f"{i + 1:016x}", start, SLOW_NS if slow else FAST_NS))
            if i < 3:
                # Two error lines per trace: a join must not count the trace twice.
                for line in range(2):
                    logs.append(
                        log(start + line, f"{env} charge failed {i}.{line}", 17, trace, f"{i + 1:016x}")
                    )
        logs.append(log(now - 9 * NS, f"{env} pool exhausted", 17))
        client.post(
            "/v1/traces",
            {"resourceSpans": [{"resource": resource(service, env), "scopeSpans": [{"spans": spans}]}]},
        )
        client.post(
            "/v1/logs",
            {"resourceLogs": [{"resource": resource(service, env), "scopeLogs": [{"logRecords": logs}]}]},
        )
    return service, traces


def check(what, got, want):
    if got != want:
        raise SystemExit(f"FAIL {what}: got {got}, want {want}")
    print(f"  ok  {what}: {got}")


def main():
    client = Client(sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080", None)
    now = (int(time.time()) - 5) * NS
    service, traces = ingest(client, now, int(time.time()) & 0xFFFFFFF)
    window = {"start": now // NS - 120, "end": now // NS + 2}

    print("A. error logs -> slow spans -> service rate")
    body, _, _ = client.get(
        "/api/v1/logs",
        {"query": f"service:{service} res.deployment.environment.name:prod severity>=ERROR", **window},
    )
    logs = body["data"]["logs"]
    check("error lines in prod", len(logs), 7)
    ids = {bytes(r["trace_id"]).hex() for r in logs if any(r["trace_id"])}
    check("distinct traces behind them", len(ids), 3)
    slow = []
    for trace in sorted(ids):
        found, _, _ = client.get("/v1/traces/search", {"trace_id": trace, **window})
        slow += [
            s["trace_id"]
            for s in found["data"]["spans"]
            if s["end_timestamp_ns"] - s["start_timestamp_ns"] >= 500_000_000
        ]
    check("slow spans among them", sorted(slow), traces[:2])
    # Span-derived metrics carry no environment label, so this covers both.
    # They are written by a background task; wait for them.
    query = f'sum_over_time(traces_service_requests_total{{service="{service}"}}[120s])'
    for _ in range(50):
        result, _, _ = client.get("/api/v1/query", {"query": query, "time": window["end"]})
        total = sum(float(r["value"][1]) for r in result["data"]["result"])
        if total == 20:
            break
        time.sleep(0.2)
    check("requests in 120 s, both environments", total, 20.0)
    print(f"      rate over the interval: {total / 120:.3f}/s")

    print("C. metric exemplar -> trace -> error logs")
    histogram = f"checkout_seconds_{service.replace('-', '_')}"
    exemplar = {"timeUnixNano": str(now - 10 * NS), "asDouble": 0.9, "traceId": traces[0], "spanId": f"{1:016x}"}
    point = {
        "timeUnixNano": str(now),
        "count": "1",
        "sum": 0.9,
        "bucketCounts": ["0", "1"],
        "explicitBounds": [0.5],
        "exemplars": [exemplar],
    }
    metric = {"name": histogram, "histogram": {"aggregationTemporality": 2, "dataPoints": [point]}}
    client.post(
        "/v1/metrics",
        {"resourceMetrics": [{"resource": resource(service, "prod"), "scopeMetrics": [{"metrics": [metric]}]}]},
    )
    found, _, _ = client.get(
        "/api/v1/query_exemplars",
        {"query": f'{histogram}_bucket{{le="+Inf"}}', **window},
    )
    linked = [e["labels"]["trace_id"] for s in found["data"] for e in s["exemplars"]]
    check("trace named by the slow bucket", linked, traces[:1])
    spans, _, _ = client.get("/v1/traces/search", {"trace_id": linked[0], **window})
    check("its slow span", [s["span_id"] for s in spans["data"]["spans"]], [f"{1:016x}"])
    body, _, _ = client.get("/api/v1/logs", {"query": f"trace_id:{linked[0]} severity>=ERROR", **window})
    check("its error lines", len(body["data"]["logs"]), 2)

    print("B. slow service -> neighbouring errors without ids")
    params = {
        "anchor_signal": "traces",
        "anchor_timestamp_ns": now - 9 * NS,
        "anchor_labels": json.dumps(
            {"service.name": service, "deployment.environment.name": "prod"}
        ),
        "target_signal": "logs",
        "window_ns": NS // 2,
    }
    found, _, _ = client.get("/v1/correlate", params)
    data = found["data"]
    bodies = sorted(e["record"]["body"] for e in data["correlated"])
    check("marked as inferred", data["inferred"], True)
    check(
        "prod lines within 500 ms, none from staging",
        bodies,
        ["prod charge failed 1.0", "prod charge failed 1.1", "prod pool exhausted"],
    )


if __name__ == "__main__":
    main()
