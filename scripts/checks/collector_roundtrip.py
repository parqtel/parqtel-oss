#!/usr/bin/env python3
"""Telemetry sent through a real OpenTelemetry Collector must read back intact.

Starts a node and a Collector (Docker) that forwards over OTLP/gRPC with gzip
and over OTLP/HTTP protobuf with gzip, sends every metric type, logs and spans
through both, and compares what the node returns with what was sent.

    scripts/checks/collector_roundtrip.py --bin target/release/parqtel
"""
import argparse
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "bench"))
import harness as h  # noqa: E402

IMAGE = "otel/opentelemetry-collector:latest"
CONFIG = """
receivers:
  otlp/grpc: {{protocols: {{http: {{endpoint: 0.0.0.0:4318}}}}}}
  otlp/http: {{protocols: {{http: {{endpoint: 0.0.0.0:4319}}}}}}
exporters:
  otlp/grpc:
    endpoint: host.docker.internal:{grpc}
    tls: {{insecure: true}}
    compression: gzip
  otlphttp/http:
    endpoint: http://host.docker.internal:{http}
    compression: gzip
service:
  pipelines:
    logs/grpc: {{receivers: [otlp/grpc], exporters: [otlp/grpc]}}
    traces/grpc: {{receivers: [otlp/grpc], exporters: [otlp/grpc]}}
    metrics/grpc: {{receivers: [otlp/grpc], exporters: [otlp/grpc]}}
    logs/http: {{receivers: [otlp/http], exporters: [otlphttp/http]}}
    traces/http: {{receivers: [otlp/http], exporters: [otlphttp/http]}}
    metrics/http: {{receivers: [otlp/http], exporters: [otlphttp/http]}}
"""
# Past 2^53, so a value kept as a float would change.
BIG = 9_007_199_254_740_993
TRACE = "5b8efff798038103d269b633813fc60c"
# One per path, or the second span would be taken for a retry of the first.
SPANS = {"grpc": "eee19b7ec3c1b174", "http": "eee19b7ec3c1b175"}


def payloads(path, ts):
    SPAN = SPANS[path]
    start = str(ts - 60 * h.NS)
    point = {"timeUnixNano": str(ts), "startTimeUnixNano": start,
             "attributes": [h.attr("path", path)]}
    exemplar = {"timeUnixNano": str(ts), "traceId": TRACE, "spanId": SPAN, "asDouble": 0.4}
    metrics = [
        {"name": "rt_gauge", "gauge": {"dataPoints": [{**point, "asInt": str(BIG)}]}},
        {"name": "rt_total", "sum": {"aggregationTemporality": 2, "isMonotonic": True,
                                     "dataPoints": [{**point, "asDouble": 41.5}]}},
        {"name": "rt_seconds", "histogram": {"aggregationTemporality": 2, "dataPoints": [{
            **point, "count": "6", "sum": 3.5, "bucketCounts": ["1", "2", "3"],
            "explicitBounds": [0.1, 1.0], "exemplars": [exemplar]}]}},
        {"name": "rt_exp", "exponentialHistogram": {"aggregationTemporality": 2, "dataPoints": [{
            **point, "count": "5", "sum": 12.0, "scale": 0, "zeroCount": "1",
            "positive": {"offset": 0, "bucketCounts": ["2", "2"]}}]}},
        {"name": "rt_summary", "summary": {"dataPoints": [{
            **point, "count": "7", "sum": 9.5,
            "quantileValues": [{"quantile": 0.99, "value": 2.5}]}]}},
    ]
    resource = h.resource(f"rt-{path}")
    log = {"timeUnixNano": str(ts + 123), "severityNumber": 17, "severityText": "ERROR",
           "body": {"stringValue": f"round trip {path} ü"}, "traceId": TRACE, "spanId": SPAN,
           "attributes": [{"key": "attempt", "value": {"intValue": "3"}}]}
    span = {"traceId": TRACE, "spanId": SPAN, "name": f"op-{path}", "kind": 2,
            "startTimeUnixNano": str(ts), "endTimeUnixNano": str(ts + 1_500_001),
            "status": {"code": 2}, "attributes": [h.attr("route", "/x")]}
    return {
        "/v1/metrics": {"resourceMetrics": [{"resource": resource,
                                             "scopeMetrics": [{"metrics": metrics}]}]},
        "/v1/logs": {"resourceLogs": [{"resource": resource,
                                       "scopeLogs": [{"logRecords": [log]}]}]},
        "/v1/traces": {"resourceSpans": [{"resource": resource,
                                          "scopeSpans": [{"spans": [span]}]}]},
    }


def verify(client, ts):
    now = ts // h.NS + 5
    window = {"start": now - 600, "end": now, "limit": 100}

    def instant(query):
        body, _, _ = client.get("/api/v1/query", {"query": query, "time": now})
        return {s["metric"].get("path"): s["value"][1] for s in body["data"]["result"]}

    logs = client.get("/api/v1/logs", {"query": "round", **window})[0]["data"]["logs"]
    spans = client.get("/v1/traces/search", {"trace_id": TRACE, **window})[0]["data"]["spans"]
    exemplars = client.get(
        "/api/v1/query_exemplars", {"query": "rt_seconds_bucket", "start": now - 600, "end": now}
    )[0]["data"]
    seen = {e["labels"].get("trace_id") for series in exemplars for e in series["exemplars"]}
    results = [("exemplar trace id", seen, {TRACE})]
    for path in ("grpc", "http"):
        log = next((r for r in logs if r["body"] == f"round trip {path} ü"), {})
        span = next((s for s in spans if f"op-{path}" in (s.get("name"), s.get("operation_name"))), {})
        results += [
            (f"{path} log nanoseconds", log.get("timestamp_ns"), ts + 123),
            (f"{path} log severity", log.get("severity_number"), 17),
            (f"{path} log ids",
             tuple(bytes(log.get(k) or []).hex() for k in ("trace_id", "span_id")),
             (TRACE, SPANS[path])),
            (f"{path} log attribute", log.get("attributes", {}).get("attempt"), "3"),
            (f"{path} span end", span.get("end_timestamp_ns"), ts + 1_500_001),
            (f"{path} span attribute", span.get("attributes", {}).get("route"), "/x"),
        ]
    # PromQL values are float64, so the integer comes back rounded past 2^53.
    wanted = {
        "rt_gauge": str(int(float(BIG))), "rt_total": "41.5", "rt_seconds_count": "6",
        "rt_seconds_sum": "3.5", 'rt_seconds_bucket{le="1"}': "3",
        "histogram_count(rt_exp)": "5", "histogram_sum(rt_exp)": "12",
        "rt_summary_count": "7", "rt_summary_sum": "9.5", 'rt_summary{quantile="0.99"}': "2.5",
        "rt_summary": "2.5",
    }
    for query, value in wanted.items():
        got = instant(query)
        results.append((query, (got.get("grpc"), got.get("http")), (value, value)))
    failed = 0
    for name, got, want in results:
        if got != want:
            failed += 1
            print(f"  FAIL {name}: {got!r} != {want!r}")
    print(f"  {len(results) - failed}/{len(results)} checks passed")
    return failed


def post(port, path, payload):
    client = h.Client(f"http://127.0.0.1:{port}", None)
    for _ in range(100):
        try:
            return client.post(path, payload)
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.2)
    sys.exit("the collector did not accept data")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    args = parser.parse_args()
    work = pathlib.Path(tempfile.mkdtemp(prefix="parqtel-collector-"))
    http, grpc, in_grpc, in_http = (h.free_port() for _ in range(4))
    (work / "collector.yaml").write_text(CONFIG.format(http=http, grpc=grpc))
    os.chmod(work, 0o755)
    env = {**os.environ, "PARQTEL_BIND": f"127.0.0.1:{http}", "PARQTEL_DATA_DIR": str(work / "data"),
           "PARQTEL__SERVER__GRPC_BIND_ADDRESS": f"127.0.0.1:{grpc}", "RUST_LOG": "warn"}
    log = open(work / "server.log", "ab")
    server = subprocess.Popen([args.bin, "serve"], env=env, stdout=log, stderr=log)
    name = f"parqtel-collector-{os.getpid()}"
    try:
        for _ in range(300):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{http}/health", timeout=1).close()
                break
            except OSError:
                time.sleep(0.1)
        subprocess.run(
            ["docker", "run", "-d", "--name", name, "--add-host=host.docker.internal:host-gateway",
             "-p", f"127.0.0.1:{in_grpc}:4318", "-p", f"127.0.0.1:{in_http}:4319",
             "-v", f"{work / 'collector.yaml'}:/etc/otelcol/config.yaml:ro", IMAGE],
            check=True, stdout=subprocess.DEVNULL)
        ts = (int(time.time()) - 5) * h.NS
        for path, port in (("grpc", in_grpc), ("http", in_http)):
            for endpoint, payload in payloads(path, ts).items():
                post(port, endpoint, payload)
        client = h.Client(f"http://127.0.0.1:{http}", None)
        # The Collector batches and retries, so give delivery time.
        window = {"start": ts // h.NS - 600, "end": ts // h.NS + 5, "query": "round"}
        deadline = time.time() + 30
        while time.time() < deadline:
            if len(client.get("/api/v1/logs", window)[0]["data"]["logs"]) >= 2:
                break
            time.sleep(0.5)
        time.sleep(2)
        failed = verify(client, ts)
        if failed:
            print(subprocess.run(["docker", "logs", "--tail", "20", name],
                                 capture_output=True, text=True).stderr)
    finally:
        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, check=False)
        server.terminate()
        server.wait()
    if failed:
        print(f"data kept in {work}")
        return 1
    shutil.rmtree(work)
    print("collector round trip passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
