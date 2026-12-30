#!/usr/bin/env python3
"""Opt-in performance run against a real S3 bucket, within a budget you approve.

Without --live it prints the plan and does no I/O at all. With --live, Parqtel
talks to a local proxy with dummy keys; the proxy alone holds the real
credentials, signs every request, counts it (retries included) and refuses any
that would pass a cap. It deletes only what this run wrote.

    scripts/bench/live_s3.py --bucket my-test-bucket --region eu-west-1 \\
        --prefix parqtel-perf --profile perf --max-requests 5000 \\
        --max-gb 2 --max-minutes 20 --max-usd 1 --bin target/release/parqtel --live

Credentials come from `aws configure export-credentials --profile P` (which
covers SSO and role profiles), or from the AWS_* environment variables. A custom
--endpoint also needs --authorize-endpoint with the same value. Against a local
MinIO:

    AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \\
        scripts/bench/live_s3.py --endpoint http://127.0.0.1:9000 \\
        --authorize-endpoint http://127.0.0.1:9000 --bucket parqtel ... --live
"""
import argparse
import datetime
import hashlib
import hmac
import html
import http.client
import http.server
import json
import os
import re
import secrets
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as h  # noqa: E402

BLOCK_ROWS = 10_000


def sign(method, path, query, headers, body, creds, region, now):
    """AWS Signature V4 headers for an S3 request whose path is already encoded."""
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    out = dict(headers)
    out["x-amz-date"] = stamp
    out["x-amz-content-sha256"] = hashlib.sha256(body).hexdigest()
    if creds.get("token"):
        out["x-amz-security-token"] = creds["token"]
    signed = sorted(k for k in out if k == "host" or k.startswith("x-amz-"))
    quote = lambda s: urllib.parse.quote(s, safe="-_.~")
    pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
    canonical = "\n".join([
        method, path,
        "&".join(f"{quote(k)}={quote(v)}" for k, v in sorted(pairs)),
        "".join(f"{k}:{' '.join(out[k].split())}\n" for k in signed),
        ";".join(signed), out["x-amz-content-sha256"],
    ])
    scope = f"{day}/{region}/s3/aws4_request"
    text = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + creds["secret"]).encode()
    for part in (day, region, "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    out["authorization"] = (f"AWS4-HMAC-SHA256 Credential={creds['key']}/{scope}, "
                            f"SignedHeaders={';'.join(signed)}, Signature={signature}")
    return out


def batch_keys(body):
    """The keys a DeleteObjects request names."""
    return [html.unescape(k.decode()) for k in re.findall(rb"<Key>([^<]*)</Key>", body)]


def credentials(profile, minutes):
    if profile:
        out = subprocess.run(["aws", "configure", "export-credentials", "--profile", profile,
                              "--format", "process"], capture_output=True, text=True)
        if out.returncode:
            sys.exit(f"could not resolve credentials for profile {profile!r}")
        c = json.loads(out.stdout)
        expiry = c.get("Expiration")
        if expiry:
            left = datetime.datetime.fromisoformat(expiry.replace("Z", "+00:00")) - datetime.datetime.now(datetime.timezone.utc)
            if left.total_seconds() < minutes * 60:
                sys.exit("credentials expire before --max-minutes; renew them first")
        return {"key": c["AccessKeyId"], "secret": c["SecretAccessKey"], "token": c.get("SessionToken")}
    if not os.environ.get("AWS_ACCESS_KEY_ID") or not os.environ.get("AWS_SECRET_ACCESS_KEY"):
        sys.exit("no credentials: pass --profile or set the AWS_* variables; the live run stays pending")
    return {"key": os.environ["AWS_ACCESS_KEY_ID"], "secret": os.environ["AWS_SECRET_ACCESS_KEY"],
            "token": os.environ.get("AWS_SESSION_TOKEN")}


class Budget:
    """Every request is admitted here before it is sent."""

    def __init__(self, args):
        self.args = args
        self.lock = threading.Lock()
        self.deadline = time.time() + args.max_minutes * 60
        self.requests = {"write": 0, "read": 0, "delete": 0}
        self.up = self.down = 0
        self.objects, self.uploads = {}, {}
        self.refused = None
        self.cleaning = False

    def usd(self, up=0, down=0, writes=0, reads=0):
        a = self.args
        return ((self.requests["write"] + writes) * a.usd_per_1k_writes / 1000
                + (self.requests["read"] + reads) * a.usd_per_1k_reads / 1000
                + (self.down + down) * a.usd_per_gb_out / 1e9)

    def admit(self, kind, up=0, down=0):
        """Counts one request, or says which cap it would pass."""
        with self.lock:
            # Keep enough requests and time back to delete what was written.
            reserve = 0 if self.cleaning else len(self.objects) + len(self.uploads) + 2
            total = sum(self.requests.values())
            over = None
            if total + 1 + reserve > self.args.max_requests:
                over = "requests"
            elif self.up + self.down + up + down > self.args.max_gb * 1e9:
                over = "bytes"
            elif self.usd(down=down, writes=kind == "write", reads=kind == "read") > self.args.max_usd:
                over = "spend"
            elif not self.cleaning and time.time() > self.deadline:
                over = "duration"
            if over:
                self.refused = self.refused or over
                return over
            self.requests[kind] += 1
            self.up += up
            self.down += down
            return None

    def snapshot(self):
        with self.lock:
            return {**{f"{k}_requests": v for k, v in self.requests.items()},
                    "bytes_up": self.up, "bytes_down": self.down, "usd_estimate": round(self.usd(), 4)}


class Bucket:
    """Signed requests to the real endpoint, each one admitted by the budget."""

    def __init__(self, args, creds, budget):
        url = urllib.parse.urlsplit(args.endpoint or f"https://s3.{args.region}.amazonaws.com")
        self.tls, self.host = url.scheme == "https", url.netloc
        self.args, self.creds, self.budget = args, creds, budget
        self.run = f"{args.prefix.strip('/')}/run-{secrets.token_hex(4)}"

    def request(self, method, target, headers=None, body=b""):
        """Returns (status, headers, body); 403 without sending when over budget."""
        path, _, query = target.partition("?")
        kind = {"GET": "read", "HEAD": "read", "DELETE": "delete"}.get(method, "write")
        over = self.budget.admit(kind, up=len(body))
        if over:
            return 403, {}, f"<Error><Code>AccessDenied</Code><Message>{over} budget</Message></Error>".encode()
        headers = {k.lower(): v for k, v in (headers or {}).items()}
        for name in ("authorization", "host", "content-length", "connection", "expect", "accept-encoding",
                     "x-amz-date", "x-amz-content-sha256", "x-amz-security-token"):
            headers.pop(name, None)
        headers["host"] = self.host
        headers = sign(method, path, query, headers, body, self.creds, self.args.region,
                       datetime.datetime.now(datetime.timezone.utc))
        headers["content-length"] = str(len(body))
        conn = (http.client.HTTPSConnection if self.tls else http.client.HTTPConnection)(self.host, timeout=60)
        try:
            conn.request(method, target, body=body, headers=headers)
            response = conn.getresponse()
            got = dict(response.getheaders())
            length = 0 if method == "HEAD" else int(response.getheader("content-length") or 0)
            with self.budget.lock:
                over = self.budget.up + self.budget.down + length > self.args.max_gb * 1e9
                if over:
                    self.budget.refused = self.budget.refused or "bytes"
            if over:
                return 403, {}, b"<Error><Code>AccessDenied</Code><Message>bytes budget</Message></Error>"
            data = response.read()
            with self.budget.lock:
                self.budget.down += len(data)
        finally:
            conn.close()
        self.record(method, path, query, response.status, body, data)
        return response.status, got, data

    def record(self, method, path, query, status, body, data):
        """The ledger of what this run put in the bucket."""
        key = urllib.parse.unquote(path.split("/", 2)[2]) if path.count("/") > 1 else ""
        params = dict(urllib.parse.parse_qsl(query, keep_blank_values=True))
        ok = 200 <= status < 300
        objects, uploads = self.budget.objects, self.budget.uploads
        with self.budget.lock:
            if method == "POST" and "uploads" in params:
                found = re.search(rb"<UploadId>([^<]+)</UploadId>", data)
                if found:
                    uploads[found[1].decode()] = [key, 0]
            elif method == "PUT" and ok and "partNumber" in params:
                uploads.setdefault(params["uploadId"], [key, 0])[1] += len(body)
            elif method == "POST" and ok and "delete" in params:
                failed = {html.unescape(k.decode()) for k in re.findall(rb"<Error><Key>([^<]*)</Key>", data)}
                for gone in set(batch_keys(body)) - failed:
                    objects.pop(gone, None)
            elif method == "PUT" and ok and key:
                objects[key] = len(body)
            elif method == "POST" and ok and "uploadId" in params:
                objects[key] = uploads.pop(params["uploadId"], [key, 0])[1]
            elif method == "DELETE" and ok:
                if "uploadId" in params:
                    uploads.pop(params["uploadId"], None)
                else:
                    objects.pop(key, None)

    def path(self, key="", **params):
        path = f"/{self.args.bucket}" + (f"/{urllib.parse.quote(key)}" if key else "")
        return path + (f"?{urllib.parse.urlencode(params)}" if params else "")

    def cleanup(self):
        """Removes the objects and unfinished uploads in the ledger, nothing else."""
        self.budget.cleaning = True
        for upload, (key, _) in list(self.budget.uploads.items()):
            self.request("DELETE", self.path(key, uploadId=upload))
        for key in list(self.budget.objects):
            if key.startswith(self.run + "/"):
                self.request("DELETE", self.path(key))
        return sorted(self.budget.objects), len(self.budget.uploads)


def proxy(bucket):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def forward(self):
            body = self.rfile.read(int(self.headers.get("content-length") or 0))
            # Only this run's prefix in this bucket, listing included.
            path, _, query = self.path.partition("?")
            params = dict(urllib.parse.parse_qsl(query, keep_blank_values=True))
            run = bucket.run + "/"
            if path.rstrip("/") != f"/{bucket.args.bucket}":
                inside = urllib.parse.unquote(path).startswith(f"/{bucket.args.bucket}/{run}")
            elif self.command == "POST" and "delete" in params:
                keys = batch_keys(body)
                inside = bool(keys) and all(k.startswith(run) for k in keys)
            else:
                inside = self.command == "GET" and params.get("prefix", "").startswith(bucket.run)
            # A server-side copy reads a second key.
            source = urllib.parse.unquote(self.headers.get("x-amz-copy-source") or "").lstrip("/")
            if inside and (not source or source.startswith(f"{bucket.args.bucket}/{run}")):
                status, headers, data = bucket.request(self.command, self.path, dict(self.headers), body)
            else:
                bucket.budget.refused = bucket.budget.refused or "prefix"
                status, headers, data = 403, {}, b"<Error><Code>AccessDenied</Code></Error>"
            self.send_response(status)
            for name, value in headers.items():
                if name.lower() not in ("content-length", "connection", "transfer-encoding", "server", "date"):
                    self.send_header(name, value)
            length = headers.get("Content-Length") if self.command == "HEAD" else len(data)
            self.send_header("content-length", str(length or 0))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(data)

        do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = forward

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def timed(client, expected, base_ns, count):
    # Some records are late: they predate the base.
    window = {"start": f"{expected.min_ts / h.NS - 1:.6f}", "end": f"{expected.max_ts / h.NS + 1:.6f}"}
    out = {}
    for name, params in {"count_all": {"query": "handled", "order": "score", "limit": 10},
                         "newest_errors": {"query": "severity>=ERROR", "limit": 100},
                         "one_record": {"query": expected.queries["one_record"][0], "limit": 10}}.items():
        times = []
        for _ in range(3):
            body, ms, _ = client.get("/api/v1/logs", {**params, **window})
            times.append(ms)
        if body.get("warnings"):
            raise SystemExit(f"FAIL {name}: {body['warnings']}")
        if name == "count_all" and body["data"]["total_matched"] != count:
            raise SystemExit(f"FAIL count: {body['data']['total_matched']} of {count} records")
        out[name] = {"first_ms": round(times[0], 1), "warm_ms": round(statistics.median(times[1:]), 1)}
    return out


def workload(args, bucket, report):
    """Probe, ingest with compaction, then read warm and from an empty node."""
    key, data = f"{bucket.run}/probe", secrets.token_bytes(4096)
    status, _, _ = bucket.request("PUT", bucket.path(key), body=data)
    status2, _, read = bucket.request("GET", bucket.path(key))
    if status != 200 or status2 != 200 or hashlib.sha256(read).digest() != hashlib.sha256(data).digest():
        raise SystemExit(f"FAIL probe: put {status}, get {status2}")
    bucket.request("DELETE", bucket.path(key))
    report["probe"] = "ok"

    server = proxy(bucket)
    for name in [n for n in os.environ if n.startswith("AWS_") or n.startswith("PARQTEL")]:
        del os.environ[name]
    os.environ.update({
        "AWS_ACCESS_KEY_ID": "proxy", "AWS_SECRET_ACCESS_KEY": "proxy",
        "PARQTEL__OBJECT_STORE__ENABLED": "true",
        "PARQTEL__OBJECT_STORE__ENDPOINT": f"http://127.0.0.1:{server.server_port}",
        "PARQTEL__OBJECT_STORE__BUCKET": args.bucket,
        "PARQTEL__OBJECT_STORE__REGION": args.region,
        "PARQTEL__OBJECT_STORE__PREFIX": bucket.run,
        "PARQTEL__LOGS__MAX_ROWS_PER_BLOCK": str(BLOCK_ROWS),
        "PARQTEL__LOGS__ROW_GROUP_SIZE": str(BLOCK_ROWS),
        "PARQTEL__LOGS__COMPACTION_INTERVAL_SECS": "5",
    })
    root = tempfile.mkdtemp(prefix="parqtel-s3-")
    process = None
    done = False

    def start(name):
        nonlocal process
        data_dir = os.path.join(root, name)
        os.makedirs(data_dir)
        port = h.free_port()
        process = h.start_server(args.bin, data_dir, port)
        return h.Client(f"http://127.0.0.1:{port}", None)

    def stop():
        process.terminate()
        process.wait(timeout=60)

    def within_budget():
        if bucket.budget.refused:
            raise SystemExit(f"STOPPED: the {bucket.budget.refused} cap was reached")

    try:
        client = start("writer")
        base_ns = (int(time.time()) - 600) * h.NS
        expected = h.Expected(1, args.records, base_ns)
        started = time.time()
        for first in range(0, args.records, h.BATCH):
            records = [h.log_record(1, i, base_ns) for i in range(first, min(first + h.BATCH, args.records))]
            client.post("/v1/logs", h.log_payload(records))
            for record in records:
                expected.add(record)
            within_budget()
        seconds = time.time() - started
        # Let flushes and compaction reach the bucket.
        settled, seen = 0, None
        while settled < 3:
            time.sleep(5)
            within_budget()
            now = dict(bucket.budget.objects)
            settled, seen = (settled + 1 if now == seen else 0), now
        report["ingest"] = {"records": args.records, "seconds": round(seconds, 1),
                            **bucket.budget.snapshot()}
        report["objects"] = {"count": len(seen), "bytes": sum(seen.values())}
        report["warm"] = timed(client, expected, base_ns, args.records)
        stop()
        before = bucket.budget.snapshot()
        client = start("cold")
        time.sleep(10)
        report["cold"] = timed(client, expected, base_ns, args.records)
        after = bucket.budget.snapshot()
        report["cold"]["requests_and_bytes"] = {k: round(after[k] - before[k], 4) for k in after}
        within_budget()
        done = True
    except Exception:
        within_budget()
        raise
    finally:
        if process and process.poll() is None:
            stop()
        server.shutdown()
        if done:
            shutil.rmtree(root, ignore_errors=True)
        else:
            print(f"server logs kept in {root}", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bucket", required=True, help="a dedicated test bucket")
    parser.add_argument("--region", required=True)
    parser.add_argument("--prefix", required=True, help="an isolated prefix; each run adds its own under it")
    parser.add_argument("--endpoint")
    parser.add_argument("--authorize-endpoint", help="must repeat --endpoint: credentials are sent there")
    parser.add_argument("--profile")
    parser.add_argument("--max-requests", type=int, required=True)
    parser.add_argument("--max-gb", type=float, required=True, help="bytes sent plus received")
    parser.add_argument("--max-minutes", type=float, required=True)
    parser.add_argument("--max-usd", type=float, required=True)
    # S3 Standard list prices at the time of writing; override for your region.
    parser.add_argument("--usd-per-1k-writes", type=float, default=0.005)
    parser.add_argument("--usd-per-1k-reads", type=float, default=0.0004)
    parser.add_argument("--usd-per-gb-out", type=float, default=0.09)
    parser.add_argument("--records", type=int, default=100_000, help="log records to ingest")
    parser.add_argument("--bin", default="target/release/parqtel")
    parser.add_argument("--live", action="store_true", help="do the I/O; without it, only the plan")
    args = parser.parse_args()
    if args.endpoint and args.authorize_endpoint != args.endpoint:
        parser.error("--endpoint needs --authorize-endpoint with the same value")
    if not args.prefix.strip("/"):
        parser.error("--prefix must name a prefix, not the whole bucket")
    plan = {
        "endpoint": args.endpoint or f"https://s3.{args.region}.amazonaws.com",
        "bucket": args.bucket, "prefix": args.prefix.strip("/") + "/run-<random>/",
        "credentials": f"profile {args.profile}" if args.profile else "AWS_* environment",
        "caps": {"requests": args.max_requests, "gb": args.max_gb, "minutes": args.max_minutes,
                 "usd": args.max_usd},
        "steps": ["check the run prefix is empty", "4 KiB write/read/checksum probe",
                  f"ingest {args.records} logs with compaction", "warm reads",
                  "cold reads from an empty node", "delete what this run wrote"],
    }
    print(json.dumps(plan, indent=2))
    if not args.live:
        print("dry run: nothing was sent. Add --live to run.")
        return 0

    creds = credentials(args.profile, args.max_minutes)
    args.bin = os.path.abspath(args.bin)
    budget = Budget(args)
    bucket = Bucket(args, creds, budget)
    status, _, listing = bucket.request(
        "GET", bucket.path(**{"list-type": 2, "prefix": bucket.run, "max-keys": 1}))
    if status != 200 or b"<Key>" in listing:
        sys.exit(f"destination not verified: listing the run prefix returned {status}")
    status, _, versioning = bucket.request("GET", bucket.path(versioning=""))
    versioned = b"<Status>Enabled</Status>" in versioning if status == 200 else "unknown"
    report = {"run_prefix": bucket.run, "bucket_versioning": versioned}
    code = 1
    try:
        workload(args, bucket, report)
        code = 0
    except SystemExit as stopped:
        report["error"] = str(stopped)
    finally:
        left, uploads = bucket.cleanup()
        report["retained"] = {"objects": left, "uploads": uploads}
        if versioned is not False:
            report["retained"]["note"] = "on a versioned bucket, deleted objects remain as versions"
        report["total"] = budget.snapshot()
        print(json.dumps(report, indent=2))
    return code if not report["retained"]["objects"] else 1


if __name__ == "__main__":
    sys.exit(main())
