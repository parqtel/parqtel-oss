#!/usr/bin/env python3
"""Opt-in performance run against a real S3 bucket, within a budget you approve.

Without --live it prints the plan and does no I/O at all. With --live, Parqtel
talks to a local proxy with dummy keys; the proxy alone holds the real
credentials, signs every request, counts it (retries included) and refuses any
that would pass a cap. It deletes only what is under this run's own prefix,
which it first checks is empty; that cleanup is allowed even once a cap is
reached, out of requests held back for it.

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
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as h  # noqa: E402

BLOCK_ROWS = 10_000
# Listings held back for cleanup, on top of one delete per object and upload.
CLEANUP_LISTS = 4
# What the proxy forwards. Anything else (ACLs, object lock, storage classes,
# tagging...) could change permissions, cost or whether cleanup can delete.
QUERY_PARAMS = {"list-type", "prefix", "max-keys", "continuation-token", "start-after", "delimiter",
                "encoding-type", "fetch-owner", "delete", "uploads", "uploadId", "partNumber", "x-id"}
HEADERS = {"content-type", "content-md5", "if-match", "if-none-match", "if-modified-since",
           "if-unmodified-since", "range", "user-agent", "x-amz-copy-source",
           "x-amz-copy-source-range", "x-amz-sdk-checksum-algorithm"}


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


def xml_items(body, item, field):
    """The `field` of each `item` element of an S3 XML document. Parsed, not
    matched: a key the parser misses is a key that goes unchecked."""
    if b"<!DOCTYPE" in body or b"<!ENTITY" in body:
        raise ValueError("DTD in S3 XML")
    local = lambda e: e.tag.rsplit("}", 1)[-1]
    found = []
    for element in ET.fromstring(body):
        if local(element) != item:
            continue
        values = [c for c in element if local(c) == field]
        # A second value, or markup inside one, could be read differently by S3.
        if len(values) > 1 or any(len(v) for v in values):
            raise ValueError(f"ambiguous {field} in S3 XML")
        found.append(values[0].text or "" if values else "")
    return found


def batch_keys(body):
    """The keys a DeleteObjects request names; none when it cannot be read."""
    try:
        root = ET.fromstring(body)
        names = [e.tag.rsplit("}", 1)[-1] for e in [root, *root]]
        if names[0] != "Delete" or set(names[1:]) - {"Object", "Quiet"}:
            return []
        return xml_items(body, "Object", "Key")
    except (ValueError, ET.ParseError):
        return []


def allowed(bucket, run, method, target, headers, body):
    """Whether a request reaches nothing outside `run` in `bucket`."""
    path, _, query = target.partition("?")
    pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
    params = dict(pairs)
    # A repeated parameter could be read differently by S3.
    if len(pairs) != len(params) or set(params) - QUERY_PARAMS:
        return False
    source = urllib.parse.unquote(headers.get("x-amz-copy-source") or "").lstrip("/")
    dotted = lambda p: {".", ".."} & set(p.split("/"))
    if source and (dotted(source) or not source.startswith(f"{bucket}/{run}")):
        return False
    if path.rstrip("/") == f"/{bucket}":
        if method == "POST" and set(params) == {"delete"}:
            keys = batch_keys(body)
            return bool(keys) and all(k.startswith(run) for k in keys)
        return method == "GET" and "delete" not in params and params.get("prefix", "").startswith(run)
    key = urllib.parse.unquote(path)
    return "delete" not in params and not dotted(key) and key.startswith(f"/{bucket}/{run}")


def self_check():
    """Runs on every start: the prefix guard must hold before any credential is read."""
    def delete(body):
        return allowed("b", "p/run-1/", "POST", "/b?delete", {}, body)
    ok = b"<Object><Key>p/run-1/x</Key></Object>"
    assert delete(b"<Delete>" + ok + b"</Delete>")
    for other in (b"<Key >other</Key>", b"<Key><![CDATA[other]]></Key>", b"<Key>ot<!---->her</Key>",
                  b"<Key>&#111;ther</Key>", b""):
        assert not delete(b"<Delete>" + ok + b"<Object>" + other + b"</Object></Delete>"), other
    for twice in (b"<Key>p/run-1/x</Key><Key>other</Key>", b"<Key>p/run-1/<x/>other</Key>"):
        assert not delete(b"<Delete><Object>" + twice + b"</Object></Delete>"), twice
    assert not allowed("b", "p/run-1/", "GET", "/b?list-type=2&prefix=p/&prefix=p/run-1/", {}, b"")
    assert not allowed("b", "p/run-1/", "DELETE", "/b/p/run-1/..", {}, b"")
    assert not allowed("b", "p/run-1/", "PUT", "/b/p/run-1/y", {"x-amz-copy-source": "b/p/run-1/../../z"}, b"")
    assert not allowed("b", "p/run-1/", "PUT", "/b/p/run-1/x?acl", {}, b"")
    assert not allowed("b", "p/run-1/", "PUT", "/b/p/run-1/../../prod", {}, b"")
    assert not allowed("b", "p/run-1/", "GET", "/b?list-type=2&prefix=p/", {}, b"")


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
            if left.total_seconds() < (minutes + 15) * 60:
                sys.exit("credentials expire within --max-minutes plus 15 for cleanup; renew them first")
        return {"key": c["AccessKeyId"], "secret": c["SecretAccessKey"], "token": c.get("SessionToken")}
    if not os.environ.get("AWS_ACCESS_KEY_ID") or not os.environ.get("AWS_SECRET_ACCESS_KEY"):
        sys.exit("no credentials: pass --profile or set the AWS_* variables; the live run stays pending")
    return {"key": os.environ["AWS_ACCESS_KEY_ID"], "secret": os.environ["AWS_SECRET_ACCESS_KEY"],
            "token": os.environ.get("AWS_SESSION_TOKEN")}


class Budget:
    """Every request is admitted here before it is sent, and what it may leave
    in the bucket is noted before it can."""

    def __init__(self, args):
        self.args = args
        self.lock = threading.Lock()
        self.deadline = time.time() + args.max_minutes * 60
        # S3 bills a LIST like a PUT.
        self.requests = {"put_list": 0, "get": 0, "delete": 0}
        self.up = self.down = 0
        self.objects, self.uploads = {}, {}
        self.refused = None
        # Set on the thread doing cleanup only, so that no proxied request
        # still in flight gets its exemption.
        self.thread = threading.local()
        self.pending = 0

    @property
    def cleaning(self):
        return getattr(self.thread, "cleaning", False)

    def reserve(self, extra=0):
        """Requests cleanup needs: a delete for each object and upload, and
        listings, a page per thousand of them, before and after."""
        held = len(self.objects) + len(self.uploads) + self.pending + extra
        return held + CLEANUP_LISTS * (1 + held // 1000)

    def usd(self, down=0, put_list=0, get=0):
        a = self.args
        return ((self.requests["put_list"] + put_list) * a.usd_per_1k_writes / 1000
                + (self.requests["get"] + get) * a.usd_per_1k_reads / 1000
                + (self.down + down) * a.usd_per_gb_out / 1e9)

    def refuse(self, why):
        self.refused = self.refused or why
        return why

    def admit(self, kind, up=0, writes=None, starts_upload=False):
        """Counts one request, or says which cap it would pass. Cleanup is held
        to the request cap alone, so that what was written can be removed."""
        with self.lock:
            if not self.cleaning:
                new = starts_upload + (writes is not None and writes not in self.objects)
                held = self.reserve(new)
                if sum(self.requests.values()) + 1 + held > self.args.max_requests:
                    return self.refuse("requests")
                if self.up + self.down + up > self.args.max_gb * 1e9:
                    return self.refuse("bytes")
                if self.usd(put_list=(kind == "put_list") + CLEANUP_LISTS, get=kind == "get") > self.args.max_usd:
                    return self.refuse("spend")
                if time.time() > self.deadline:
                    return self.refuse("duration")
            elif sum(self.requests.values()) >= self.args.max_requests:
                return self.refuse("requests")
            self.requests[kind] += 1
            self.up += up
            self.pending += starts_upload
            if writes is not None:
                self.objects.setdefault(writes, up)
            return None

    def room(self):
        """Response bytes the byte cap still allows."""
        with self.lock:
            return max(0, int(self.args.max_gb * 1e9) - self.up - self.down)

    def receive(self, length):
        """Claims a response's bytes before they are read."""
        with self.lock:
            if not self.cleaning:
                if self.up + self.down + length > self.args.max_gb * 1e9:
                    return self.refuse("bytes")
                if self.usd(down=length) > self.args.max_usd:
                    return self.refuse("spend")
            self.down += length
            return None

    def snapshot(self):
        with self.lock:
            return {**{f"{k}_requests": v for k, v in self.requests.items()},
                    "bytes_up": self.up, "bytes_down": self.down, "usd_estimate": round(self.usd(), 4)}


def denied(why):
    return 403, {}, f"<Error><Code>AccessDenied</Code><Message>{why}</Message></Error>".encode()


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
        params = dict(urllib.parse.parse_qsl(query, keep_blank_values=True))
        key = urllib.parse.unquote(path.split("/", 2)[2]) if path.count("/") > 1 else ""
        kind = ("delete" if method == "DELETE" else
                "get" if method == "HEAD" or (method == "GET" and key) else "put_list")
        stores = (method == "PUT" and "partNumber" not in params) or (method == "POST" and "uploadId" in params)
        starts = method == "POST" and "uploads" in params
        over = self.budget.admit(kind, up=len(body), writes=key if stores and key else None,
                                 starts_upload=starts)
        if over:
            return denied(f"{over} budget")
        headers = {k.lower(): v for k, v in (headers or {}).items() if k.lower() in HEADERS
                   or k.lower().startswith("x-amz-checksum-")}
        headers["host"] = self.host
        if self.args.expected_owner:
            headers["x-amz-expected-bucket-owner"] = self.args.expected_owner
        headers = sign(method, path, query, headers, body, self.creds, self.args.region,
                       datetime.datetime.now(datetime.timezone.utc))
        headers["content-length"] = str(len(body))
        try:
            status, got, data = self.send(method, target, headers, body)
            if status is None:
                return denied(f"{data} budget")
            self.record(method, params, key, status, body, data)
            return status, got, data
        finally:
            if starts:
                with self.budget.lock:
                    self.budget.pending -= 1

    def send(self, method, target, headers, body):
        """One signed request. Status `None` when the response passes a cap."""
        conn = (http.client.HTTPSConnection if self.tls else http.client.HTTPConnection)(self.host, timeout=60)
        try:
            conn.request(method, target, body=body, headers=headers)
            response = conn.getresponse()
            got = dict(response.getheaders())
            declared = response.getheader("content-length")
            if method == "HEAD":
                data = response.read()
            elif declared is not None:
                over = self.budget.receive(int(declared))
                if over:
                    return None, {}, over
                data = response.read()
            else:
                data = response.read() if self.budget.cleaning else response.read(self.budget.room() + 1)
                over = self.budget.receive(len(data))
                if over:
                    return None, {}, over
            return response.status, got, data
        finally:
            conn.close()

    def record(self, method, params, key, status, body, data):
        """Keeps the ledger of uploads and removes what is gone."""
        if not 200 <= status < 300:
            return
        with self.budget.lock:
            objects, uploads = self.budget.objects, self.budget.uploads
            if method == "POST" and "uploads" in params:
                found = re.search(rb"<UploadId>([^<]+)</UploadId>", data)
                if found:
                    uploads[found[1].decode()] = key
            elif method == "POST" and "uploadId" in params and b"<Error>" not in data:
                uploads.pop(params["uploadId"], None)
            elif method == "POST" and "delete" in params:
                try:
                    failed = set(xml_items(data, "Error", "Key"))
                except (ValueError, ET.ParseError):
                    return
                for gone in set(batch_keys(body)) - failed:
                    objects.pop(gone, None)
            elif method == "DELETE":
                if "uploadId" in params:
                    uploads.pop(params["uploadId"], None)
                else:
                    objects.pop(key, None)

    def path(self, key="", **params):
        path = f"/{self.args.bucket}" + (f"/{urllib.parse.quote(key)}" if key else "")
        return path + (f"?{urllib.parse.urlencode(params)}" if params else "")

    def listed(self, item, **params):
        """(key, upload id) of everything a listing of the run prefix names."""
        found, more = [], {}
        while True:
            status, _, data = self.request("GET", self.path(**params, **more, prefix=self.run + "/"))
            if status != 200:
                raise SystemExit(f"listing the run prefix returned {status}")
            ids = xml_items(data, item, "UploadId")
            found += zip(xml_items(data, item, "Key"), ids)
            root = ET.fromstring(data)
            text = {c.tag.rsplit("}", 1)[-1]: c.text or "" for c in root}
            if text.get("IsTruncated") != "true":
                return found
            more = ({"continuation-token": text["NextContinuationToken"]} if "list-type" in params else
                    {"key-marker": text["NextKeyMarker"], "upload-id-marker": text["NextUploadIdMarker"]})

    def cleanup(self):
        """Removes everything under the run prefix: the ledger, and whatever a
        listing shows that a lost response kept out of it. Returns what is left."""
        self.budget.thread.cleaning = True
        uploads = {(key, upload) for upload, key in self.budget.uploads.items()}
        keys = set(self.budget.objects)
        try:
            uploads |= set(self.listed("Upload", uploads=""))
            keys |= {k for k, _ in self.listed("Contents", **{"list-type": 2})}
        except (SystemExit, ValueError, KeyError, OSError, ET.ParseError) as error:
            print(f"listing failed: {error}", file=sys.stderr)
        for key, upload in sorted(uploads):
            if key.startswith(self.run + "/"):
                self.request("DELETE", self.path(key, uploadId=upload))
        for key in sorted(keys):
            if key.startswith(self.run + "/"):
                self.request("DELETE", self.path(key))
        try:
            return ([k for k, _ in self.listed("Contents", **{"list-type": 2})],
                    len(self.listed("Upload", uploads="")))
        except (SystemExit, ValueError, KeyError, OSError, ET.ParseError) as error:
            print(f"listing failed: {error}", file=sys.stderr)
            return sorted(self.budget.objects), len(self.budget.uploads)


def proxy(bucket, token):
    """Serves only the process given `token`, and only the run prefix."""
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def forward(self):
            headers = {k.lower(): v for k, v in self.headers.items()}
            if f"Credential={token}/" not in headers.get("authorization", "") or "transfer-encoding" in headers:
                status, headers, data = denied("not this run's server")
                self.close_connection = True
            else:
                body = self.rfile.read(int(headers.get("content-length") or 0))
                if allowed(bucket.args.bucket, bucket.run + "/", self.command, self.path, headers, body):
                    status, headers, data = bucket.request(self.command, self.path, headers, body)
                else:
                    with bucket.budget.lock:
                        bucket.budget.refuse("prefix")
                    status, headers, data = denied("outside the run prefix")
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

    Handler.timeout = 30
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = False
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

    token = secrets.token_hex(16)
    server = proxy(bucket, token)
    for name in [n for n in os.environ if n.startswith("AWS_") or n.startswith("PARQTEL")]:
        del os.environ[name]
    os.environ.update({
        "AWS_ACCESS_KEY_ID": token, "AWS_SECRET_ACCESS_KEY": "proxy",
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
        try:
            process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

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
        # Waits for requests already being forwarded.
        server.server_close()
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
    parser.add_argument("--expected-owner", help="account id the bucket must belong to")
    parser.add_argument("--allow-versioned", action="store_true",
                        help="run although deleted objects stay as versions (the caps do not count them)")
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
    self_check()
    if not re.fullmatch(r"[a-z0-9-]+", args.region):
        parser.error("--region is not a region name")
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
    if bucket.listed("Contents", **{"list-type": 2}):
        sys.exit("destination not verified: the run prefix is not empty")
    status, _, versioning = bucket.request("GET", bucket.path(versioning=""))
    versioned = b"<Status>Enabled</Status>" in versioning if status == 200 else "unknown"
    if versioned is not False and not args.allow_versioned:
        sys.exit(f"bucket versioning is {'on' if versioned is True else 'unknown'}; pass --allow-versioned to run")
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
    return 1 if left or uploads else code


if __name__ == "__main__":
    sys.exit(main())
