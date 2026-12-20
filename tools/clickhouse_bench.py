"""Replay a cloud load-test fixture into BreakTest DB and, optionally, ClickHouse.

Create the fixture first:

    cargo run --release --example loadtest_fixture -- FIXTURE 1800 10000 4 10

Then compare:

    python3 tools/clickhouse_bench.py FIXTURE --breaktest target/release/breaktest-db \
        [--clickhouse /path/to/clickhouse] [--json out.json]

Each generator replays its one-second native batches on its own keep-alive
connection as fast as the store accepts them. ClickHouse receives the same rows
as zstd RowBinary inserts of CH_CHUNK seconds per generator. A sampler records
process CPU time and peak RSS. While ingestion runs, a dashboard thread issues
the cloud UI's live queries over the latest five minutes. After sealing (BT) or
final merges (CH) the full dashboard suite runs over whole-run and ten-minute
windows. Repeated queries vary their window so that neither result cache answers.
"""

import argparse
import contextlib
import http.client
import json
import os
from pathlib import Path
import random
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from benchmark_profile import benchmark_profile  # noqa: E402

ADMIN = secrets.token_hex(24)
NATIVE = "application/x-breaktest-binary-v1"
S = 1_000_000


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Client:
    """One persistent HTTP/1.1 connection."""

    def __init__(self, port, timeout=600):
        self.port, self.timeout, self.conn = port, timeout, None

    def request(self, path, body=b"", headers=None, method="POST"):
        for attempt in range(3):
            if self.conn is None:
                self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=self.timeout)
            try:
                self.conn.request(method, path, body, headers or {})
                reply = self.conn.getresponse()
                data = reply.read()
                if reply.getheader("Connection", "").lower() == "close":
                    self.conn.close()
                    self.conn = None
                return reply.status, data
            except (ConnectionError, http.client.HTTPException, OSError):
                self.conn.close()
                self.conn = None
                if attempt == 2:
                    raise
                time.sleep(0.05)


class Sampler(threading.Thread):
    """Poll CPU seconds and RSS of one process."""

    def __init__(self, pid):
        super().__init__(daemon=True)
        self.pid, self.peak_rss, self.cpu, self.rss = pid, 0, 0.0, 0
        self.stopped = threading.Event()

    def read(self):
        out = subprocess.run(["ps", "-o", "rss=,time=", "-p", str(self.pid)], capture_output=True, text=True).stdout.split()
        if len(out) != 2:
            return
        rss = int(out[0]) * 1024
        parts = [float(p) for p in out[1].replace("-", ":").split(":")]
        cpu = 0.0
        for p in parts:
            cpu = cpu * 60 + p
        self.rss, self.cpu = rss, cpu
        self.peak_rss = max(self.peak_rss, rss)

    def run(self):
        while not self.stopped.wait(0.2):
            self.read()

    def mark(self):
        self.read()
        return dict(cpu_s=round(self.cpu, 2), rss_mib=round(self.rss / 2**20, 1), peak_rss_mib=round(self.peak_rss / 2**20, 1))


def du(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            with contextlib.suppress(OSError):
                total += os.lstat(os.path.join(root, f)).st_blocks * 512
    return total


def timed(fn):
    t = time.perf_counter()
    result = fn()
    return (time.perf_counter() - t) * 1000, result


def summarize(samples):
    samples = sorted(samples)
    if not samples:
        return None
    return dict(n=len(samples), first_ms=None, p50_ms=round(statistics.median(samples), 2),
                p95_ms=round(samples[min(len(samples) - 1, int(0.95 * len(samples)))], 2),
                max_ms=round(samples[-1], 2))


# ---------------------------------------------------------------- query suites

def bt_queries(meta, a, b, width, sealed):
    """Cloud dashboard reads (breaktest-cloud backend charts/realtime/queries.rs)."""
    w = dict(start_us=a, end_us=b)
    q = {
        "rps_rt": dict(table="requests_aggregated_1s", histograms=False, correct_connect=True, bucket_us=width, **w),
        "samplers": dict(table="requests_aggregated_1s", histograms=False, correct_connect=False, bucket_us=width, **w),
        "request_stats_table": dict(table="requests_aggregated_1s", histograms=False, cumulative=True, collapse_time=True, bucket_us=1, **w),
        "sampler_percentiles": dict(table="requests_aggregated_1s", histograms=True, collapse_time=True, final_statistics=True, **w),
        "transactions": dict(table="transaction_live", histograms=False, bucket_us=width, **w),
        "transaction_stats_table": dict(table="transaction_live", histograms=False, bucket_us=0, **w),
        "virtual_users": dict(table="virtual_users_totals", bucket_us=width, **w),
        "errors_by_type": dict(table="error_groups", histograms=False, bucket_us=width, group_by="type", **w),
        "errors_by_node": dict(table="error_groups", histograms=False, bucket_us=width, group_by="node", **w),
        "errors_table": dict(table="requests_error", latest=True, limit=100, columns=[
            "time", "run_id", "location", "node_name", "transaction_name", "sampler_name", "response_code",
            "response_time", "connection_time", "url", "response_message", "id"], **w),
        "raw_scatter": dict(table="requests_raw", columns=["time", "sampler_name", "response_time"],
                            filters={"sampler_name": "T06_05 GET /checkout/api/recommendations"}, limit=20000, **w),
        "runtime_metrics": dict(table="runtime_metrics", **w),
    }
    if sealed:
        q["summary_bounds"] = dict(table="summary_bounds")
        q["pooled_timings"] = dict(table="pooled_timings")
    return q


def ch_queries(meta, a, b, width, sealed):
    off = meta["pg_epoch_unix_us"]
    win = f"time >= fromUnixTimestamp64Micro({a + off}, 'UTC') AND time < fromUnixTimestamp64Micro({b + off}, 'UTC')"
    bucket = f"toStartOfInterval(time, toIntervalMicrosecond({width}))" if width else "0"
    # BreakTest answers requests_aggregated_1s per second and label whatever
    # bucket_us says, with count/success/error, five sums and counts, min and max.
    second = "toStartOfSecond(time)"
    q = {
        "rps_rt": f"SELECT {second} t, sampler_name, transaction_name, count(), countIf(NOT success), countIf(success), "
                  f"sum(response_time), count(response_time), sum(response_latency), count(response_latency), "
                  f"sum(response_connect_time), count(response_connect_time), min(response_time), max(response_time) "
                  f"FROM requests_raw WHERE {win} GROUP BY t, sampler_name, transaction_name ORDER BY t",
        "samplers": f"SELECT {second} t, sampler_name, transaction_name, count(), countIf(NOT success), countIf(success), "
                    f"sum(response_time), count(response_time), sum(response_latency), count(response_latency), "
                    f"min(response_time), max(response_time) FROM requests_raw WHERE {win} "
                    f"GROUP BY t, sampler_name, transaction_name ORDER BY t",
        "request_stats_table": f"SELECT sampler_name, transaction_name, count(), countIf(NOT success), sum(response_time), "
                               f"min(response_time), max(response_time) FROM requests_raw WHERE {win} GROUP BY sampler_name, transaction_name",
        "sampler_percentiles": f"SELECT sampler_name, transaction_name, count(), countIf(NOT success), minIf(response_time, success), "
                               f"maxIf(response_time, success), avgIf(response_time, success), "
                               f"quantilesIf(0.5,0.75,0.9,0.95,0.99)(response_time, success) "
                               f"FROM requests_raw WHERE {win} GROUP BY sampler_name, transaction_name",
        "transactions": f"SELECT {bucket} t, transaction_name, count(), countIf(success), countIf(NOT success), "
                        f"min(response_time), max(response_time), sum(response_time) FROM transactions WHERE {win} "
                        f"GROUP BY t, transaction_name ORDER BY t",
        "transaction_stats_table": f"SELECT transaction_name, count(), countIf(success), countIf(NOT success), min(response_time), "
                                   f"max(response_time), avg(response_time), quantiles(0.5,0.9,0.95,0.99)(response_time) "
                                   f"FROM transactions WHERE {win} GROUP BY transaction_name",
        "virtual_users": f"SELECT t, sum(a), count() FROM (SELECT {bucket} t, node_name, argMax(active_threads, time) a "
                         f"FROM virtual_users WHERE {win} GROUP BY t, node_name) GROUP BY t ORDER BY t",
        "errors_by_type": f"SELECT {bucket} t, response_code, response_message, count() FROM requests_error WHERE {win} "
                          f"GROUP BY t, response_code, response_message ORDER BY t",
        "errors_by_node": f"SELECT {bucket} t, node_name, count() FROM requests_error WHERE {win} GROUP BY t, node_name ORDER BY t",
        "errors_table": f"SELECT time, run_id, location, node_name, transaction_name, sampler_name, response_code, response_time, "
                        f"connection_time, url, response_message, id FROM requests_error WHERE {win} ORDER BY time DESC LIMIT 100",
        "raw_scatter": f"SELECT time, sampler_name, response_time FROM requests_raw WHERE {win} "
                       f"AND sampler_name = 'T06_05 GET /checkout/api/recommendations' ORDER BY time LIMIT 20000",
        "runtime_metrics": f"SELECT * FROM runtime_metrics WHERE {win} ORDER BY time",
    }
    if sealed:
        q["summary_bounds"] = "SELECT count(), countIf(NOT success), min(time), max(time) FROM requests_raw"
        q["pooled_timings"] = ("SELECT (SELECT (avgIf(response_time, success), quantilesIf(0.5,0.75,0.9,0.95,0.99)(response_time, success)) FROM requests_raw), "
                               "(SELECT (avgIf(response_time, success), quantilesIf(0.5,0.75,0.9,0.95,0.99)(response_time, success)) FROM transactions)")
    return q


CH_SCHEMA = """
CREATE TABLE requests_raw (
  time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)), run_id LowCardinality(String), location LowCardinality(String),
  transaction_name LowCardinality(String), sampler_name LowCardinality(String), success Bool,
  request_size Int32 CODEC(T64, ZSTD(1)), response_size Int32 CODEC(T64, ZSTD(1)), response_code LowCardinality(String),
  response_connect_time Nullable(Int32), response_latency Int32 CODEC(T64, ZSTD(1)), response_time Int32 CODEC(T64, ZSTD(1))
) ENGINE = MergeTree ORDER BY (sampler_name, time);
CREATE TABLE requests_error (
  time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)), run_id LowCardinality(String), location LowCardinality(String),
  node_name LowCardinality(String), transaction_name LowCardinality(String), sampler_name LowCardinality(String),
  response_code LowCardinality(String), response_time Int32, connection_time Nullable(Int32), url LowCardinality(String),
  assertions LowCardinality(String), response_message LowCardinality(String), request_headers String CODEC(ZSTD(3)),
  response_headers String CODEC(ZSTD(3)), response_data String CODEC(ZSTD(3)), id UUID
) ENGINE = MergeTree ORDER BY time;
CREATE TABLE transactions (
  time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)), run_id LowCardinality(String), location LowCardinality(String),
  transaction_name LowCardinality(String), success Bool, request_size Int32, response_size Int32, response_time Int32
) ENGINE = MergeTree ORDER BY (transaction_name, time);
CREATE TABLE virtual_users (
  time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)), run_id LowCardinality(String), location LowCardinality(String),
  node_name LowCardinality(String), active_threads Int32, started_threads Int32, finished_threads Int32
) ENGINE = MergeTree ORDER BY (node_name, time);
CREATE TABLE runtime_metrics (
  time DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)), run_id LowCardinality(String), location LowCardinality(String),
  node_name LowCardinality(String), runtime LowCardinality(String), metric_name LowCardinality(String),
  metric_value Float64 CODEC(Gorilla, ZSTD(1)), unit LowCardinality(String), source LowCardinality(String)
) ENGINE = MergeTree ORDER BY (metric_name, node_name, time);
"""


# ------------------------------------------------------------------- stores

class BreakTest:
    name = "breaktest-db"

    def __init__(self, binary, root):
        self.binary, self.root = binary, root

    @contextlib.contextmanager
    def running(self):
        self.port = free_port()
        env = dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=ADMIN)
        env.pop("BREAKTEST_DB_ROLE", None)
        self.proc = subprocess.Popen([self.binary, "serve", str(self.root), f"127.0.0.1:{self.port}"], env=env,
                                     stdout=subprocess.DEVNULL, stderr=open(os.environ["BT_STDERR"], "w") if os.environ.get("BT_STDERR") else subprocess.DEVNULL)
        try:
            for _ in range(400):
                with contextlib.suppress(OSError):
                    if self.post("/ready")[0] == 200:
                        break
                time.sleep(0.05)
            else:
                raise TimeoutError("breaktest-db startup")
            yield self
        finally:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(60)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def post(self, path, body=None, token=ADMIN, client=None, **headers):
        if not isinstance(body, bytes):
            body = json.dumps(body or {}).encode()
            headers.setdefault("Content-Type", "application/json")
        headers["Authorization"] = "Bearer " + token
        return (client or Client(self.port)).request(path, body, headers)

    def call(self, path, body=None, token=ADMIN, client=None, **headers):
        status, data = self.post(path, body, token, client, **headers)
        if status != 200:
            raise RuntimeError(f"{path}: {status} {data[:300]!r}")
        return json.loads(data) if data else None

    def setup(self, meta):
        self.tokens = [secrets.token_hex(32) for _ in range(meta["generators"])]
        self.run = f"/runs/{meta['run_id']}"
        self.call("/profiles/create", dict(run_id=meta["run_id"], source_tokens=self.tokens,
                                           origin_us=meta["origin_us"], profile=benchmark_profile()))

    def producer(self, fixture, meta, g, progress):
        client = Client(self.port)
        token = self.tokens[g]
        inc = self.call(self.run + "/hello", {}, token, client)["incarnation"]
        files = sorted((fixture / "bt" / f"g{g}").iterdir())
        for i, f in enumerate(files, 1):
            self.call(self.run + "/ingest/batch", f.read_bytes(), token, client, **{
                "Content-Type": NATIVE, "X-Incarnation": inc, "X-Sequence": str(i),
                "X-Watermark-Us": str(meta["origin_us"] + i * S)})
            progress[g] = i
        self.finish_headers = getattr(self, "finish_headers", {})
        self.finish_headers[g] = {"X-Incarnation": inc, "X-Sequence": str(len(files))}

    def finalize(self, meta):
        for g, token in enumerate(self.tokens):
            self.call(self.run + "/finish", b"", token, **self.finish_headers[g])
        self.call(self.run + "/prepare-finalize")
        self.call(self.run + "/finalize")

    def query(self, q, client):
        status, data = self.post(self.run + "/query", q, client=client)
        if status != 200:
            raise RuntimeError(f"query {q.get('table')}: {status} {data[:300]!r}")
        return len(data)

    queries = staticmethod(bt_queries)

    def verify(self, meta):
        bounds = self.call(self.run + "/query", dict(table="summary_bounds"))
        ok = bounds["total_requests"] == meta["rows"]["requests_raw"] and bounds["total_errors"] == meta["failed_requests"]
        if not ok:
            raise RuntimeError(f"row count mismatch {bounds}")
        return dict(total_requests=bounds["total_requests"], total_errors=bounds["total_errors"])


class ClickHouse:
    name = "clickhouse"

    def __init__(self, binary, root):
        self.binary, self.root = binary, root

    @contextlib.contextmanager
    def running(self):
        self.port = free_port()
        tcp = free_port()
        self.root.mkdir(parents=True, exist_ok=True)
        self.proc = subprocess.Popen([
            self.binary, "server", "--", f"--path={self.root}/", f"--http_port={self.port}", f"--tcp_port={tcp}",
            "--listen_host=127.0.0.1",
            # Recent servers reject an empty port; park the other listeners on free local ports.
            f"--mysql_port={free_port()}", f"--postgresql_port={free_port()}", f"--interserver_http_port={free_port()}",
            f"--logger.log={self.root}/server.log", f"--logger.errorlog={self.root}/error.log", "--logger.level=warning",
            f"--user_files_path={self.root}/user_files", f"--tmp_path={self.root}/tmp/",
        # Without this the server forks under a watchdog parent, and the sampler
        # would measure the idle watchdog instead of the server.
        ], cwd=self.root, env={**os.environ, "CLICKHOUSE_WATCHDOG_ENABLE": "0"},
           stdout=subprocess.DEVNULL, stderr=open(os.environ["BT_STDERR"], "w") if os.environ.get("BT_STDERR") else subprocess.DEVNULL)
        try:
            for _ in range(600):
                with contextlib.suppress(OSError):
                    if Client(self.port).request("/ping", method="GET")[0] == 200:
                        break
                time.sleep(0.05)
            else:
                raise TimeoutError("clickhouse startup")
            yield self
        finally:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(60)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def sql(self, statement, body=b"", client=None, **settings):
        from urllib.parse import urlencode
        params = dict(query=statement, **settings)
        status, data = (client or Client(self.port)).request("/?" + urlencode(params), body,
                                                            {"Content-Encoding": "zstd"} if body else {})
        if status != 200:
            raise RuntimeError(f"{statement[:80]}: {status} {data[:300]!r}")
        return data

    def setup(self, meta):
        for stmt in filter(str.strip, CH_SCHEMA.split(";")):
            self.sql(stmt)

    def producer(self, fixture, meta, g, progress):
        client = Client(self.port)
        tables = ["requests_raw", "requests_error", "transactions", "virtual_users", "runtime_metrics"]
        chunks = sorted({f.name for t in tables for f in (fixture / "ch" / t).glob(f"g{g}_*.bin")})
        for i, chunk in enumerate(chunks, 1):
            for t in tables:
                f = fixture / "ch" / t / chunk
                if f.exists():
                    self.sql(f"INSERT INTO {t} FORMAT RowBinary", f.read_bytes(), client)
            progress[g] = i * meta["ch_chunk_seconds"]

    def finalize(self, meta):
        # Wait for background merges, as a sealed BT run has compacted blocks.
        for _ in range(1200):
            active = int(self.sql("SELECT count() FROM system.merges").strip() or 0)
            parts = int(self.sql("SELECT count() FROM system.parts WHERE active AND database = currentDatabase()").strip())
            if active == 0 and parts <= 5 * 8:
                break
            time.sleep(0.25)

    def query(self, q, client):
        return len(self.sql(q + " FORMAT JSONCompact", client=client, use_query_cache=0))

    queries = staticmethod(ch_queries)

    def verify(self, meta):
        n, e = map(int, self.sql("SELECT count(), countIf(NOT success) FROM requests_raw").split())
        if n != meta["rows"]["requests_raw"] or e != meta["failed_requests"]:
            raise RuntimeError(f"row count mismatch {n} {e}")
        return dict(total_requests=n, total_errors=e)


# ------------------------------------------------------------------ measuring

def measure(store, fixture, meta, a):
    result = dict(store=store.name)
    with store.running():
        sampler = Sampler(store.proc.pid)
        sampler.start()
        result["idle"] = sampler.mark()
        store.setup(meta)
        progress = [0] * meta["generators"]
        errors = []

        def produce(g):
            try:
                store.producer(fixture, meta, g, progress)
            except Exception as e:  # noqa: BLE001
                errors.append(e)
                raise

        threads = [threading.Thread(target=produce, args=(g,)) for g in range(meta["generators"])]
        live = {}
        stop_live = threading.Event()

        def dashboard():
            client = Client(store.port)
            while not stop_live.is_set():
                done = min(progress)
                if done < 10:
                    time.sleep(0.05)
                    continue
                b = meta["origin_us"] + done * S
                a_ = max(meta["origin_us"], b - 300 * S)
                for name, q in store.queries(meta, a_, b, S, False).items():
                    if stop_live.is_set():
                        break
                    try:
                        ms, _ = timed(lambda: store.query(q, client))
                    except RuntimeError as e:
                        live.setdefault(name + "_errors", []).append(str(e)[:120])
                        continue
                    live.setdefault(name, []).append(ms)
                time.sleep(a.live_pause)

        live_thread = threading.Thread(target=dashboard, daemon=True)
        t0 = time.perf_counter()
        for t in threads:
            t.start()
        if a.live:
            live_thread.start()
        for t in threads:
            t.join()
        ingest_s = time.perf_counter() - t0
        stop_live.set()
        if a.live:
            live_thread.join()
        if errors:
            raise errors[0]
        rows = sum(meta["rows"].values())
        result["ingest"] = dict(wall_s=round(ingest_s, 2), requests_per_s=round(meta["rows"]["requests_raw"] / ingest_s),
                                rows_per_s=round(rows / ingest_s), **sampler.mark(), disk_mib=round(du(store.root) / 2**20, 1))
        result["live_queries"] = {k: (summarize(v) if not k.endswith("_errors") else v[:3]) for k, v in live.items()}
        cpu = sampler.mark()["cpu_s"]
        result["open_queries"] = sealed_suite(store, meta, a, sealed=False)
        result["open_query_cpu_s"] = round(sampler.mark()["cpu_s"] - cpu, 2)
        t1 = time.perf_counter()
        cpu = sampler.mark()["cpu_s"]
        store.finalize(meta)
        result["finalize"] = dict(wall_s=round(time.perf_counter() - t1, 2), cpu_s=round(sampler.mark()["cpu_s"] - cpu, 2))
        time.sleep(1)
        result["sealed_disk_mib"] = round(du(store.root) / 2**20, 1)
        result["after_finalize"] = sampler.mark()
        cpu = sampler.mark()["cpu_s"]
        result["sealed_queries"] = sealed_suite(store, meta, a)
        result["verify"] = store.verify(meta)
        result["query_cpu_s"] = round(sampler.mark()["cpu_s"] - cpu, 2)
        result["end"] = sampler.mark()
        sampler.stopped.set()
    return result


def sealed_suite(store, meta, a, sealed=True):
    rng = random.Random(7)
    origin, span = meta["origin_us"], meta["seconds"] * S
    client = Client(store.port)
    out = {}
    for scope in ("whole_run", "ten_minutes") if sealed else ("whole_run", "last_five_minutes"):
        samples, first, sizes = {}, {}, {}
        for i in range(a.repeat + 1):
            if scope == "whole_run":
                # Shift the exclusive end by i microseconds: same rows, new cache key.
                start, end, width = origin, origin + span + i + 1, 10 * S
            elif scope == "last_five_minutes":
                start, end, width = origin + span - 300 * S, origin + span + i, S
            else:
                length = min(600 * S, span)
                start = origin + rng.randrange(0, max(1, (span - length) // S)) * S
                end, width = start + length, S
            for name, q in store.queries(meta, start, end, width, sealed and scope == "whole_run").items():
                ms, size = timed(lambda: store.query(q, client))
                sizes[name] = size
                if i == 0:
                    first[name] = round(ms, 2)
                else:
                    samples.setdefault(name, []).append(ms)
        out[scope] = {name: dict(summarize(v), first_ms=first[name], bytes=sizes[name]) for name, v in samples.items()}
        out[scope]["_total_p50_ms"] = round(sum(v["p50_ms"] for k, v in out[scope].items() if not k.startswith("_")), 2)
    return out


def report(paths):
    """Print one column per result file and store: resources, then p50 query latency."""
    cols = []
    for path in paths:
        data = json.loads(Path(path).read_text())
        for r in data["results"]:
            cols.append((f"{Path(path).stem}:{r['store']}", r))
    rows = [
        ("ingest wall s", lambda r: r["ingest"]["wall_s"]),
        ("requests/s", lambda r: r["ingest"]["requests_per_s"]),
        ("ingest cpu s", lambda r: r["ingest"]["cpu_s"] - r["idle"]["cpu_s"]),
        ("ingest peak rss MiB", lambda r: r["ingest"]["peak_rss_mib"]),
        ("finalize wall s", lambda r: r["finalize"]["wall_s"]),
        ("finalize cpu s", lambda r: r["finalize"]["cpu_s"]),
        ("disk after ingest MiB", lambda r: r["ingest"]["disk_mib"]),
        ("disk sealed MiB", lambda r: r["sealed_disk_mib"]),
        ("rss after seal MiB", lambda r: r["after_finalize"]["rss_mib"]),
        ("peak rss MiB", lambda r: r["end"]["peak_rss_mib"]),
        ("open query cpu s", lambda r: r["open_query_cpu_s"]),
        ("sealed query cpu s", lambda r: r["query_cpu_s"]),
    ]
    names = []
    for _, r in cols:
        for k in r["live_queries"]:
            if not k.endswith("_errors") and ("live", k) not in names:
                names.append(("live", k))
        for group in ("open_queries", "sealed_queries"):
            for scope, qs in r.get(group, {}).items():
                for k in qs:
                    key = (("open:" if group == "open_queries" else "") + scope, k)
                    if not k.startswith("_") and key not in names:
                        names.append(key)
    width = max(22, *(len(c) for c, _ in cols))
    print("metric".ljust(34) + "".join(c.rjust(width) for c, _ in cols))
    for label, get in rows:
        line = label.ljust(34)
        for _, r in cols:
            try:
                line += f"{get(r):>{width}.1f}"
            except (KeyError, TypeError):
                line += "-".rjust(width)
        print(line)
    for metric in ("p50_ms", "first_ms"):
        print(f"-- query {metric}")
        for scope, k in names:
            line = f"{scope}/{k}".ljust(34)
            for _, r in cols:
                src = r["live_queries"] if scope == "live" else (
                    r.get("open_queries", {}).get(scope[5:], {}) if scope.startswith("open:") else r["sealed_queries"].get(scope, {}))
                v = (src.get(k) or {}).get(metric)
                line += (f"{v:>{width}.2f}" if v is not None else "-".rjust(width))
            print(line)
        for scope in ("open:whole_run", "open:last_five_minutes", "whole_run", "ten_minutes"):
            line = f"{scope} total".ljust(34)
            for _, r in cols:
                src = r.get("open_queries", {}).get(scope[5:], {}) if scope.startswith("open:") else r["sealed_queries"].get(scope, {})
                line += f"{sum(v.get(metric) or 0 for k, v in src.items() if not k.startswith('_')):>{width}.2f}"
            print(line)


def main():
    if sys.argv[1:2] == ["--report"]:
        return report(sys.argv[2:])
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("fixture", type=Path)
    p.add_argument("--breaktest", type=Path)
    p.add_argument("--clickhouse", type=Path)
    p.add_argument("--repeat", type=int, default=5)
    p.add_argument("--no-live", dest="live", action="store_false")
    p.add_argument("--live-pause", type=float, default=0.5)
    p.add_argument("--keep", type=Path, help="keep new data directories here (must not already exist)")
    p.add_argument("--json", type=Path)
    a = p.parse_args()
    meta = json.loads((a.fixture / "meta.json").read_text())
    ch_files = sorted((a.fixture / "ch" / "virtual_users").glob("g0_*.bin"))
    meta["ch_chunk_seconds"] = -(-meta["seconds"] // max(1, len(ch_files)))
    results = []
    base = a.keep or Path(tempfile.mkdtemp(prefix="bt-ch-bench-"))
    try:
        for store in ([BreakTest(a.breaktest, base / "breaktest")] if a.breaktest else []) + \
                     ([ClickHouse(a.clickhouse, base / "clickhouse")] if a.clickhouse else []):
            try:
                store.root.mkdir(parents=True)
            except FileExistsError:
                p.error(f"refusing to overwrite {store.root}. Choose a fresh --keep directory")
            r = measure(store, a.fixture, meta, a)
            print(json.dumps(r, indent=1), flush=True)
            results.append(r)
    finally:
        if not a.keep:
            shutil.rmtree(base, ignore_errors=True)
    out = dict(meta=meta, results=results)
    if a.json:
        a.json.write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
