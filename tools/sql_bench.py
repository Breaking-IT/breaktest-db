"""Loopback HTTP parity and latency check. Uses a fresh temporary store per binary."""
import argparse
import http.client
import json
import math
import os
import secrets
import socket
import statistics
import subprocess
import tempfile
import time


def measure(binary, sql_enabled, analytics=False):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    token = secrets.token_hex(32)
    address = f"127.0.0.1:{port}"
    env = dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=token)
    conn = http.client.HTTPConnection(address, timeout=10)

    def call(path, body):
        payload = json.dumps(body).encode()
        before = time.perf_counter_ns()
        conn.request("POST", path, payload, {"Authorization": f"Bearer {token}",
                                             "Content-Type": "application/json"})
        response = conn.getresponse()
        data = response.read()
        micros = (time.perf_counter_ns() - before) / 1000
        if response.status != 200:
            raise RuntimeError(response.status, data[:256])
        return json.loads(data), micros

    with tempfile.TemporaryDirectory() as root:
        server = subprocess.Popen([binary, "serve", root, address], env=env,
                                  stdout=subprocess.DEVNULL)
        try:
            for _ in range(500):
                if server.poll() is not None:
                    raise RuntimeError("server exited")
                try:
                    conn.connect()
                    break
                except ConnectionRefusedError:
                    time.sleep(0.02)
            else:
                raise RuntimeError("server not ready")
            idle = call("/health", {})[0]["memory"]["rss_bytes"]
            path = "/datasets/demo/"
            call(path + "create", {
                "version": 1, "lifecycle": "continuous",
                "tables": {"cpu": [["time", "timestamp_ms", False], ["v", "int32", False]]},
                "settings": {"flush_ms": 60000, "flush_rows": 200000, "flush_bytes": 8388608}
            })
            for offset in (0, 50000):
                call(path + "append", {"table": "cpu",
                                       "rows": [[i, i % 100] for i in range(offset, offset + 50000)]})
            call(path + "flush", {})
            requests = {"json": (path + "aggregate", {
                "table": "cpu", "start": 0, "end": 100000, "interval": 1000,
                "aggregates": [["avg", "v"], ["count", "*"]]})}
            if sql_enabled:
                requests["sql"] = ("/sql", {"database": "demo", "sql": (
                    "SELECT time_bucket('1s', time), avg(v), count(*) FROM cpu "
                    "WHERE time >= 0 AND time < 100000 GROUP BY time")})
            expected = [[i, 49.5, 1000] for i in range(0, 100000, 1000)]
            timings = {name: [] for name in requests}
            rss = {}
            for name, request in requests.items():
                for run in range(220):
                    result, us = call(*request)
                    if result != {"columns": ["time", "avg_v", "count_all"], "rows": expected}:
                        raise AssertionError(name)
                    if run >= 20:
                        timings[name].append(us)
                rss[name] = call("/health", {})[0]["memory"]["rss_bytes"]
            if analytics:
                # The exact percentile and filtered aggregate scan all rows.
                # Exercise the rolling and join paths on a smaller range.
                cases = {
                    "filtered": ("SELECT COUNT(*), SUM(v) FROM cpu WHERE v BETWEEN 90 AND 99",
                                 [[10000, 945000]]),
                    "percentiles": ("SELECT P50(v), P95(v), P99(v) FROM cpu",
                                    [[49.5, 94.05, 98.01]]),
                    "window": ("SELECT AVG(v) OVER (ORDER BY time ROWS 9 PRECEDING) "
                               "FROM cpu WHERE time < 10000 ORDER BY time DESC LIMIT 1", [[94.5]]),
                    "join": ("SELECT a.v + b.v AS total FROM cpu a JOIN cpu b ON a.time=b.time "
                             "WHERE a.time < 10000 ORDER BY a.time DESC LIMIT 1", [[198.0]]),
                    "gapfill": ("SELECT TIME_BUCKET_GAPFILL('1s', time), COUNT(*) FROM cpu "
                                "WHERE time < 101000 GROUP BY time ORDER BY time DESC LIMIT 1",
                                [[100000, 0]]),
                }
                for name, (statement, answer) in cases.items():
                    timings[name] = []
                    for run in range(22):
                        result, us = call("/sql", {"database": "demo", "sql": statement})
                        if name == "percentiles":
                            # Float64 interpolation rounds fractional ranks.
                            rows = result["rows"]
                            if len(rows) != 1 or len(rows[0]) != len(answer[0]) or not all(
                                math.isclose(x, y, rel_tol=0, abs_tol=1e-10)
                                for x, y in zip(rows[0], answer[0])
                            ):
                                raise AssertionError((name, result))
                        elif result["rows"] != answer:
                            raise AssertionError((name, result))
                        if run >= 2:
                            timings[name].append(us)
                    rss[name] = call("/health", {})[0]["memory"]["rss_bytes"]
            print(json.dumps({"binary": binary, "bytes": os.stat(binary).st_size,
                              "idle_rss": idle, "after_rss": rss,
                              "median_us": {k: round(statistics.median(v), 1) for k, v in timings.items()},
                              "p95_us": {k: round(sorted(v)[len(v) * 95 // 100 - 1], 1) for k, v in timings.items()}}))
        finally:
            conn.close()
            server.terminate()
            server.wait(timeout=15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--baseline")
    parser.add_argument("--analytics", action="store_true", help="also check and time Phase 5 queries")
    args = parser.parse_args()
    if args.baseline:
        measure(args.baseline, False)
    measure(args.binary, True, args.analytics)
