"""Exercise the private Studio bridge on a temporary live and sealed Platform run.

Usage: studio_runs.py SERVER BTDB_STUDIO SCHEMA_BENCH PROFILE_JSON
Build the server with run-sql for remote performance runs.
"""
import http.client
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time

from block_skip_bench import create
from roundtrip import ADMIN, serve


def check(binary, *connection, live=False):
    with subprocess.Popen([binary, *connection], stdout=subprocess.PIPE,
                          env=dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=ADMIN), text=True) as proc:
        try:
            link = next(line.strip() for line in proc.stdout if line.startswith("http://"))
            origin, key = link.split("/#")
            port = int(origin.rsplit(":", 1)[1])

            def call(action, expected=200, **args):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
                try:
                    conn.request("POST", "/api", json.dumps(dict(action=action, **args)),
                                 {"Origin": origin, "X-Studio-Session": key,
                                  "Content-Type": "application/json"})
                    response = conn.getresponse()
                    result = json.loads(response.read())
                    assert response.status == expected, result
                    return result
                finally:
                    conn.close()

            assert call("catalog")["runs"] == [{"run_id": "example", "sealed": not live}]
            db = "run:example"
            catalog = call("tables", database=db)
            assert {"requests_raw", "transactions", "requests_error", "error_groups"} <= {r[0] for r in catalog["rows"]}
            assert "virtual_users_totals" in catalog["views"]
            for table, raw in [("requests_aggregated_1s", "requests_raw"),
                               ("transaction_live", "transactions"),
                               ("error_groups", "requests_error")]:
                total = call("run", database=db, sql=f"SELECT SUM(count) FROM {table}")
                count = call("run", database=db, sql=f"SELECT COUNT(*) FROM {raw}")
                # SUM over no groups is NULL. COUNT on an empty stream is zero.
                expected = count["result"]["rows"][0][0] or None
                assert total["result"]["rows"] == [[expected]], table
            if not live:
                final = call("run", database=db, sql="SELECT SUM(total_count) FROM final_statistics")
                assert final["result"]["rows"] == [[75000]]
            assert call("schema", database=db, table="requests_raw")["rows"][0][1] == "timestamp_us"
            call("run", 400, database="run:../example", sql="SHOW TABLES")
            call("createTable", 400, database=db, table="bad")
            call("run", 400, database=db, sql="DROP TABLE requests_raw")
            queries = {
                "scalar": "SELECT time_bucket('5s', time) AS bucket, count(*), count(response_time), "
                          "sum(response_time), avg(response_time), min(response_time), max(response_time) "
                          "FROM requests_raw GROUP BY bucket ORDER BY bucket",
                "percentiles": "SELECT time_bucket('1s', time) AS bucket, count(*), "
                               "percentile(response_time, 0.50), percentile(response_time, 0.95), "
                               "percentile(response_time, 0.99) FROM requests_raw "
                               "GROUP BY bucket ORDER BY bucket",
                "preview": 'SELECT * FROM "requests_raw" ORDER BY time DESC LIMIT 100',
                "filtered": "SELECT count(*) FROM requests_raw WHERE sampler_name='request-0'",
                "grouped": "SELECT sampler_name, count(*), avg(response_time) AS mean "
                           "FROM requests_raw GROUP BY sampler_name ORDER BY mean DESC",
            }
            for name, sql in queries.items():
                samples = []
                for _ in range(8):
                    start = time.perf_counter()
                    response = call("run", database=db, sql=sql)
                    samples.append(1000 * (time.perf_counter() - start))
                    rows = response["result"]["rows"]
                    if name == "scalar":
                        assert len(rows) == 10
                        if not _:
                            for i, row in enumerate(rows):
                                raw = [2 + n % 251 for n in range(i * 7500, (i + 1) * 7500)]
                                assert row == [946684800000000 + i * 5000000, 7500, 7500,
                                               sum(raw), sum(raw) / len(raw), min(raw), max(raw)], row
                    elif name == "percentiles":
                        assert len(rows) == 50 and response["timestamps"] == [0]
                        if not _:
                            for i, row in enumerate(rows):
                                raw = sorted(2 + n % 251 for n in range(i * 1500, (i + 1) * 1500))
                                pct = statistics.quantiles(raw, n=100, method="inclusive")
                                assert row[:2] == [946684800000000 + i * 1000000, 1500]
                                for value, index in zip(row[2:], [49, 94, 98], strict=True):
                                    assert abs(value - pct[index]) < 1e-10
                    elif name == "preview":
                        assert len(rows) == 100 and rows[0][0] == 946684849899400
                        assert response["timestamps"] == [0]
                    elif name == "filtered":
                        assert rows == [[2344]], rows
                    else:
                        assert len(rows) == 32 and sum(r[1] for r in rows) == 75000
                        assert rows == sorted(rows, key=lambda r: -r[2])
                plan = call("profile", database=db, sql=sql)
                assert plan["native"]["operation"] == "run_scan"
                print("live" if live else "sealed", connection[0], name, round(statistics.median(samples[1:]), 3), "ms")
        finally:
            proc.terminate()


def check_summaries(post):
    def execute(sql):
        return post("/runs/example/sql", {"sql": sql})

    for suffix in ["", " AND sampler_name IN ('request-0','request-12')"]:
        query = ("SELECT time_bucket('5s', time, '1s') AS bucket, sampler_name, count(*), "
                 "count(response_time), sum(response_time), avg(response_time), "
                 "min(response_time), max(response_time) FROM requests_raw "
                 "WHERE time >= 946684801000000 AND time < 946684849000000" + suffix)
        group = " GROUP BY bucket, sampler_name"
        fast = execute(query + group)
        # All fixture durations are positive. Force the raw predicate executor.
        raw = execute(query + " AND response_time >= 0" + group)
        assert sorted(fast["rows"]) == sorted(raw["rows"])
        assert fast["plan"]["matched_rows"] == raw["plan"]["matched_rows"] > 0
        assert fast["plan"]["scanned_rows"] < raw["plan"]["scanned_rows"]
        assert fast["plan"]["source"] == "aggregate_state"


if __name__ == "__main__":
    binary, studio, driver, profile = map(Path, sys.argv[1:])
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "store"
        fixture = Path(tmp) / "batches"
        fixture.mkdir()
        subprocess.run([driver], env=dict(os.environ, BT_EXPORT_FIXTURE=str(fixture)), check=True)
        def check_live(post):
            assert post("/runs/list")["runs"] == []
            check_summaries(post)
            check(studio, "--url", f"http://127.0.0.1:{post.port}", live=True)

        create(binary, root, profile, fixture, 50, check_live=check_live)
        check(studio, "--local", root)
        with serve(binary, root) as post:
            check(studio, "--url", f"http://127.0.0.1:{post.port}")
            check_summaries(post)
            post("/runs/example/clear", {"streams": ["requests_raw"]})
            query = "SELECT count(*), avg(response_time) FROM requests_raw"
            assert post("/runs/example/sql", {"sql": query})["rows"] == [[0, None]]
