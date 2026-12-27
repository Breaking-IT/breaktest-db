"""Loopback HTTP compatibility tests. Run with PYTHONPATH=tools and BTDB set."""

import contextlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import urlopen, Request

from roundtrip import ADMIN, serve
from .store import layout, Store
from . import migrate

START = 1740000000000000000
READ, WRITE = "r" * 48, "w" * 48


@contextlib.contextmanager
def server(binary, root, plan, create=True):
    path = Path(root) / "routes.json"
    path.write_text(json.dumps(plan["routes"]))
    env = dict(
        BREAKTEST_DB_INFLUX_ROUTES=str(path),
        BREAKTEST_DB_INFLUX_QUERY_BUCKETS="metrics",
        BREAKTEST_DB_INFLUX_BUCKET="metrics",
        BREAKTEST_DB_DATASET_READ_TOKEN=READ,
        BT_INFLUX_READ_TOKEN=READ,
        BT_INFLUX_WRITE_TOKEN=WRITE,
    )
    with patch.dict(os.environ, env), serve(binary, root) as post:
        if create:
            post("/datasets/metrics/create", plan["profile"])
        yield Store(f"http://127.0.0.1:{post.port}", "metrics", plan)


def query(store, q, db="metrics", token=READ):
    path = "/query?" + urlencode(dict(db=db, q=q, epoch="ns"))
    return store.post(path, b"", "Token " + token)["results"][0].get("series", [])


class Clients(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name
        self.binary = os.getenv("BTDB", "target/release/btdb")
        self.plan = layout("metrics", ["host", "status"], ["duration"])
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.db = self.stack.enter_context(server(self.binary, self.root, self.plan))

    def test_telegraf_k6_and_poller(self):
        lines = [
            "cpu,host=edge,cpu=cpu0 usage_idle=42.5,count=42i",
            "http_req_duration,status=200,method=GET duration=5.5",
            "http_req_duration,status=200,method=GET duration=7.5",
            'usw_ports,host=switch,radio=5G radio="wifi0",tx-rate=36i',
            'points,host=local value="running",state=true',
        ]
        self.db.write(
            ("\n".join(f"{line} {START+i}" for i, line in enumerate(lines))).encode()
        )
        self.db.check_queries()
        self.assertEqual(
            set(self.db.measurements()),
            {"cpu", "http_req_duration", "usw_ports", "points"},
        )
        for sql, expected in [
            ("select mean(usage_idle) from cpu where host='edge'", 42.5),
            ("select last(duration) from http_req_duration where status='200'", 7.5),
            ("select \"tx-rate\" from usw_ports where radio='5G'", 36),
            ("select value from points", "running"),
            ("select state from points", True),
        ]:
            self.assertEqual(query(self.db, sql)[0]["values"][0][1], expected)
        before = self.db.points(START, START + 5)
        self.assertEqual(len(before), 5)
        self.stack.close()
        with server(self.binary, self.root, self.plan, False) as reopened:
            self.assertEqual(before, reopened.points(START, START + 5))

    def test_grafana_discovery_and_sparse_updates(self):
        with urlopen(self.db.base + "/health") as response:
            self.assertEqual(json.load(response)["status"], "pass")
        with urlopen(Request(self.db.base + "/ping", method="HEAD")) as response:
            self.assertEqual(response.status, 204)
        self.db.write(
            b"latency,host=a duration=1,other=2i 101\nlatency,host=a duration=9 101\nlatency,host=b duration=3 102"
        )
        self.assertEqual(
            query(self.db, 'SHOW TAG VALUES FROM latency WITH KEY = "host"')[0][
                "values"
            ],
            [["host", "a"], ["host", "b"]],
        )
        self.assertEqual(
            query(self.db, "SELECT mean(duration) FROM latency")[0]["values"][0][1], 6.0
        )
        self.assertEqual(
            query(self.db, "SELECT duration,other FROM latency WHERE host='a'")[0][
                "values"
            ],
            [[101, 9.0, 2]],
        )
        self.assertEqual(
            query(self.db, "SELECT duration FROM latency WHERE other=2")[0]["values"],
            [[101, 9.0]],
        )
        q = "SELECT mean(duration) FROM latency WHERE time >= 100 AND time < 110 GROUP BY time(5ns) fill(null)"
        self.assertEqual(query(self.db, q)[0]["values"], [[100, 6.0], [105, None]])

    def test_native_aggregate_and_updates(self):
        def flush():
            self.db.post("/datasets/metrics/flush", b"{}", "Bearer " + ADMIN)

        self.db.write(
            b"cpu,host=a,status=ok duration=2 100\n"
            b"cpu,host=b,status=ok duration=5 101\n"
            b"cpu,host=c,status=ok duration=99 102\n"
            b"cpu,host=a,status=ok duration=4 110"
        )
        sql = ("SELECT max(duration), mean(duration) AS avg, count(duration) FROM cpu "
               "WHERE (host='a' OR host='b') AND time >= 100 AND time < 120 "
               "GROUP BY time(10ns) fill(none)")
        expected = [[100, 5, 3.5, 2], [110, 4, 4, 1]]
        latest = ("SELECT * FROM cpu WHERE time >= 100 AND time < 120 "
                  "GROUP BY host ORDER BY time DESC LIMIT 1")

        def check_latest(a):
            result = query(self.db, latest)
            self.assertEqual({s["tags"]["host"]: s["values"][0][0] for s in result},
                             {"a": a, "b": 101, "c": 102})

        self.assertEqual(query(self.db, sql)[0]["values"], expected)
        flush()
        result = query(self.db, sql)[0]
        self.assertEqual(result["columns"], ["time", "max", "avg", "count"])
        self.assertEqual(result["values"], expected)
        check_latest(110)
        self.assertEqual(query(self.db, "SELECT sum(duration) FROM cpu")[0]["values"],
                         [[0, 110]])
        multi = query(self.db, "SELECT count(duration), sum(duration) FROM cpu "
                               "WHERE host='a' OR host='b'")
        self.assertEqual(multi[0]["values"], [[0, 3, 11]])
        historical = query(self.db, latest.replace("< 120", "< 105"))
        self.assertEqual({s["tags"]["host"]: s["values"][0][0] for s in historical}["a"], 100)
        self.db.write(b"other,host=a,status=ok duration=1000 113")
        flush()
        self.assertEqual(query(self.db, sql)[0]["values"], expected)
        check_latest(110)

        # A correction invalidates the proof immediately, then again after publication.
        self.db.write(b"cpu,host=a,status=ok duration=8 100\ncpu,host=a,status=ok duration=6 115")
        for persisted in (False, True):
            if persisted:
                flush()
            self.assertEqual(query(self.db, sql)[0]["values"],
                             [[100, 8, 6.5, 2], [110, 6, 5, 2]])
            check_latest(115)

    def test_sparse_projection_and_or_boundaries(self):
        self.db.write(b"cpu,host=a duration=2,other=3i 100\ncpu,host=a duration=8 100")
        sql = ("SELECT max(duration),max(other) FROM cpu "
               "WHERE (host='a' OR host='b') AND time >= 100 AND time < 110 "
               "GROUP BY time(5ns) fill(previous)")
        result = query(self.db, sql)[0]
        self.assertEqual(result["columns"], ["time", "max", "max_1"])
        self.assertEqual(result["values"], [[100, 8, 3], [105, 8, 3]])
        for expr in ("host='a' OR status='b'", "host='a' OR host='b' AND time < 110",
                     "time >= 100 AND host='a' OR host='b'", "host='a' OR host!= 'b'"):
            with self.assertRaises(HTTPError) as caught:
                query(self.db, "SELECT max(duration) FROM cpu WHERE " + expr)
            self.assertEqual(caught.exception.code, 400)
            caught.exception.close()

    def test_permissions(self):
        for db, token in [("metrics", WRITE), ("other", READ)]:
            with self.assertRaises(HTTPError) as caught:
                query(self.db, "SHOW MEASUREMENTS", db, token)
            caught.exception.close()
        with self.assertRaises(HTTPError) as caught:
            self.db.write(b"cpu tag:x=1i 100")

        caught.exception.close()

    def test_group_and_integer_precision(self):
        self.db.write(
            b"ticks,host=a count=9007199254740993i 100\nticks,host=b count=2i 101"
        )
        self.assertEqual(
            query(self.db, "SELECT sum(count) FROM ticks")[0]["values"][0][1],
            9007199254740995,
        )
        series = query(self.db, "SELECT last(count) FROM ticks GROUP BY *")
        self.assertEqual([s["tags"]["host"] for s in series], ["a", "b"])

    def test_copy_and_verify(self):
        points = {
            (START, "cpu", (("host", "edge"),)): {
                "value": "str",
                "state": True,
                "idle": 42.5,
                "count": 23,
            }
        }

        def fetch(lo, hi):
            return points

        for verify, expected in [(False, 1), (False, 0), (True, 0)]:
            self.assertEqual(
                migrate.migrate(self.db, fetch, START, START + 10, 1, verify),
                (1, expected),
            )
        next(iter(points.values()))["count"] = 24
        with self.assertRaisesRegex(ValueError, "conflict"):
            migrate.migrate(self.db, fetch, START, START + 10, 1)


if __name__ == "__main__":
    unittest.main()
