"""Differential tests. Only run against disposable loopback reference databases."""

import sys
import os
import json
import pathlib
import tempfile
import subprocess
import socket
import time
import unittest
from urllib.parse import urlsplit
from urllib.error import HTTPError

from influxdb import InfluxDBClient as V1
from influxdb_client import InfluxDBClient as V2
from influxdb_client.client.write_api import SYNCHRONOUS
from .store import Store, PROFILE, route
from .timestamps import stamp, SECOND
from .migrate import v1, v2, migrate

BASE = 1740000000 * SECOND
END = BASE + 240 * SECOND
ADMIN = "a" * 48
WRITE = "w" * 48
READ = "r" * 48
ORG = "home"
REF1 = os.environ["REF1"]
REF2 = os.environ["REF2"]
TOKEN = os.environ["REF_TOKEN"]
DATA = "\n".join(
    [
        f"°C,domain=sensor,entity_id=hall,area=downstairs value={v},battery=88i {BASE+i*SECOND+1}"
        for i, v in [(0, 18.5), (30, 19.5), (120, 22.0)]
    ]
    + [
        f'state,domain=light,entity_id=desk state="on",brightness=100i {BASE+2}',
        f"%,domain=sensor,entity_id=humidity value=40.5 {BASE+3}",
        f"kWh,domain=sensor,entity_id=meter value=11.2 {BASE+4}",
    ]
)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def one(url, pwd):
    return V1("127.0.0.1", urlsplit(url).port, "ha", pwd, "ha", timeout=10, retries=1)


def two(url, token):
    return V2(url=url, token=token, org=ORG, timeout=10000)


class Compatibility(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        for url in (REF1, REF2):
            if urlsplit(url).hostname != "127.0.0.1":
                raise ValueError("use disposable loopback references")
        with one(REF1, "") as c:
            c.write_points(DATA.splitlines(), protocol="line")
            c.write_points(
                [
                    {
                        "measurement": "m³",
                        "tags": {"entity_id": "water"},
                        "fields": {"value": 5.5},
                        "time": END,
                    }
                ]
            )
        with two(REF2, TOKEN) as c:
            c.write_api(write_options=SYNCHRONOUS).write("ha", record=DATA)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        routes = pathlib.Path(tmp.name) / "routes.json"
        routes.write_text(json.dumps(route("ha")))
        addr = f"127.0.0.1:{free_port()}"
        env = dict(
            os.environ,
            BREAKTEST_DB_ADMIN_TOKEN=ADMIN,
            BREAKTEST_DB_DATASET_READ_TOKEN=READ,
            BREAKTEST_DB_INFLUX_BUCKET="ha",
            BREAKTEST_DB_INFLUX_QUERY_DATASET="ha",
            BREAKTEST_DB_INFLUX_ROUTES=str(routes),
            HA_WRITE_TOKEN=WRITE,
        )
        proc = subprocess.Popen(
            [os.environ.get("BTDB", "target/release/btdb"), "serve", tmp.name, addr],
            env=env,
        )
        self.addCleanup(proc.wait, 10)
        self.addCleanup(proc.terminate)
        os.environ.update(HA_READ_TOKEN=READ, HA_WRITE_TOKEN=WRITE)
        self.store = Store("http://" + addr, "ha")
        for _ in range(200):
            try:
                self.store.post(
                    "/datasets/ha/create",
                    json.dumps(PROFILE).encode(),
                    "Bearer " + ADMIN,
                )
                break
            except HTTPError:
                raise
            except OSError:
                time.sleep(0.025)
        else:
            self.fail("startup timeout")
        self.url = self.store.base

    def compare_ql(self):
        with one(self.url, READ) as db, one(REF1, "") as ref:
            self.assertEqual(
                list(db.query("SHOW DATABASES;").get_points()), [{"name": "ha"}]
            )
            where = f"""from "°C" where "entity_id" = 'hall' and time >= {BASE} and time < {END}"""
            for q in [
                "SHOW MEASUREMENTS",
                'SHOW FIELD KEYS FROM "°C"',
                'SHOW TAG KEYS FROM "°C"',
                f"select value {where} order by time desc limit 2",
                f"select mean(value) as value {where} group by time(1m) fill(previous)",
                "select last(state) as value from \"state\" where entity_id='desk'",
                *[
                    f"select {fn}(value) as value {where}"
                    for fn in [
                        "mean",
                        "min",
                        "max",
                        "sum",
                        "count",
                        "first",
                        "last",
                        "difference",
                        "derivative",
                        "integral",
                    ]
                ],
            ]:
                with self.subTest(q=q):
                    a = list(db.query(q, epoch="ns").get_points())
                    b = list(ref.query(q, epoch="ns").get_points())
                    self.assertTrue(b)
                    self.assertEqual(a, b)

    def compare_flux(self):
        with two(self.url, READ) as db, two(REF2, TOKEN) as ref:
            api = db.query_api()
            self.assertEqual(api.query("buckets()")[0].records[0].values["name"], "ha")
            prefix = f'from(bucket:"ha") |> range(start: {stamp(BASE)}, stop: {stamp(END)}) |> filter(fn: (r) => r["_measurement"] == "°C" and r.entity_id == "hall" and r._field == "value") |> '
            for query in [
                'import "strings" '
                + prefix.replace(
                    'r.entity_id == "hall"',
                    'strings.containsStr(v: r.entity_id, substr: "all")',
                )
                + 'keep(columns: ["_value"]) |> mean(column: "_value")',
                'import "regexp" '
                + prefix.replace(
                    'r.entity_id == "hall"',
                    "regexp.matchRegexpString(r: /all$/, v: r.entity_id)",
                )
                + 'keep(columns: ["_value", "_time"]) |> sort(columns: ["_time"]) |> limit(n: 1)',
                prefix + "map(fn: (r) => ({ _value: r._time })) |> limit(n: 1)",
                prefix + 'integral(unit: 5s, column: "_value") |> limit(n: 1)',
            ]:
                with self.subTest(query=query):
                    expected = ref.query_api().query(query)[0].records[0].get_value()
                    self.assertEqual(
                        api.query(query)[0].records[0].get_value(), expected
                    )
            for suffix in [
                "limit(n: 1)",
                'sort(columns: ["_time"], desc: true) |> limit(n: 1)',
                "aggregateWindow(every: 1m, fn: mean, createEmpty: false)",
                'group(columns: ["domain"]) |> sum()',
                *[
                    f'{fn}(column: "_value")'
                    for fn in ["first", "last", "min", "max", "mean", "sum", "count"]
                ],
            ]:
                with self.subTest(suffix=suffix):

                    def values(client):
                        return [
                            (r.values.get("_time"), r.get_value())
                            for table in client.query(prefix + suffix)
                            for r in table.records
                        ]

                    expected = values(ref.query_api())
                    self.assertTrue(expected)
                    self.assertEqual(values(api), expected)

    def test_clients(self):
        with two(self.url, WRITE) as c:
            w = c.write_api(write_options=SYNCHRONOUS)
            w.write("ha", record=b"")
            w.write("ha", record=DATA)
            w.write(
                "ha",
                record={
                    "measurement": "m³",
                    "tags": {"entity_id": "water"},
                    "fields": {"value": 5.5},
                    "time": END,
                },
            )
        with one(self.url, WRITE) as c:
            c.write_points(DATA.splitlines(), protocol="line")
            c.write_points(
                [
                    {
                        "measurement": "m³",
                        "tags": {"entity_id": "water"},
                        "fields": {"value": 5.5},
                        "time": END,
                    }
                ]
            )
        self.assertEqual(len(self.store.points(END, END + 1)), 1)
        self.compare_ql()
        self.compare_flux()
        with one(self.url, WRITE) as c:
            with self.assertRaisesRegex(Exception, "401"):
                c.query("SHOW DATABASES")
        with two(self.url, READ) as c:
            with self.assertRaisesRegex(Exception, "403"):
                c.write_api(write_options=SYNCHRONOUS).write("ha", record=DATA)
            with self.assertRaisesRegex(Exception, "400"):
                c.query_api().query('from(bucket:"other") |> range(start: -1h)')
        with one(self.url, READ) as c:
            with self.assertRaisesRegex(Exception, "400"):
                c.query("SELECT mean(value) FROM m; DROP DATABASE ha")

    def test_duplicate_fields_and_native_edges(self):
        for body in ["value=10,battery=30i", "value=11", "battery=32i"]:
            self.store.write(f"W,domain=sensor,entity_id=plug {body} {BASE}".encode())
        with one(self.url, READ) as db:
            for fn in ("first", "last", "mean", "count"):
                q = f"""select {fn}(value) as value from "W" where entity_id='plug'"""
                self.assertEqual(
                    list(db.query(q).get_points())[0]["value"],
                    1 if fn == "count" else 11,
                )
            self.assertEqual(
                list(db.query('select battery from "W"').get_points())[0]["battery"], 32
            )
            self.assertEqual(
                list(
                    db.query(
                        'select last(value) from "W" where time > now() - 1h'
                    ).get_points()
                ),
                [],
            )

    def test_native_scope_and_opt_in(self):
        for token in (ADMIN, WRITE, "x" * 48):
            with one(self.url, token) as db:
                with self.assertRaisesRegex(Exception, "401"):
                    db.query("SHOW DATABASES")
            with two(self.url, token) as db:
                with self.assertRaisesRegex(Exception, "401"):
                    db.query_api().query("buckets()")

        # A normal server built with the feature still needs an explicit target.
        addr = f"127.0.0.1:{free_port()}"
        env = dict(
            os.environ,
            BREAKTEST_DB_ADMIN_TOKEN=ADMIN,
            BREAKTEST_DB_INFLUX_BUCKET="ha",
            BREAKTEST_DB_DATASET_READ_TOKEN=READ,
        )
        env.pop("BREAKTEST_DB_INFLUX_QUERY_DATASET", None)
        with tempfile.TemporaryDirectory() as root:
            with subprocess.Popen(
                [os.environ.get("BTDB", "target/release/btdb"), "serve", root, addr],
                env=env,
            ) as proc:
                try:
                    for _ in range(200):
                        try:
                            with socket.create_connection(
                                ("127.0.0.1", int(addr.split(":")[1]))
                            ):
                                break
                        except OSError:
                            time.sleep(0.025)
                    with one("http://" + addr, READ) as db:
                        with self.assertRaisesRegex(Exception, "404"):
                            db.query("SHOW DATABASES")
                    with two("http://" + addr, READ) as db:
                        with self.assertRaisesRegex(Exception, "404"):
                            db.query_api().query("buckets()")
                finally:
                    proc.terminate()

    def test_empty_and_scoped(self):
        with one(self.url, READ) as db:
            self.assertEqual(
                list(db.query('SELECT mean(value) FROM "°C"').get_points()), []
            )
            with self.assertRaisesRegex(Exception, "400"):
                db.query("SHOW MEASUREMENTS", database="other")
        with two(self.url, READ) as db:
            self.assertFalse(
                db.query_api().query(
                    'from(bucket:"ha") |> range(start: -1h, stop: now()) |> limit(n: 1)'
                )
            )
        with self.assertRaisesRegex(ValueError, "missing points"):
            migrate(self.store, v1(REF1, "ha"), BASE, END, 60, True)
        self.assertEqual(self.store.points(BASE, END), {})

    def test_cli_cutover(self):
        def cli(*args):
            return subprocess.check_output(
                [
                    sys.executable,
                    "-m",
                    "tools.ha_influx",
                    "--url",
                    self.store.base,
                    *args,
                ],
                text=True,
                env=dict(os.environ, INFLUX_TOKEN=TOKEN),
            )

        self.assertEqual(json.loads(cli("routes")), route("ha"))
        self.assertEqual(json.loads(cli("check"))["measurements"], [])
        copy = [
            "migrate",
            "--source",
            REF2,
            "--org",
            ORG,
            "--database",
            "ha",
            "--start-ns",
            str(BASE),
            "--end-ns",
            str(END),
        ]
        self.assertEqual(json.loads(cli(*copy))["written"], 6)
        self.assertEqual(json.loads(cli(*copy, "--verify-only"))["verified"], 6)
        self.assertIn("°C", json.loads(cli("check"))["measurements"])
        with two(self.url, WRITE) as writer:
            writer.write_api(write_options=SYNCHRONOUS).write(
                "ha",
                record=f"°C,domain=sensor,entity_id=hall,area=downstairs value=24.0 {END}",
            )
        with one(self.url, READ) as reader:
            q = """select last(value) as value from "°C" where entity_id='hall'"""
            self.assertEqual(list(reader.query(q).get_points())[0]["value"], 24.0)

    def test_v1_resume(self):
        fetch = v1(REF1, "ha")
        self.assertEqual(
            migrate(self.store, fetch, BASE, BASE + 60 * SECOND, 60), (5, 5)
        )
        self.assertEqual(migrate(self.store, fetch, BASE, END, 60), (6, 1))
        self.assertEqual(migrate(self.store, fetch, BASE, END, 60, True), (6, 0))
        self.assertEqual(migrate(self.store, fetch, END, END + 1, 60), (1, 1))
        self.compare_ql()

    def test_v2_resume(self):
        fetch = v2(REF2, "ha", ORG, TOKEN)
        self.assertEqual(migrate(self.store, fetch, BASE, END, 60), (6, 6))
        self.assertEqual(migrate(self.store, fetch, BASE, END, 60), (6, 0))
        self.compare_flux()
        self.store.write(f"W,entity_id=unexpected value=2 {BASE}".encode())
        with self.assertRaisesRegex(ValueError, "conflict"):
            migrate(self.store, fetch, BASE, END, 60)


if __name__ == "__main__":
    unittest.main()
