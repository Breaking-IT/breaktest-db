"""Reproducible, disposable Home Assistant workload for InfluxDB and btdb."""

import argparse
import concurrent.futures
import contextlib
import csv
import functools
import hashlib
import http.client
import io
import json
from pathlib import Path
import random
import secrets
import subprocess
import tempfile
import threading
import time
import traceback
import urllib.parse
from .store import PROFILE, route
from .timestamps import SECOND, stamp, nanos as parse_nanos

nanos = functools.lru_cache(maxsize=20000)(parse_nanos)
HOUR = 3600 * SECOND
HOURS = 730 * 24
END = 1767225600 * SECOND  # 2026-01-01 UTC
START = END - HOURS * HOUR
SIZE = 64
NAMES = ("temperature", "humidity", "energy", "mode")
MEASURE = ("°C", "%", "kWh", "state")
CASES = [
    ("temperature_last_1h", 0, "last", 1),
    ("temperature_first_1d", 0, "first", 24),
    ("temperature_mean_1d", 0, "mean", 24),
    ("temperature_min_30d", 0, "min", 720),
    ("temperature_max_30d", 0, "max", 720),
    ("humidity_mean_30d", 1, "mean", 720),
    ("mode_last_30d", 3, "last", 720),
    ("energy_last_2y", 2, "last", HOURS),
    ("temperature_count_2y", 0, "count", HOURS),
    ("temperature_sum_2y", 0, "sum", HOURS),
    ("temperature_mean_2y", 0, "mean", HOURS),
    ("temperature_daily_mean_30d", 0, "window", 720),
]
IMAGES = {
    "influx1": "influxdb:1.8.10",
    "influx2": "influxdb:2.7.12",
    "btdb1": "btdb-ha-bench:d350ac2",
    "btdb2": "btdb-ha-bench:d350ac2",
}


def entity(i):
    return f"{NAMES[i%4]}_{i//4:02d}"


def value(h, i):
    room = i // 4
    if i % 4 == 0:
        return (160 + (h * 13 + room * 31 + (h // 24) % 31) % 140) / 10
    if i % 4 == 1:
        return (300 + (h * 79 + room * 19) % 560) / 10
    if i % 4 == 2:
        return (h * 31 + room * 907) / 100
    return ("idle", "heating", "cooling")[(h + room) % 3]


def tick(h):
    return START + h * HOUR + 123456000


def batches(first, hours, width):
    heads = [
        f"{MEASURE[i%4]},domain=sensor,entity_id={entity(i)},friendly_name={NAMES[i%4].title()}\\ {i//4:02d} "
        + ("state=" if i % 4 == 3 else "value=")
        for i in range(SIZE)
    ]
    buf = []
    for h in range(first, first + hours):
        for i, head in enumerate(heads):
            v = value(h, i)
            text = f'"{v}"' if isinstance(v, str) else str(v)
            buf.append(f"{head}{text} {tick(h)}\n")
        if len(buf) >= width:
            yield "".join(buf).encode()
            buf.clear()
    if buf:
        yield "".join(buf).encode()


def query(api, i, fn, hours, stop=END):
    start = stop - hours * HOUR
    field = "state" if i % 4 == 3 else "value"
    measurement = MEASURE[i % 4]
    if api == 1:
        expr = field if fn == "raw" else f'{("mean" if fn=="window" else fn)}({field})'
        statement = f'select {expr} as value from "{measurement}" where "entity_id" = \'{entity(i)}\' and time >= {start} and time < {stop}'
        if fn == "window":
            statement += " group by time(1d) fill(none)"
        return (
            "GET",
            "/query?" + urllib.parse.urlencode(dict(db="ha", epoch="ns", q=statement)),
            None,
        )
    statement = (
        f'from(bucket:"ha") |> range(start: {stamp(start)}, stop: {stamp(stop)})'
        f' |> filter(fn: (r) => r._measurement == "{measurement}" and r._field == "{field}" and r.entity_id == "{entity(i)}")'
    )
    if fn == "window":
        statement += " |> aggregateWindow(every: 1d, fn: mean, createEmpty: false)"
    elif fn != "raw":
        statement += f' |> {fn}(column: "_value")'
    body = json.dumps(
        {
            "type": "flux",
            "query": statement,
            "dialect": {"annotations": ["datatype", "group", "default"]},
        }
    ).encode()
    return ("POST", "/api/v2/query?org=home", body)


def decode(api, buf):
    if api == 1:
        obj = json.loads(buf)["results"][0]
        if "error" in obj:
            raise ValueError(obj["error"])
        (series,) = obj["series"]
        if series["columns"] != ["time", "value"]:
            raise ValueError(series["columns"])
        return series["values"]
    result = []
    header = None
    for row in csv.reader(io.StringIO(buf.decode(), newline="")):
        if not row:
            continue
        if row[0] == "#datatype":
            kinds = row
            header = None
        elif row[0].startswith("#"):
            continue
        elif header is None:
            header = row
            j = row.index("_value")
            t = row.index("_time") if "_time" in row else None
            convert = {
                "double": float,
                "long": int,
                "unsignedLong": int,
                "string": str,
            }[kinds[j]]
        else:
            result.append([nanos(row[t]) if t is not None else None, convert(row[j])])
    if not result:
        raise ValueError("empty Flux result")
    return result


def docker(*args):
    # Avoid logging the full create command with its temporary credentials.
    result = subprocess.run(["docker", *args], text=True, stdout=subprocess.PIPE)
    if result.returncode:
        raise RuntimeError(f"docker {args[0]} exited with {result.returncode}")
    return result.stdout.strip()


def stats(cid):
    report = docker(
        "exec",
        cid,
        "sh",
        "-c",
        "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.stat; cat /sys/fs/cgroup/memory.peak",
    )
    lines = report.splitlines()
    st = dict(line.split() for line in lines[:-1])
    return {
        "cpu": int(st["usage_usec"]) / 1e6,
        "anon": int(st["anon"]),
        "file": int(st["file"]),
        "peak": int(lines[-1]),
    }


class Client:
    def __init__(self, db):
        self.db = db
        self.http = http.client.HTTPConnection("127.0.0.1", db.port, timeout=60)

    def call(self, method, path, body=None, token=None):
        headers = {
            "Authorization": "Token " + (token or self.db.reader),
            "Content-Type": "application/json",
            "Accept-Encoding": "identity",
        }
        if path.startswith(("/write?", "/api/v2/write?")):
            headers["Content-Type"] = "text/plain"
        if path.startswith("/datasets/") or path == "/ready":
            headers["Authorization"] = "Bearer " + self.db.admin
        if path.startswith("/api/v2/query"):
            headers["Accept"] = "application/csv"
        t = time.perf_counter_ns()
        self.http.request(method, path, body, headers)
        r = self.http.getresponse()
        data = r.read()
        ms = (time.perf_counter_ns() - t) / 1e6
        if r.status not in (200, 204):
            raise RuntimeError((r.status, path[:70], data[:240]))
        return ms, data

    def write(self, buf):
        path = (
            "/write?db=ha&precision=ns"
            if self.db.api == 1
            else "/api/v2/write?bucket=ha&org=home&precision=ns"
        )
        return self.call("POST", path, buf, self.db.writer)[0]


class Database:
    def __init__(self, name):
        self.name = name
        self.native = name.startswith("btdb")
        self.api = int(name[-1])
        self.admin = secrets.token_hex(24)
        self.writer = secrets.token_hex(24)
        self.reader = secrets.token_hex(24) if self.native else self.writer
        self.root = (
            "/data"
            if self.native
            else ("/var/lib/influxdb" if self.api == 1 else "/var/lib/influxdb2")
        )
        self.inner = 8099 if self.native else 8086

    @contextlib.contextmanager
    def running(self):
        env = {}
        args = []
        if self.native:
            env.update(
                BREAKTEST_DB_ADMIN_TOKEN=self.admin,
                BREAKTEST_DB_DATASET_READ_TOKEN=self.reader,
                BREAKTEST_DB_INFLUX_BUCKET="ha",
                BREAKTEST_DB_INFLUX_QUERY_DATASET="ha",
                HA_WRITE_TOKEN=self.writer,
                BREAKTEST_DB_INFLUX_ROUTES="/routes.json",
            )
            args = ["serve", "/data", "0.0.0.0:8099"]
        elif self.api == 1:
            env.update(
                INFLUXDB_DB="ha",
                INFLUXDB_REPORTING_DISABLED="true",
                INFLUXDB_MONITOR_STORE_ENABLED="false",
                INFLUXDB_DATA_CACHE_SNAPSHOT_WRITE_COLD_DURATION="5s",
                INFLUXDB_HTTP_LOG_ENABLED="false",
            )
        else:
            env.update(
                DOCKER_INFLUXDB_INIT_MODE="setup",
                DOCKER_INFLUXDB_INIT_USERNAME="homeassistant",
                DOCKER_INFLUXDB_INIT_PASSWORD=self.admin,
                DOCKER_INFLUXDB_INIT_ORG="home",
                DOCKER_INFLUXDB_INIT_BUCKET="ha",
                DOCKER_INFLUXDB_INIT_ADMIN_TOKEN=self.writer,
                INFLUXD_REPORTING_DISABLED="true",
                INFLUXD_STORAGE_CACHE_SNAPSHOT_WRITE_COLD_DURATION="5s",
            )
        if not self.native:
            env["GOMAXPROCS"] = "2"
        opts = [arg for k, v in env.items() for arg in ("-e", k + "=" + v)]
        self.cid = docker(
            "create",
            "--cpus=2",
            "--memory=2g",
            "--memory-swap=2g",
            "--volume",
            self.root,
            "-p",
            f"127.0.0.1::{self.inner}",
            *opts,
            IMAGES[self.name],
            *args,
        )
        try:
            if self.native:
                with tempfile.TemporaryDirectory() as tmp:
                    p = Path(tmp) / "routes.json"
                    p.write_text(json.dumps(route("ha")))
                    docker("cp", str(p), self.cid + ":/routes.json")
            self.ready()
            if self.native:
                Client(self).call(
                    "POST", "/datasets/ha/create", json.dumps(PROFILE).encode()
                )
            time.sleep(1)
            yield self
        finally:
            docker("rm", "-fv", self.cid)

    def ready(self, restart=False):
        docker("restart" if restart else "start", self.cid)
        self.port = int(docker("port", self.cid, f"{self.inner}/tcp").split(":")[-1])
        for _ in range(120):
            try:
                c = Client(self)
                if self.native:
                    c.call("POST", "/ready", b"{}")
                elif self.api == 1:
                    if b'"ha"' not in c.call("GET", "/query?q=SHOW%20DATABASES")[1]:
                        raise ValueError()
                elif not json.loads(c.call("GET", "/api/v2/buckets?name=ha")[1])[
                    "buckets"
                ]:
                    raise ValueError()
                return
            except (OSError, http.client.HTTPException, ValueError, RuntimeError):
                time.sleep(0.25)
        raise RuntimeError("startup timeout: " + self.name)

    def disk(self):
        return int(docker("exec", self.cid, "du", "-sk", self.root).split()[0]) * 1024


def phase(db, work):
    """Read cgroup counters outside the client wall-clock interval."""
    before = stats(db.cid)
    start = time.perf_counter()
    latencies = work()
    elapsed = time.perf_counter() - start
    after = stats(db.cid)
    result = dict(
        seconds=elapsed,
        cpu_s=after["cpu"] - before["cpu"],
        before=before,
        after=after,
        ms=latencies,
    )
    print(
        "  phase",
        round(elapsed, 3),
        "s, cpu",
        round(result["cpu_s"], 3),
        "s, anon MiB",
        round(after["anon"] / 2**20, 2),
    )
    return result


def run(db, initial, live, rounds, out):
    specs = {key: query(db.api, i, fn, hours) for key, i, fn, hours in CASES}
    data = {
        "image": IMAGES[db.name],
        "rounds": rounds,
        "points": HOURS * SIZE,
        "bytes": sum(map(len, initial)),
        "input_sha256": hashlib.sha256(b"".join(initial)).hexdigest(),
        "disk_empty": db.disk(),
    }

    def save():
        (out / (db.name + ".json")).write_text(json.dumps(data))

    c = Client(db)
    print("  loading")
    data["load"] = phase(db, lambda: [c.write(buf) for buf in initial])
    save()
    # Let the five-second InfluxDB cold snapshot timer fire before restart.
    time.sleep(10)
    data["disk_loaded"] = db.disk()
    db.ready(True)
    time.sleep(4)
    data["disk_restarted"] = db.disk()
    print("  disk", data["disk_loaded"], data["disk_restarted"])
    c = Client(db)
    baseline = {}
    data["responses"] = {}
    for key, spec in specs.items():
        print("  warm", key, end=" ")
        ms, buf = c.call(*spec)
        baseline[key] = buf
        rows = decode(db.api, buf)
        data["responses"][key] = buf.decode()
        print(round(ms, 2), "ms", len(rows), rows[0])
    save()

    # The writer appends only outside these fixed ranges. Every read must
    # reproduce the warm-up result, even if the server changes serialization.
    def read(client, key):
        ms, buf = client.call(*specs[key])
        if buf != baseline[key] and decode(db.api, buf) != decode(
            db.api, baseline[key]
        ):
            raise ValueError((key, buf[:500]))
        return ms

    def reads():
        rng = random.Random(42)
        times = {k: [] for k in specs}
        for n in range(rounds):
            for key in rng.sample(list(specs), len(specs)):
                times[key].append(read(c, key))
            if (n + 1) % 20 == 0:
                print("  round", n + 1)
        return times

    data["reads"] = phase(db, reads)
    save()

    def mixed():
        # Pair consecutive queries with a batch so neither side can run ahead.
        barrier = threading.Barrier(3, timeout=90)

        def worker(n):
            client = Client(db)
            lat = []
            try:
                for j, buf in enumerate(live):
                    key = CASES[(2 * j + n - 1) % len(CASES)][0]
                    barrier.wait()
                    lat.append(read(client, key) if n else client.write(buf))
            except BaseException:
                barrier.abort()
                raise
            return lat

        with concurrent.futures.ThreadPoolExecutor(3) as pool:
            writes, a, b = pool.map(worker, range(3))
        return {"reads": a + b, "writes": writes}

    print("  mixed")
    data["mixed"] = phase(db, mixed)
    save()
    c = Client(db)
    print("  verifying all points")
    bad = 0
    count = 0
    for i in range(SIZE):
        rows = decode(
            db.api, c.call(*query(db.api, i, "raw", HOURS + 400, END + 400 * HOUR))[1]
        )
        count += len(rows)
        if len(rows) != HOURS + 400:
            raise ValueError((i, len(rows)))
        for h, (t, v) in enumerate(rows):
            if t != tick(h) or v != value(h, i):
                if not bad:
                    print("  first mismatch", i, h, t, v, tick(h), value(h, i))
                bad += 1
    data.update(verified=count, mismatches=bad)
    print("  checked", count, "mismatches", bad)
    save()
    if bad:
        raise ValueError(f"{bad} incorrect raw samples")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--servers",
        nargs="+",
        choices=list(IMAGES),
        default=["influx1", "btdb1", "btdb2", "influx2"],
    )
    parser.add_argument("--rounds", type=int, default=100)
    parser.add_argument("--output", type=Path, default=Path("target/h2h"))
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    args.output.mkdir(parents=True, exist_ok=True)
    initial = list(batches(0, HOURS, 1024))
    live = list(batches(HOURS, 400, 256))
    errors = []
    for name in args.servers:
        print(name, time.ctime())
        try:
            with Database(name).running() as db:
                run(db, initial, live, args.rounds, args.output)
        except Exception:
            traceback.print_exc()
            errors.append(name)
    if errors:
        raise SystemExit("Failed: " + ", ".join(errors))


if __name__ == "__main__":
    main()
