"""One disposable, durable replay. The working directory must be fresh scratch."""

import argparse
import ctypes
import fcntl
import os
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("version", type=str)
p.add_argument("rows", type=int, choices=[10**7, 10**8])
p.add_argument("trial", type=str)
p.add_argument(
    "--suite",
    choices=["standard", "sqlfirst", "jsonfirst", "sliced", "quantiles"],
    default="standard",
)
a = p.parse_args()
if not __debug__:
    p.error("run with assertions enabled")
if a.version == "tag" and a.suite == "quantiles":
    p.error("this comparison needs dataset SQL")

assert all(re.fullmatch(r"[a-z0-9_]+", s) for s in [a.version, a.trial])
root = Path.cwd()
if (
    not root.name.startswith("btdb-perfrun.")
    or root.stat().st_uid != os.getuid()
    or root.stat().st_mode & 0o077
):
    p.error("run in a private btdb-perfrun.* scratch directory")
lock = open("bench.lock", "a")
fcntl.flock(lock, fcntl.LOCK_EX)
assert shutil.disk_usage(root).free > 20 * 1024**3
os.environ.update(
    FIXTURE_LIB=str(root / "oracles.so"),
    REPLAY_FILTERS="1",
    REPLAY_MEMORY_MIB="4096",
    BT_BENCH_IMAGE="breakingit/breaktest-db-standalone:0.6.0",
)
# The original four-producer benchmark and its fixture are pinned in the report.
import request_filters as rf  # noqa: E402
import scale_request_stores as s  # noqa: E402

docker = s.docker
job = f"{a.trial}-{a.version}-{a.rows}"
binpath = root / a.version
if a.version != "tag":
    assert (
        binpath.is_file() and not binpath.is_symlink() and os.access(binpath, os.X_OK)
    )


def isolated(*args):
    if args[0] == "run":
        cmd = list(args)
        mount = cmd.index("--mount") + 1
        assert cmd[mount] == "type=volume,destination=/bench"
        cmd[mount] = f"type=bind,src={scratch},dst=/bench"
        opts = [
            "--pull=never",
            "--label",
            "comparison=" + root.name,
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--log-opt",
            "max-size=5m",
            "--entrypoint",
            "breaktest-db",
        ]
        if a.version != "tag":
            opts += [
                "--mount",
                f"type=bind,src={binpath},dst=/usr/local/bin/breaktest-db,readonly",
            ]
        cmd[1:1] = opts
        args = cmd
    return docker(*args)


s.docker = isolated


class Replay(s.Server):
    def ex(self, *args):
        if args[0] == "sync":
            assert args == ("sync", "-f", "/bench")
            # Do not sync unrelated data on the same filesystem.
            for folder, dirs, files in os.walk(scratch, topdown=False):
                for f in [*files, "."]:
                    fd = os.open(os.path.join(folder, f), os.O_RDONLY | os.O_NOFOLLOW)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
            return ""
        return super().ex(*args)

    def reads(self, prefix=""):
        if a.suite == "standard":
            for i in range(3):
                super().reads("" if i == 0 else f"r{i}_")
            return
        if a.suite == "quantiles":
            self.ranks()
            return
        clipped = a.suite == "sliced"
        start = self.n // 40 + 1337 if clipped else 0
        stop = self.n - self.n // 40 - 2937 if clipped else self.n
        lo = s.T * 10**6 + start * 1000
        hi = s.T * 10**6 + stop * 1000
        s.lib.window_totals.restype = ctypes.POINTER(ctypes.c_uint64)
        totals = s.lib.window_totals(start, stop)
        cases = list(rf.CASES)
        cases.append(
            (
                "changed",
                [rf.MEMBERS, ["location", "eq", "eu"], [rf.DURATION, "gt", 399]],
                rf.CASES[4][2].replace("199", "399"),
            )
        )
        order = [0, 3, 4, 6, 1, 2, 5] if clipped else [0, 3, 4, 1, 2, 5]
        for i in order:
            name, filters, where = cases[i]
            target = tuple(totals[i * 2 : i * 2 + 2])
            if clipped:
                where = f"time >= {lo} AND time < {hi} AND " + where
            for endpoint in (
                ["sql", "aggregate"] if a.suite == "sqlfirst" else ["aggregate", "sql"]
            ):
                if a.version == "tag" and endpoint == "sql":
                    continue

                def run_query():
                    latency = []
                    for _ in range(4):
                        t = time.perf_counter()
                        if endpoint == "aggregate":
                            values = self.bt(
                                "aggregate",
                                dict(
                                    table="samples",
                                    start=lo,
                                    end=hi,
                                    interval=10**15,
                                    filters=filters,
                                    use_rollups=False,
                                    aggregates=[
                                        ["count", rf.DURATION],
                                        ["sum", rf.DURATION],
                                    ],
                                ),
                            )
                        else:
                            values = self.bt(
                                "sql",
                                dict(
                                    sql="SELECT count(response_time), sum(response_time) FROM samples WHERE "
                                    + where
                                ),
                            )
                        latency.append(1000 * (time.perf_counter() - t))
                        rows = values["rows"]
                        if len(rows) != 1 or tuple(map(int, rows[0][-2:])) != target:
                            raise ValueError((endpoint, name, rows[:2], target))
                    return dict(latency_ms=latency, matched=target[0], sum_ms=target[1])

                self.measure(endpoint + "_" + name, run_query)

    def ranks(self):
        import math

        s.lib.tagged_histogram.restype = ctypes.POINTER(ctypes.c_uint64)
        for label in ("all", "combined"):
            hist = (
                s.expected_hist
                if label == "all"
                else s.np.ctypeslib.as_array(s.lib.tagged_histogram(), shape=(65536,))
            )
            sums = s.np.cumsum(hist)
            count = int(sums[-1])
            total = sum(i * int(n) for i, n in enumerate(hist))

            def at(k):
                return int(s.np.searchsorted(sums, k + 1))

            def percentile(p):
                pos = (count - 1) * p
                fraction = pos % 1
                return (
                    at(math.floor(pos)) * (1 - fraction) + at(math.ceil(pos)) * fraction
                )

            target = [
                count,
                count,
                total,
                at(0),
                at(count - 1),
                total / count,
                *[percentile(p) for p in (0.50, 0.95, 0.99)],
            ]
            key = "response_time"
            sql = "SELECT count(*), count(response_time), sum(response_time), min(response_time), max(response_time), avg(response_time), p50(response_time), p95(response_time), p99(response_time) FROM samples"
            q = dict(
                table="samples",
                start=s.T * 10**6,
                end=self.end * 10**6,
                interval=10**15,
                use_rollups=False,
                aggregates=[["count", "*"]]
                + [[op, key] for op in ("count", "sum", "min", "max", "avg")]
                + [["percentile", key, p] for p in (0.50, 0.95, 0.99)],
            )
            if label != "all":
                sql += " WHERE " + rf.CASES[4][2]
                q["filters"] = rf.CASES[4][1]
            for endpoint in ["sql", "aggregate"]:

                def read():
                    lat = []
                    for _ in range(5):
                        then = time.perf_counter()
                        result = self.bt(
                            endpoint, dict(sql=sql) if endpoint == "sql" else q
                        )
                        lat.append(1000 * (time.perf_counter() - then))
                        rows = result["rows"]
                        values = rows[0][-len(target) :]
                        assert (
                            len(rows) == 1
                            and len(values) == len(target)
                            and all(
                                math.isclose(x, y, rel_tol=1e-14)
                                for x, y in zip(values, target)
                            )
                        ), (rows[:2], target)
                    return dict(latency_ms=lat, reference=target)

                self.measure(endpoint + "_" + label, read)


def status(msg):
    with open("jobs", "a") as f:
        print(time.strftime("%FT%T%z"), job, msg, file=f, flush=True)


status("start")
try:
    with tempfile.TemporaryDirectory(dir=root, prefix="store-") as scratch:
        with open(job + ".jsonl", "x") as out, open(job + ".log", "x") as err:
            sys.stdout = out
            sys.stderr = err
            try:
                s.fixture(a.rows)
                Replay("bt", False, a.rows).run()
            finally:
                sys.stdout = sys.__stdout__
                sys.stderr = sys.__stderr__
except BaseException:
    status("failed")
    raise
status("passed")
