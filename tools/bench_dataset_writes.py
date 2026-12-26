"""Local replay of the December four-producer dataset workload.

Build tools/request_fixture.cpp as described in docs/optimization-audit.md.
The client includes encoding, bounded retry backoff and an explicit flush.
Servers run in fresh native temporary directories or Docker volumes.
--paired compares a pre-optimization build against the current one. Without
it, the baseline is v0.4.0, used only for the supported JSON control.
Reported throughput includes encoding. Append p95 excludes encoding and
includes any backoff. Resource counters stop before read validation.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes as ct
import json
import os
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter, process_time, sleep
from unittest.mock import patch

from docker_bench import delta, docker_serve, docker_volume, snapshot, stored_bytes
from roundtrip import serve

ROUTE = "/datasets/scale/"
START = 1735689600 * 1000000
TEXT = "run_id location transaction_name sampler_name".split()
FIELDS = "failed request_size response_size response_code response_connect_time response_latency response_time".split()
SCHEMA = (
    [["time", "timestamp_us", False]]
    + [[k, "text", False] for k in TEXT]
    + [[k, "int64", False] for k in FIELDS]
)


def prepare(path, rows):
    if rows < 1000 or rows % 1000:
        raise ValueError("the fixture stores counters per complete 1,000-row second")
    lib = ct.CDLL(str(path.resolve()))
    lib.init_fixture.restype = ct.POINTER(ct.c_uint64)
    lib.fixture_stats.restype = ct.POINTER(ct.c_int64)
    lib.encode_batch.restype = ct.c_void_p
    lib.init_fixture(rows)
    stats = lib.fixture_stats()
    # Four counters for each of twenty samplers in each simulated second.
    expected = [[0] * 4 for _ in range(20)]
    for i in range(rows // 1000 * 20):
        for j in range(4):
            expected[i % 20][j] += stats[i * 4 + j]
    assert sum(row[0] for row in expected) == rows
    return lib, expected


def trial(binary, build, mode, fmt, args, lib, expected):
    env = {
        "BREAKTEST_DB_DIRECT_COMMIT": str(int(mode.startswith("direct"))),
        "BREAKTEST_DB_WAL_GROUP": str(int(mode == "grouped")),
        "BREAKTEST_DB_DIRECT_SYNC": "serial" if mode == "direct-serial" else "parallel",
        "BREAKTEST_DB_DIRECT_GATHER_US": str(args.gather_us),
    }
    if mode.startswith("direct"):
        flags = {
            "baseline": ("0", "0", "0"),
            "current": ("1", "1", "0"),
            "candidate": (args.delta, args.rollups, args.accumulate),
        }[build]
        for key, value in zip(("DELTA", "ROLLUPS", "ACCUMULATE"), flags):
            if value is not None:
                env["BREAKTEST_DB_DIRECT_" + key] = value
    docker = args.runtime == "docker"

    def write(post, worker):
        latencies = []
        retries = total = 0
        length = ct.c_int()
        for start in range(worker * args.batch, args.rows, args.writers * args.batch):
            ptr = lib.encode_batch(
                {"json": 0, "plain": 5, "zstd": 6}[fmt],
                0,
                start,
                start + args.batch,
                ct.byref(length),
            )
            if not ptr or length.value <= 0:
                raise RuntimeError("Cannot encode frame. Build with BT_COLUMNS_ZSTD.")
            body = ct.string_at(ptr, length.value)
            total += len(body)
            sent = perf_counter()
            for attempt in range(25):
                try:
                    reply = post(ROUTE + "append", body)
                    if reply["accepted"] != args.batch or bool(reply.get("durable")) != (
                        mode != "buffered"
                    ):
                        raise ValueError(reply)
                    break
                except RuntimeError as err:
                    if err.args[0][1] != 429 or attempt == 24:
                        raise
                    retries += 1
                    sleep(0.001 * 2 ** min(attempt, 4))
            latencies.append(1000 * (perf_counter() - sent))
        return retries, total, latencies

    spec = dict(
        version=1,
        lifecycle="continuous",
        tables={"samples": SCHEMA},
        settings=dict(
            partition="year",
            flush_rows=150000,
            flush_ms=60000,
            flush_bytes=60 << 20,
            durable_writes=mode != "buffered",
        ),
    )
    query = dict(
        table="samples",
        start=START,
        end=START + args.rows * 1000,
        interval=10**12,
        group_by=["sampler_name"],
        use_rollups=False,
        aggregates=[
            ["count", "*"],
            ["sum", "failed"],
            ["sum", "response_time"],
            ["sum", "response_size"],
        ],
    )

    def check(answer):
        groups = [[0] * 4 for _ in range(20)]
        for _, name, *numbers in answer["rows"]:
            k = int(name.removeprefix("api"))
            assert name == f"api{k:02}" and 0 <= k < 20
            for i, v in enumerate(numbers):
                groups[k][i] += v
        if groups != expected:
            raise ValueError((groups, expected))

    with (
        docker_volume() if docker else tempfile.TemporaryDirectory() as root,
        patch.dict(os.environ, env),
    ):
        with (
            # Full 100M-row scans can exceed the normal 15s loopback timeout.
            (
                docker_serve(binary, root, env=env, timeout=120)
                if docker
                else serve(binary, root, timeout=120)
            ) as post,
            ThreadPoolExecutor(max_workers=args.writers) as pool,
        ):
            post(ROUTE + "create", spec)
            initial = snapshot(post)
            cpu = process_time()
            start = perf_counter()
            jobs = [pool.submit(write, post, i) for i in range(args.writers)]
            retries, wire, durations = zip(*(task.result() for task in jobs))
            ack = perf_counter()
            post(ROUTE + "flush")
            drain = perf_counter()
            client = process_time() - cpu
            counters = delta(initial, snapshot(post))
            size = stored_bytes(post, ".datasets", root=root)
            publications = post(ROUTE + "status")["generations"]
            times = []
            for _ in range(1 + args.reads):
                before = perf_counter()
                result = post(ROUTE + "aggregate", query)
                times.append(1000 * (perf_counter() - before))
                check(result)
        latencies = sorted(v for worker in durations for v in worker)
        return dict(
            runtime=args.runtime,
            delta=env.get("BREAKTEST_DB_DIRECT_DELTA"),
            rollups=env.get("BREAKTEST_DB_DIRECT_ROLLUPS"),
            accumulate=env.get("BREAKTEST_DB_DIRECT_ACCUMULATE"),
            gather_us=args.gather_us if mode.startswith("direct") else None,
            client_cpu_s=round(client, 4),
            append_p95_ms=round(latencies[(len(latencies) * 95 - 1) // 100], 3),
            **counters,
            build=build,
            mode=mode,
            format=fmt,
            writers=args.writers,
            rows=args.rows,
            batch=args.batch,
            publications=publications,
            ack_rows_s=round(args.rows / (ack - start)),
            flush_ms=round(1000 * (drain - ack), 3),
            rows_s=round(args.rows / (drain - start)),
            retries=sum(retries),
            wire_bytes=sum(wire),
            stored_bytes=size,
            group_ms=round(median(times[1:]), 3),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    parser.add_argument("--runtime", choices=["native", "docker"], default="native")
    parser.add_argument(
        "--paired",
        action="store_true",
        help="compare baseline in each pre-existing mode, or only direct modes with --current-direct",
    )
    parser.add_argument("--current-direct", metavar="PATH_OR_IMAGE",
                        help="include the current direct build with delta catalogs and consolidated rollups")
    parser.add_argument("--accumulate", choices=["0", "1"], help="override ingestion-time rollup accumulation on the candidate")
    parser.add_argument("--delta", choices=["0", "1"], help="override incremental direct catalogs on the candidate")
    parser.add_argument("--rollups", choices=["0", "1"], help="override direct rollup consolidation on the candidate")
    parser.add_argument("--gather-us", type=int, default=250)
    parser.add_argument("--batch", type=int, default=50000)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--rows", type=int, default=4_000_000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--reads", type=int, default=3)
    parser.add_argument(
        "--formats",
        nargs="+",
        choices=["json", "plain", "zstd"],
        default=["json", "zstd"],
    )
    parser.add_argument(
        "--modes",
        nargs="+",
        choices=["buffered", "wal", "direct", "grouped", "direct-serial"],
        default=["buffered", "wal", "direct"],
    )
    args = parser.parse_args()
    if (
        not 0 <= args.gather_us <= 2000
        or not 1 <= args.writers <= 64
        or not 1 <= args.rows <= 1_000_000_000
        or not 1 <= args.batch <= 65536
        or args.rows % 1000
        or args.rows % (args.writers * args.batch)
        or min(args.reads, args.rounds) < 1
    ):
        parser.error(
            "Use 1-64 writers, 0-2000 gather microseconds, 1-65536 rows per batch and up to 1B rows divisible by both 1000 and writers × batch"
        )
    lib, expected = prepare(args.fixture, args.rows)
    cases = []
    for fmt in args.formats:
        for mode in args.modes:
            if mode.startswith("direct"):
                if args.paired:
                    cases.append((args.baseline, "baseline", mode, fmt))
                if args.current_direct:
                    cases.append((args.current_direct, "current", mode, fmt))
            elif mode in ("buffered", "wal") and not args.current_direct:
                if args.paired:
                    cases.append((args.baseline, "baseline", mode, fmt))
                elif fmt == "json":
                    cases.append((args.baseline, "v040", mode, fmt))
            cases.append((args.candidate, "candidate", mode, fmt))
    for r in range(args.rounds):
        for case in cases:
            result = trial(*case, args, lib, expected)
            print(json.dumps(dict(round=r + 1, **result)), flush=True)
        cases = cases[1:] + cases[:1]


if __name__ == "__main__":
    main()
