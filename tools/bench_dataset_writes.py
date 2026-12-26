"""Local replay of the December four-producer dataset workload.

Build tools/request_fixture.cpp as described in docs/optimization-audit.md.
The client includes encoding, bounded retry backoff and an explicit flush.
All database servers use disposable directories on the same local disk.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes as ct
import json
import os
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter, sleep
from unittest.mock import patch

from roundtrip import serve

ROUTE = "/datasets/scale/"
START = 1735689600 * 1000000
BATCH = 50000
TEXT = "run_id location transaction_name sampler_name".split()
FIELDS = "failed request_size response_size response_code response_connect_time response_latency response_time".split()
SCHEMA = (
    [["time", "timestamp_us", False]]
    + [[k, "text", False] for k in TEXT]
    + [[k, "int64", False] for k in FIELDS]
)


def prepare(path, rows):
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
    def write(post, worker):
        retries = total = 0
        length = ct.c_int()
        for start in range(worker * BATCH, args.rows, args.writers * BATCH):
            ptr = lib.encode_batch(
                {"json": 0, "plain": 5, "zstd": 6}[fmt],
                0,
                start,
                start + BATCH,
                ct.byref(length),
            )
            if not ptr or length.value <= 0:
                raise RuntimeError("Cannot encode frame. Build with BT_COLUMNS_ZSTD.")
            body = ct.string_at(ptr, length.value)
            total += len(body)
            for attempt in range(25):
                try:
                    reply = post(ROUTE + "append", body)
                    if reply["accepted"] != BATCH or bool(reply.get("durable")) != (
                        mode != "buffered"
                    ):
                        raise ValueError(reply)
                    break
                except RuntimeError as err:
                    if err.args[0][1] != 429 or attempt == 24:
                        raise
                    retries += 1
                    sleep(0.001 * 2 ** min(attempt, 4))
        return retries, total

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
        tempfile.TemporaryDirectory() as root,
        patch.dict(os.environ, BREAKTEST_DB_DIRECT_COMMIT=str(int(mode == "direct"))),
    ):
        with (
            # Full 100M-row scans can exceed the normal 15s loopback timeout.
            serve(binary, root, timeout=120) as post,
            ThreadPoolExecutor(max_workers=args.writers) as pool,
        ):
            post(ROUTE + "create", spec)
            start = perf_counter()
            jobs = [pool.submit(write, post, i) for i in range(args.writers)]
            retries, wire = zip(*(task.result() for task in jobs))
            ack = perf_counter()
            post(ROUTE + "flush")
            drain = perf_counter()
            times = []
            for _ in range(1 + args.reads):
                before = perf_counter()
                result = post(ROUTE + "aggregate", query)
                times.append(1000 * (perf_counter() - before))
                check(result)
        size = sum(
            p.stat().st_size for p in Path(root, ".datasets").rglob("*") if p.is_file()
        )
        return dict(
            build=build,
            mode=mode,
            format=fmt,
            writers=args.writers,
            rows=args.rows,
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
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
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
        choices=["buffered", "wal", "direct"],
        default=["buffered", "wal", "direct"],
    )
    args = parser.parse_args()
    if (
        not 1 <= args.writers <= 64
        or not 1 <= args.rows <= 1_000_000_000
        or args.rows % (args.writers * BATCH)
        or min(args.reads, args.rounds) < 1
    ):
        parser.error(
            "Use 1-64 writers, positive counts and a multiple of 50000 rows per writer up to 1B total"
        )
    lib, expected = prepare(args.fixture, args.rows)
    cases = []
    for fmt in args.formats:
        for mode in args.modes:
            if fmt == "json" and mode != "direct":
                cases.append((args.baseline, "v040", mode, fmt))
            cases.append((args.candidate, "candidate", mode, fmt))
    for r in range(args.rounds):
        for case in cases:
            result = trial(*case, args, lib, expected)
            print(json.dumps(dict(round=r + 1, **result)), flush=True)
        cases = cases[1:] + cases[:1]


if __name__ == "__main__":
    main()
