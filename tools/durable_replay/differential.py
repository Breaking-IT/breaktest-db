"""Check SQL and native JSON against independent results across a process crash."""

import argparse
import collections
import math
import pathlib
import random
import tempfile

from roundtrip import serve


def fixture(r, n):
    rows = [
        [
            j * 50 + r.randrange(62),
            r.choice(["north", "east", "west", "south", None]),
            r.choice(["red", "blue", "pink"]),
            r.randrange(1533),
            None if j % 7 == 0 else r.randrange(984),
        ]
        for j in range(n)
    ]
    rows[80000:80080] = rows[80000:80080][::-1]
    rows.extend([[r.randrange(8_000_000), "east", "blue", 80, 6] for j in range(537)])
    return rows


def check(post, rows, r):
    queries = 0
    for step in range(36):
        lo, hi = (
            (0, 9_000_000)
            if step % 2 == 0
            else (r.randrange(2000000), r.randrange(6000000, 8_000_000))
        )
        stop = r.randrange(8, 983)
        conds = [
            ([], lambda row: True, ""),
            (
                [["zone", "in", ["east", "south"]]],
                lambda row: row[1] in ("east", "south"),
                "zone IN ('east','south')",
            ),
            (
                [["team", "eq", "blue"], ["zone", "eq", "east"], ["delay", "gt", stop]],
                lambda row: row[1] == "east" and row[2] == "blue" and row[3] > stop,
                f"zone='east' AND team='blue' AND delay>{stop}",
            ),
            (
                [["zone", "ne", "south"]],
                lambda row: row[1] is not None and row[1] != "south",
                "zone!='south'",
            ),
            ([["delay", "lt", stop]], lambda row: row[3] < stop, f"delay<{stop}"),
            (
                [["zone", "starts_with", "e"]],
                lambda row: row[1] == "east",
                "zone LIKE 'e%'",
            ),
        ]
        cond, select, clause = conds[step % len(conds)]
        i = 4 if step % 3 == 0 else 3
        key = ["delay", "extra"][i - 3]
        if cond and cond[-1][0] == "delay":
            i, key = 3, "delay"
        base = dict(table="events", start=lo, end=hi, interval=10**9, use_rollups=False)
        if cond:
            base["filters"] = cond
        filtered = [row for row in rows if lo <= row[0] < hi and select(row)]
        assert filtered
        nums = sorted(row[i] for row in filtered if row[i] is not None)

        def quant(p):
            z = (len(nums) - 1) * p
            frac = z % 1
            return nums[math.floor(z)] * (1 - frac) + nums[math.ceil(z)] * frac

        expected = [
            len(filtered),
            len(nums),
            sum(nums),
            sum(nums) / len(nums),
            min(nums),
            max(nums),
            quant(0.5),
            quant(0.95),
            quant(0.99),
        ]
        aggs = (
            [["count", "*"]]
            + [[op, key] for op in ("count", "sum", "avg", "min", "max")]
            + [["percentile", key, p] for p in (0.5, 0.95, 0.99)]
        )
        request = dict(base, aggregates=aggs)
        sql = (
            f"SELECT count(*),count({key}),sum({key}),avg({key}),min({key}),max({key}),p50({key}),p95({key}),p99({key}) FROM events WHERE time>={lo} AND time<{hi}"
            + (" AND " + clause if clause else "")
        )
        for path, q in [
            ("aggregate", request),
            ("aggregate", dict(request, use_block_stats=False)),
            ("sql", dict(sql=sql)),
        ]:
            result = post("/datasets/mixed/" + path, q)["rows"]
            queries += 1
            assert (
                len(result) == 1
                and len(result[0]) >= 9
                and all(
                    math.isclose(x, y, rel_tol=1e-12)
                    for x, y in zip(result[0][-9:], expected)
                )
            ), (q, result, expected)
        bucket = r.choice([60_000, 510_000, 5000000, 10**9])
        origin = r.randrange(1000)
        counts = collections.defaultdict(list)
        for t, zone, team, delay, extra in filtered:
            counts[(t - (t - origin) % bucket, zone)].append(delay)
        reference = {
            k: [len(values), sum(values), sum(values) / len(values)]
            for k, values in counts.items()
        }
        for stats in (True, False):
            request = dict(
                base,
                aggregates=[["count", "*"], ["sum", "delay"], ["avg", "delay"]],
                group_by=["zone"],
                interval=bucket,
                origin=origin,
                use_block_stats=stats,
            )
            got = post("/datasets/mixed/aggregate", request)["rows"]
            queries += 1
            assert (
                len(got) == len(reference)
                and {(v[0], v[1]): v[2:] for v in got} == reference
            ), (request, got[:1], list(reference.items())[:1])
    return queries


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=pathlib.Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with assertions enabled")
    binary = args.binary.resolve(strict=True)
    r = random.Random(30131)
    n = 163840
    rows = fixture(r, n)
    queries_start = r.getstate()
    with tempfile.TemporaryDirectory() as work:
        with serve(binary, pathlib.Path(work), crash=True) as post:
            post(
                "/datasets/mixed/create",
                dict(
                    version=1,
                    lifecycle="continuous",
                    settings=dict(
                        flush_ms=600000,
                        flush_rows=1000000,
                        flush_bytes=64 << 20,
                        durable_writes=True,
                        partition="year",
                        max_block_rows=512,
                    ),
                    tables=dict(
                        events=[
                            ["time", "timestamp_us", False],
                            ["zone", "text", True],
                            ["team", "text", False],
                            ["delay", "int32", False],
                            ["extra", "int64", True],
                        ]
                    ),
                ),
            )
            for k in range(0, n, 8192):
                post(
                    "/datasets/mixed/append",
                    dict(table="events", rows=rows[k : k + 8192]),
                )
            post("/datasets/mixed/flush")
            post("/datasets/mixed/append", dict(table="events", rows=rows[n:]))
            total = check(post, rows, r)
        with serve(binary, pathlib.Path(work)) as post:
            post("/datasets/mixed/flush")
            # First repeat the very same queries against recovered data,
            # then try another set of thresholds, windows and origins.
            r.setstate(queries_start)
            total += check(post, rows, r)
            total += check(post, rows, r)
    print(total, "queries checked across restart")


if __name__ == "__main__":
    main()
