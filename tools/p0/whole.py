"""Cross-check all fields and percentile ranks independently of engine state."""

import json
import math
import random
import sqlite3
import sys
from bisect import bisect_right
from itertools import accumulate

from check import timed, verify
from lab import B, Lab, T, cols, emit, root


def run(db, ref, oracle):
    n = len(ref)
    keys = [x[0] for x in cols[5:]]
    expected = oracle["groups"]
    h = sorted((int(i), c) for i, c in oracle["hist"].items())
    counts = list(accumulate(c for i, c in h))
    assert counts[-1] == n * 10000 == sum(r[0] for r in expected)
    assert (
        sum(i * c for i, c in h)
        == sum(r[-1] for r in expected)
        == sum(r[1] for r in ref)
    )

    def rank(p):
        pos = (counts[-1] - 1) * p
        a = h[bisect_right(counts, math.floor(pos))][0]
        b = h[bisect_right(counts, math.ceil(pos))][0]
        return a + (b - a) * (pos % 1)

    truth = [
        [
            counts[-1],
            sum(i * c for i, c in h),
            h[0][0],
            h[-1][0],
            rank(0.5),
            rank(0.95),
            rank(0.99),
        ]
    ]
    base = dict(
        table="samples", start=T, end=T + n * B, interval=10**15, use_rollups=False
    )
    k = "response_time"
    q = dict(
        base,
        aggregates=[["count", "*"], ["sum", k], ["min", k], ["max", k]]
        + [["percentile", k, x] for x in (0.5, 0.95, 0.99)],
    )
    expr = "count(*),sum(response_time),min(response_time),max(response_time),p50(response_time),p95(response_time),p99(response_time)"
    for path, body in [
        ("sql", dict(sql="SELECT " + expr + " FROM samples")),
        ("aggregate", q),
    ]:
        rows = timed(db, path, body, "ranks")
        verify([row[-7:] for row in rows], truth, path)
    emit("ranks_verified", expected=truth)
    truth = [[f"api{i:02}"] + row for i, row in enumerate(expected)]
    expr = "sampler_name,count(*)," + ",".join(f"sum({k})" for k in keys)
    sql = "SELECT " + expr + " FROM samples GROUP BY sampler_name"
    q = dict(
        base,
        group_by=["sampler_name"],
        aggregates=[["count", "*"]] + [["sum", k] for k in keys],
    )
    for path, body in [("aggregate", q), ("sql", dict(sql=sql))]:
        rows = timed(db, path, body, "groups")
        verify(sorted(row[-9:] for row in rows), truth, path)
    emit("groups_verified", groups=len(truth), rows=n * 10000)
    # Bound independent SQL memory by using per-batch additive facts.
    con = sqlite3.connect(":memory:")
    con.execute(
        "CREATE TABLE chunks (id INTEGER PRIMARY KEY, errors INTEGER, elapsed INTEGER, bytes INTEGER, matched INTEGER, selected INTEGER)"
    )
    con.executemany(
        "INSERT INTO chunks VALUES(?,?,?,?,?,?)",
        ([i] + row for i, row in enumerate(ref)),
    )
    rng = random.Random(38491)
    for j in range(10):
        length = rng.randint(1, max(1, n // 20))
        start = rng.randrange(0, n - length)
        end = start + length
        lo, hi = T + start * B, T + end * B
        fields = "count(*)*10000,sum(errors),sum(elapsed),sum(bytes)"
        expr = "count(*),sum(failed),sum(response_time),sum(response_size)"
        q = dict(
            base,
            start=lo,
            end=hi,
            aggregates=[
                ["count", "*"],
                ["sum", "failed"],
                ["sum", "response_time"],
                ["sum", "response_size"],
            ],
        )
        filters = ""
        if j % 2:
            fields = "sum(matched),sum(selected)"
            expr = "count(*),sum(response_time)"
            q.update(
                filters=[
                    ["sampler_name", "in", ["api01", "api07", "api19"]],
                    ["location", "eq", "eu"],
                    ["response_time", "gt", 199],
                ],
                aggregates=[["count", "*"], ["sum", "response_time"]],
            )
            filters = " AND sampler_name IN ('api01','api07','api19') AND location='eu' AND response_time>199"
        expected = con.execute(
            f"SELECT {fields} FROM chunks WHERE id>=? AND id<?", (start, end)
        ).fetchone()
        sql = f"SELECT {expr} FROM samples WHERE time>={lo} AND time<{hi}" + filters
        plans = [("aggregate", q), ("sql", dict(sql=sql))]
        rng.shuffle(plans)
        for path, body in plans:
            rows = timed(db, path, body, "range" + str(j))
            verify([v[-len(expected) :] for v in rows], [expected], sql)
        emit("random_verified", start=start, stop=end, filtered=bool(filters))
    con.close()
    emit("large_verified", rows=n * 10000)


if __name__ == "__main__":
    db = Lab(sys.argv[1])
    ref = json.loads((root / (db.key + ".ref")).read_text())
    oracle = json.loads((root / (db.key + ".oracle")).read_text())
    run(db, ref, oracle)
