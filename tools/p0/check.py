"""Cross-check a generated store using SQLite and independent per-batch totals."""

import json
import math
import random
import sqlite3
import sys
import time

from lab import B, Lab, T, batch, cols, emit, root


def numeric(a, b):
    if isinstance(b, float):
        return isinstance(a, (float, int)) and math.isclose(a, b, rel_tol=1e-12)
    return a == b


def verify(actual, expected, context):
    if len(actual) != len(expected):
        raise AssertionError(
            (context, len(actual), len(expected), actual[:1], expected[:1])
        )
    for a, e in zip(actual, expected):
        if len(a) != len(e) or not all(numeric(v, w) for v, w in zip(a, e)):
            raise AssertionError((context, a, e))


def source(i, count):
    con = sqlite3.connect(":memory:")
    con.execute(
        "CREATE TABLE samples ("
        + ",".join(f'{k} {"TEXT" if t=="text" else "INTEGER"}' for k, t, _ in cols)
        + ")"
    )
    for j in range(i, i + count):
        con.executemany(
            "INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            json.loads(batch(j)[0])["rows"],
        )
    return con


def run_window(db, i, count, seed, number=12):
    r = random.Random(seed)
    con = source(i, count)
    a = T + i * B
    b = a + count * B
    raw = f"SELECT * FROM samples WHERE time >= {a} AND time < {b} ORDER BY time ASC LIMIT {count*10000+1}"
    verify(db.post("sql", dict(sql=raw))["rows"], list(con.execute(raw)), i)
    raw_body = dict(table="samples", start=a, end=b, limit=count * 10000 + 1)
    verify(db.post("query", raw_body)["rows"], list(con.execute(raw)), i)
    calls = 2
    cases = list(range(number))
    r.shuffle(cases)
    for kind in cases:
        lo, hi = a + r.randrange(B // 2), b - r.randrange(B // 2)
        tag = f"api{r.randrange(20):02}"
        place = r.choice(["eu", "us", "ap"])
        cut = r.randrange(30, 180)
        fs, clause = [
            ([], "1=1"),
            ([["sampler_name", "eq", tag]], f"sampler_name='{tag}'"),
            ([["location", "ne", place]], f"location!='{place}'"),
            (
                [["sampler_name", "in", ["api01", "api07", "api19"]]],
                "sampler_name IN ('api01','api07','api19')",
            ),
            (
                [["response_time", "gt", cut], ["response_time", "lt", cut + 200]],
                f"response_time>{cut} AND response_time<{cut+200}",
            ),
            (
                [
                    ["location", "eq", place],
                    ["sampler_name", "in", ["api03", "api12"]],
                    ["response_time", "gte", cut],
                ],
                f"location='{place}' AND sampler_name IN ('api03','api12') AND response_time>={cut}",
            ),
            ([["sampler_name", "starts_with", "api1"]], "sampler_name LIKE 'api1%'"),
            ([["failed", "eq", 1]], "failed=1"),
            ([["response_size", "lte", 10000]], "response_size<=10000"),
            ([["response_code", "ne", 503]], "response_code!=503"),
            (
                [["sampler_name", "not_in", ["api04", "api06"]]],
                "sampler_name NOT IN ('api04','api06')",
            ),
            (
                [["transaction_name", "eq", "flow1"], ["request_size", "gt", 400]],
                "transaction_name='flow1' AND request_size>400",
            ),
        ][kind % 12]
        where = f"time >= {lo} AND time < {hi}" + (" AND " + clause if fs else "")
        key = r.choice(
            [
                "response_time",
                "response_size",
                "request_size",
                "response_latency",
                "response_connect_time",
            ]
        )
        dim = r.choice(["location", "sampler_name", "transaction_name", ""])
        prefix = dim + "," if dim else ""
        group = " GROUP BY " + dim if dim else ""
        sql = f"SELECT {prefix}count(*),sum({key}),min({key}),max({key}),avg({key}) FROM samples WHERE {where}{group}"
        target = sorted(list(q) for q in con.execute(sql))
        aggs = [["count", "*"]] + [[op, key] for op in ("sum", "min", "max", "avg")]
        body = dict(
            table="samples",
            start=lo,
            end=hi,
            interval=10**15,
            aggregates=aggs,
            use_rollups=False,
        )
        if fs:
            body["filters"] = fs
        if dim:
            body["group_by"] = [dim]
        plans = [
            ("sql", dict(sql=sql)),
            ("aggregate", body),
            ("aggregate", dict(body, use_block_stats=False)),
        ]
        r.shuffle(plans)
        for kind2, query in plans:
            answer = db.post(kind2, query)["rows"]
            if kind2 == "aggregate":
                answer = [row[1:] for row in answer]
            verify(sorted(answer), target, (i, kind2, query))
            calls += 1
        # A first-page, latest-first projection exercises a different reader.
        if kind in (1, 3, 5, 7, 9):
            sql = f"SELECT time,sampler_name,{key} FROM samples WHERE {where} ORDER BY time DESC LIMIT 23"
            target = list(con.execute(sql))
            req = dict(
                table="samples",
                start=lo,
                end=hi,
                columns=["time", "sampler_name", key],
                filters=fs,
                order_by=["time", "desc"],
                limit=23,
            )
            verify(db.post("sql", dict(sql=sql))["rows"], target, sql)
            verify(db.post("query", req)["rows"], target, req)
            calls += 2
        if kind in (0, 3, 5, 6, 7, 8, 9):
            nums = [
                x
                for (x,) in con.execute(
                    f"SELECT {key} FROM samples WHERE {where} ORDER BY {key}"
                )
            ]

            def quant(p):
                z = (len(nums) - 1) * p
                return nums[math.floor(z)] * (1 - z % 1) + nums[math.ceil(z)] * (z % 1)

            expected = [[quant(p) for p in (0.5, 0.95, 0.99)]]
            query = (
                f"SELECT p50({key}),p95({key}),p99({key}) FROM samples WHERE {where}"
            )
            verify(db.post("sql", dict(sql=query))["rows"], expected, query)
            q = dict(
                body, aggregates=[["percentile", key, p] for p in (0.5, 0.95, 0.99)]
            )
            q.pop("group_by", None)
            verify([v[1:] for v in db.post("aggregate", q)["rows"]], expected, q)
            calls += 2
    con.close()
    emit("window", first_batch=i, count=count, calls=calls, seed=seed)


def timed(db, path, q, label):
    before = db.stats()
    t = time.perf_counter()
    rows = db.post(path, q)["rows"]
    ms = 1000 * (time.perf_counter() - t)
    after = db.stats()
    emit(
        "timing",
        label=label,
        path=path,
        ms=ms,
        cpu=after["cpu"] - before["cpu"],
        read=after["read"] - before["read"],
        stats=after,
        n=len(rows),
    )
    return rows


def audit(db, ref, chunk=5000):
    n = len(ref)
    sums = [sum(col) for col in zip(*ref)]
    keys = ["failed", "response_time", "response_size"]
    aggs = [["count", "*"]] + [["sum", k] for k in keys]
    expr = "count(*),sum(failed),sum(response_time),sum(response_size)"
    combined = [
        ["sampler_name", "in", ["api01", "api07", "api19"]],
        ["location", "eq", "eu"],
        ["response_time", "gt", 199],
    ]
    spec = dict(
        table="samples", start=T, end=T + n * B, interval=10**15, use_rollups=False
    )
    where = "sampler_name IN ('api01','api07','api19') AND location='eu' AND response_time>199"
    for path, body, label, expected in [
        (
            "sql",
            dict(sql="SELECT count(*),sum(response_time) FROM samples WHERE " + where),
            "combined",
            sums[3:],
        ),
        (
            "aggregate",
            dict(
                spec,
                filters=combined,
                aggregates=[["count", "*"], ["sum", "response_time"]],
            ),
            "combined",
            sums[3:],
        ),
        ("aggregate", dict(spec, aggregates=aggs), "total", [n * 10000] + sums[:3]),
        (
            "sql",
            dict(sql="SELECT " + expr + " FROM samples"),
            "total",
            [n * 10000] + sums[:3],
        ),
        (
            "aggregate",
            dict(spec, aggregates=aggs, use_block_stats=False),
            "forced_total",
            [n * 10000] + sums[:3],
        ),
    ]:
        rows = timed(db, path, body, label)
        verify([row[-len(expected) :] for row in rows], [expected], label)
    emit("totals_verified", rows=n * 10000, totals=sums)
    ranges = list(range(0, n, chunk))
    random.Random(389).shuffle(ranges)
    for j, start in enumerate(ranges):
        stop = min(n, start + chunk)
        lo, hi = T + start * B, T + stop * B
        truth = [[T + i * B, 10000] + ref[i][:3] for i in range(start, stop)]
        if j % 2:
            query = dict(
                sql=f"SELECT time_bucket('10s', time) AS bucket,{expr} FROM samples WHERE time >= {lo} AND time < {hi} GROUP BY bucket ORDER BY bucket"
            )
            path = "sql"
        else:
            query = dict(spec, start=lo, end=hi, interval=B, aggregates=aggs)
            path = "aggregate"
        rows = timed(db, path, query, "buckets")
        verify(rows, truth, (start, stop))
        emit("checked", start=start, stop=stop)
    emit("verified", rows=n * 10000, batches=n)


if __name__ == "__main__":
    db = Lab(sys.argv[1])
    ref = json.loads((root / (db.key + ".ref")).read_text())
    rng = random.Random(81371)
    if sys.argv[2] == "audit":
        audit(db, ref, 5000 if len(ref) > 1000 else 100)
    else:
        windows = [0, len(ref) - 3] + [
            rng.randint(0, len(ref) - 3) for _ in range(int(sys.argv[2]))
        ]
        for i in windows:
            run_window(db, i, 3, rng.randrange(10**9))
        emit("windows_verified", windows=len(windows), stats=db.stats())
