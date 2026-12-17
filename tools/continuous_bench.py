"""Measure an isolated five-calendar-year history, optionally every second of every day."""

import argparse
import datetime as dt
import json
from pathlib import Path
import tempfile
import sys
from time import perf_counter as clock
from roundtrip import serve

DAY = 86400
PREFIX = "/datasets/history/"


def workload(binary, root, years, points, legacy, aggregate=False):
    start = dt.date(2020, 1, 1)
    days = (dt.date(2020 + years, 1, 1) - start).days
    first = (start - dt.date(1970, 1, 1)).days * DAY
    scale = 1000000 if legacy else 1
    spec = dict(
        version=1,
        lifecycle="continuous",
        settings=dict(flush_ms=3600000, flush_rows=200000, flush_bytes=64 << 20),
        tables=dict(
            home=[
                ["time", "timestamp_us" if legacy else "timestamp_s", False],
                ["meter", "text", False],
                ["watts", "int32", False],
                ["temp", "float64", False],
                ["state", "text", False],
            ]
        ),
        rollups=dict(
            home=dict(
                dimension="meter", field="watts", intervals_us=[3600000000, 86400000000]
            )
        ),
    )

    def row(t):
        return [
            t * scale,
            "p1",
            100 + t % 137,
            19 + (t // 60 % 31) / 10,
            "on" if t % 600 < 400 else "off",
        ]

    def query(post, a, b, interval=None):
        req = dict(table="home", start_us=a * 1000000, end_us=b * 1000000)
        if interval:
            req["interval_us"] = interval * 1000000
        then = clock()
        result = post(PREFIX + "query", req)["rows"]
        return result, round((clock() - then) * 1000, 3)

    ingest = seal = 0
    with serve(binary, root) as post:
        post(PREFIX + "create", spec)
        for day in range(days):
            if day and day % 100 == 0:
                print(
                    f"{day} days, append {ingest:.1f}s, flush {seal:.1f}s",
                    file=sys.stderr,
                    flush=True,
                )
            t = first + day * DAY
            for i in range(0, points, 43200):
                data = [row(t + j) for j in range(i, min(i + 43200, points))]
                then = clock()
                post(PREFIX + "append", dict(table="home", rows=data))
                ingest += clock() - then
            then = clock()
            post(PREFIX + "flush")
            seal += clock() - then
        rss = post("/status")["memory"]["rss_bytes"]
    with serve(binary, root) as post:
        then = clock()
        post(PREFIX + "status")
        opened = clock() - then
        end = first + (days - 1) * DAY + points
        recent, read_ms = query(post, end - min(60, points), end)
        assert recent == [row(t) for t in range(end - min(60, points), end)]
        old, old_ms = query(post, first, first + min(60, points))
        assert old == [row(t) for t in range(first, first + min(60, points))]
        history, trend_ms = query(post, first, first + days * DAY, DAY)
        assert len(history) == days and all(
            r[0] == (first + i * DAY) * scale and r[2] == points
            for i, r in enumerate(history)
        )
        timings = {}
        if aggregate:
            # Compare the same range on one reopened snapshot. Each day has
            # one meter, so the existing per-meter summaries are an oracle.
            request = dict(
                table="home",
                start=first * scale,
                end=(first + days * DAY) * scale,
                interval=DAY * scale,
                aggregates=[
                    ["count", "watts"], ["sum", "watts"], ["min", "watts"],
                    ["max", "watts"], ["avg", "watts"],
                ],
                explain=True,
            )
            expected = [[r[0], *r[2:]] for r in history]
            for automatic, key in [(True, "automatic_ms"), (False, "aggregate_ms")]:
                then = clock()
                result = post(PREFIX + "aggregate", dict(request, use_rollups=automatic))
                timings[key] = round((clock() - then) * 1000, 3)
                assert result["rows"] == expected
                plan = result["plan"]
                assert plan["interval"] == (DAY * scale if automatic else None)
                if automatic:
                    assert plan["raw_blocks"] == 0 and plan["summary_blocks"] > 0
                timings[key.removesuffix("_ms") + "_plan"] = plan
    files = [f.stat() for f in (root / ".datasets").rglob("*") if f.is_file()]
    if not legacy:
        # This small deterministic workload should need no extra shards.
        assert len(files) == 3 + years, (len(files), years)
    return dict(
        days=days,
        seconds_per_day=points,
        measurements=days * points,
        files=len(files),
        logical_bytes=sum(s.st_size for s in files),
        allocated_bytes=sum(s.st_blocks * 512 for s in files),
        append_s=round(ingest, 3),
        flush_s=round(seal, 3),
        rss_bytes=rss,
        reopen_ms=round(opened * 1000, 3),
        recent_ms=read_ms,
        first_ms=old_ms,
        trend_ms=trend_ms,
        **timings,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--years", type=int, default=5, choices=range(1, 11))
    parser.add_argument(
        "--dense",
        action="store_true",
        help="86,400 samples per day, default first 60 seconds per day",
    )
    parser.add_argument(
        "--legacy", action="store_true", help="use the original microsecond profile"
    )
    parser.add_argument(
        "--aggregate", action="store_true", help="also check and time ad hoc aggregation"
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        print(
            json.dumps(
                workload(
                    args.binary,
                    Path(tmp),
                    args.years,
                    DAY if args.dense else 60,
                    args.legacy,
                    args.aggregate,
                )
            )
        )
