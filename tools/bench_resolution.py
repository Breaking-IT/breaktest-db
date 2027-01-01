"""Measure compiled conditional predicates and chart resolution on a disposable store."""
import argparse
import json
import subprocess
from contextlib import ExitStack
from math import ceil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from roundtrip import serve

PREFIX = "/datasets/home/"
PROFILE = {
    "version": 1, "lifecycle": "continuous",
    "settings": {"flush_ms": 60000, "flush_rows": 100000, "flush_bytes": 64 << 20},
    "tables": {"readings": [["time", "timestamp_s", False], ["sensor", "text", False],
                            ["v", "int64", True], ["mode", "text", True]]},
    "aggregate_rollups": {"readings": {"fields": ["v"], "intervals": [300, 3600]}},
    "grouped_rollups": {"readings": {"dimensions": ["sensor"], "fields": ["v"],
                                    "intervals": [300, 3600]}},
}


def populate(binary, root, size):
    with serve(binary, root) as post:
        post(PREFIX + "create", PROFILE)
        start = perf_counter()
        for offset in range(0, size, 5000):
            rows = [[i, f"d{i % 8}", None if i % 53 == 0 else i % 101 - 50,
                     "heat" if i % 4 else "idle"] for i in range(offset, min(offset + 5000, size))]
            post(PREFIX + "append", dict(table="readings", rows=rows))
        post(PREFIX + "flush")
        print(json.dumps(dict(binary=str(binary), rows=size, flush_rows_s=size / (perf_counter()-start),
                              store_bytes=sum(p.stat().st_size for p in root.rglob("*") if p.is_file()))))


def cases(size):
    heat = ["mode", "eq", "heat"]
    ranks = [50, 90, 95, 99]
    for name, specs in [
        ("ordinary", [["percentile", "v", p] for p in ranks]),
        ("one", [["percentile_if", "v", 50, heat]]),
        ("four", [["percentile_if", "v", p, heat] for p in ranks]),
        ("different", [["percentile_if", "v", p, ["v", "gt", i-30]] for i, p in enumerate(ranks)]),
        ("mixed", [[op+"_if", "v", heat] for op in ("count", "avg", "max")] +
         [["percentile_if", "v", 95, heat]]),
        ("unrelated", [[op+"_if", "v", ["v", "gt", i]] for i, op in enumerate(("count", "avg", "max"))] +
         [["percentile_if", "v", 95, heat]]),
    ]:
        yield name, dict(aggregates=specs, interval=size)
    for groups in ({}, {"group_by": ["sensor"]}):
        yield ("group_chart" if groups else "chart"), dict(
            aggregates=[["avg", "v"], ["max", "v"]], max_points=ceil(size/100), **groups)


def run(args, temp):
    roots = [temp / "before", temp / "after"]
    binaries = [args.before, args.after]
    for binary, root in zip(binaries, roots):
        populate(binary, root, args.rows)
    for name, options in cases(args.rows):
        with ExitStack() as stack:
            clients = [stack.enter_context(serve(binary, root)) for binary, root in zip(binaries, roots)]
            samples = [[], []]
            plans, sizes = [], []
            for i in range(args.pairs + 1):
                results = [None, None]
                for j in (0, 1)[::(-1)**i]:
                    q = dict(table="readings", start=0, end=args.rows, explain=True, **options)
                    if j and "max_points" in q:
                        q["prefer_rollups"] = True
                    start = perf_counter()
                    answer = clients[j](PREFIX + "aggregate", q)
                    samples[j].append(1000 * (perf_counter()-start))
                    results[j] = answer["rows"]
                    if not i:
                        plans.append(answer["plan"])
                        sizes.append(len(json.dumps(answer, separators=(",", ":"))))
                if "max_points" not in options:
                    assert results[0] == results[1]
                elif not i:
                    for j in (0, 1):
                        raw = dict(q, interval=plans[j]["bucket_interval"], use_rollups=False)
                        raw.pop("max_points")
                        raw.pop("prefer_rollups", None)
                        assert clients[j](PREFIX+"aggregate", raw)["rows"] == results[j]
            rss = [int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(c.pid)])) for c in clients]
            first = [a.pop(0) for a in samples]
            print(json.dumps(dict(case=name, first_ms=first, warm_ms=samples, plans=plans,
                                  output_rows=list(map(len, results)), json_bytes=sizes, end_rss_kib=rss,
                                  p50_ms=list(map(median, samples)),
                                  p95_ms=[sorted(a)[ceil(.95 * len(a)) - 1] for a in samples],
                                  p99_ms=[sorted(a)[ceil(.99 * len(a)) - 1] for a in samples],
                                  delta=median(100*(y/x-1) for x,y in zip(*samples)))), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--rows", type=int, default=432000)
    parser.add_argument("--pairs", type=int, default=15)
    args = parser.parse_args()
    if args.rows < 1 or args.pairs < 1:
        parser.error("positive rows and pairs required")
    with TemporaryDirectory() as tmp:
        run(args, Path(tmp))
