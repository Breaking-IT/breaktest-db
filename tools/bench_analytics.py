"""Paired generic HTTP analytics check. Uses temporary stores and loopback only."""
import argparse
import json
from math import ceil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from roundtrip import serve

PREFIX = "/datasets/sensors/"


def populate(binary, root, size, devices):
    with serve(binary, root) as post:
        post(PREFIX + "create", {
            "version": 1, "lifecycle": "continuous",
            "tables": {"samples": [["time", "timestamp_ms", False],
                                   ["value", "int64", True], ["device", "text", False]]},
            "settings": {"flush_ms": 60000, "flush_rows": 100000, "flush_bytes": 64 << 20},
        })
        start = perf_counter()
        for lo in range(0, size, 5000):
            rows = [[i * 13 + i % 7, None if i % 47 == 0 else (i * 37) % 101,
                     f"sensor-{i % devices}"] for i in range(lo, min(lo + 5000, size))]
            post(PREFIX + "append", {"table": "samples", "rows": rows})
        post(PREFIX + "flush")
        print(json.dumps(dict(binary=str(binary), rows=size, devices=devices,
                              flush_inclusive_rows_s=size / (perf_counter() - start),
                              bytes_per_row=sum(p.stat().st_size for p in root.rglob("*")
                                                if p.is_file()) / size)))


def run(args, root):
    size = args.rows
    stores = [root / "base", root / "new"]
    binaries = [args.base, args.candidate]
    for pair in range(args.ingest_pairs):
        for j in (0, 1)[::(-1)**pair]:
            if pair + 1 == args.ingest_pairs:
                populate(binaries[j], stores[j], size, args.devices)
            else:
                with TemporaryDirectory(dir=root) as tmp:
                    populate(binaries[j], Path(tmp), size, args.devices)
    window = dict(table="samples", start=0, end=size * 13, interval=size * 13)
    tests = {
        "avg": dict(aggregates=[["avg", "value"]]),
        "percentiles": dict(aggregates=[[p, "value"] for p in ("p50", "p90", "p95", "p99")]),
        "grouped": dict(group_by=["device"], aggregates=[["stddev", "value"]]),
        "stddev": dict(aggregates=[["stddev", "value"]]),
    }
    predicates = [["value", "gt", 80], ["value", "lt", 10], ["value", "gte", 1]]
    ops = ["count", "avg", "max"]

    def read(post, case, candidate):
        def query(**options):
            return post(PREFIX + "aggregate", dict(window, **options))["rows"]
        if case in tests:
            return query(**tests[case])
        if candidate:
            return query(aggregates=[[op + "_if", "value", pred]
                                     for op, pred in zip(ops, predicates)])[0][1:]
        return [query(aggregates=[[op, "value"]], filters=[pred])[0][1]
                for op, pred in zip(ops, predicates)]

    with serve(args.base, stores[0]) as old, serve(args.candidate, stores[1]) as new:
        for case in [*tests, "three_conditions"]:
            samples = [[], []]
            for i in range(args.pairs + 1):
                results = [None, None]
                for j in (0, 1)[::(-1)**i]:
                    start = perf_counter()
                    results[j] = read((old, new)[j], case, j)
                    samples[j].append(1000 * (perf_counter() - start))
                assert results[0] == results[1], case
            first = [a.pop(0) for a in samples]
            delta = [100 * (y/x - 1) for x, y in zip(*samples)]
            print(json.dumps(dict(case=case, first_ms=first, median_delta_pct=median(delta),
                                  warm_ms=samples, p50_ms=list(map(median, samples)),
                                  p95_ms=[sorted(a)[ceil(.95 * len(a)) - 1] for a in samples],
                                  p99_ms=[sorted(a)[ceil(.99 * len(a)) - 1] for a in samples])))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--devices", type=int, default=16)
    parser.add_argument("--ingest-pairs", type=int, default=1)
    parser.add_argument("--pairs", type=int, default=21)
    args = parser.parse_args()
    if args.rows < 101 or not 1 <= args.devices <= 100000 or min(args.pairs, args.ingest_pairs) < 1:
        parser.error("require rows >= 101, devices 1..100000 and positive pairs")
    with TemporaryDirectory() as root:
        run(args, Path(root))
