"""Measure grouped reads with fixed and independent keys on one snapshot."""
import argparse
import hashlib
import json
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from grouped_rollup_bench import HOUR, PREFIX, PROFILE, sample
from roundtrip import serve


def populate(post, hours):
    post(PREFIX + "create", PROFILE)
    for h in range(hours):
        for i in range(0, 36000, 4000):
            rows = [sample(h, j) for j in range(i, i + 4000)]
            post(PREFIX + "append", dict(table="requests", rows=rows))
        post(PREFIX + "flush")


def history(post):
    """One reading per minute, with 80 distinct series and scattered nulls."""
    post(PREFIX + "create", PROFILE)
    for day in range(365):
        rows = []
        for minute in range(1440):
            i = day * 1440 + minute
            row = sample(0, i)
            row[0] = i * 60000
            row[4] = f"series-{i // 5 % 80}"
            rows.append(row)
        post(PREFIX + "append", dict(table="requests", rows=rows))
        if day % 7 == 6 or day == 364:
            post(PREFIX + "flush")


def run(binary, root, rounds, sparse, endpoints):
    with serve(binary, root) as post:
        if sparse:
            history(post)
        else:
            populate(post, 24)
    with serve(binary, root) as post:
        for hours in ([1, 24, 168, 720, 8760] if sparse else [24]):
            width = HOUR if hours <= 24 else 24 * HOUR
            for keys in (["sampler"], ["scenario", "sampler"], ["sampler", "group"]):
                measure(post, rounds, hours, width, keys, endpoints)


def measure(post, rounds, hours, width, keys, endpoints):
    q = dict(table="requests", start=0, end=hours * HOUR, interval=width,
             group_by=keys, filters=[["scenario", "eq", "scenario-2"]],
             aggregates=[["avg", "duration_ms"], ["sum", "failure"], ["count", "*"]],
             explain=True)
    if endpoints:
        q["aggregates"] = [["first", "duration_ms"], ["last", "duration_ms"], ["count", "*"]]
    samples = {False: [], True: []}
    reference = None
    plans = {}
    warmup = {}
    for i in range(rounds + 1):
        for auto in (False, True)[::(-1)**i]:
            start = perf_counter_ns()
            result = post(PREFIX + "aggregate", dict(q, use_rollups=auto))
            elapsed = (perf_counter_ns() - start) / 1e6
            plans[auto] = result.pop("plan")
            if reference is None:
                reference = result
            if reference != result:
                raise ValueError(f"Result mismatch for {keys}")
            if i:
                samples[auto].append(elapsed)
            else:
                warmup[auto] = elapsed
    digest = hashlib.sha256(json.dumps(reference, sort_keys=True).encode()).hexdigest()
    for auto, times in samples.items():
        print(json.dumps(dict(hours=hours, keys=keys, endpoints=endpoints, auto=auto, sha256=digest, plan=plans[auto],
                              warmup_ms=warmup[auto], median_ms=median(times), samples_ms=times)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--rounds", type=int, default=15)
    parser.add_argument("--sparse", action="store_true", help="Check five windows over a year")
    parser.add_argument("--endpoints", action="store_true", help="Measure FIRST and LAST together")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        run(args.binary, Path(tmp), args.rounds, args.sparse, args.endpoints)
