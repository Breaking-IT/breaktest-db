"""Measure grouped aggregates over synthetic checks without a production extract."""

import argparse
import json
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter

from roundtrip import serve

PREFIX = "/datasets/checks/"
HOUR = 3_600_000
DIMENSIONS = ["scenario", "group", "transaction", "sampler"]
PROFILE = {
    "version": 1,
    "lifecycle": "continuous",
    "settings": {"flush_ms": 60000, "flush_rows": 100000, "flush_bytes": 64 << 20},
    "tables": {
        "requests": [
            ["time", "timestamp_ms", False],
            *[[key, "text", True] for key in DIMENSIONS],
            ["duration_ms", "int32", True],
            ["failure", "int32", False],
        ]
    },
    "grouped_rollups": {
        "requests": {
            "dimensions": DIMENSIONS,
            "fields": ["duration_ms", "failure"],
            "intervals": [HOUR, 24 * HOUR],
        }
    },
}


def sample(hour, i):
    return [
        hour * HOUR + i * HOUR // 36000,
        f"scenario-{i % 5}",
        f"group-{i // 5 % 2}",
        None if i % 11 == 0 else f"step-{i // 10 % 4}",
        f"request-{i // 40 % 12}",
        None if i % 53 == 0 else (i * 13 + hour) % 4000,
        int(i % 41 == 0),
    ]


def benchmark(binary, root, pairs):
    with serve(binary, root) as post:
        post(PREFIX + "create", PROFILE)
        for hour in range(24):
            for start in range(0, 36000, 4000):
                rows = [sample(hour, i) for i in range(start, start + 4000)]
                post(PREFIX + "append", {"table": "requests", "rows": rows})
            # Fixed publication cadence makes the file size reproducible.
            post(PREFIX + "flush")
    with serve(binary, root) as post:
        for dims, width in [(DIMENSIONS, HOUR), (["scenario", "sampler"], 24 * HOUR)]:
            query = {
                "table": "requests",
                "start": 0,
                "end": 24 * HOUR,
                "interval": width,
                "group_by": dims,
                "aggregates": [
                    ["avg", "duration_ms"],
                    ["count", "*"],
                    ["sum", "failure"],
                ],
                "explain": True,
            }
            times = {True: [], False: []}
            for i in range(pairs + 1):
                results = {}
                for enabled in (True, False)[:: (-1) ** i]:
                    start = perf_counter()
                    result = post(
                        PREFIX + "aggregate", dict(query, use_rollups=enabled)
                    )
                    if i:
                        times[enabled].append((perf_counter() - start) * 1000)
                    plan = result.pop("plan")
                    assert plan["interval"] == (width if enabled else None)
                    assert (plan["raw_blocks"] == 0) == enabled
                    results[enabled] = result
                assert results[True] == results[False]
                assert sum(r[-2] for r in results[True]["rows"]) == 864000
            yield {
                "dimensions": dims,
                "groups": len(results[True]["rows"]),
                "raw_median_ms": median(times[False]),
                "rollup_median_ms": median(times[True]),
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--pairs", type=int, default=5)
    options = parser.parse_args()
    if options.pairs < 1:
        parser.error("--pairs must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        print(
            json.dumps(
                list(benchmark(options.binary, Path(tmp), options.pairs)), indent=2
            )
        )
