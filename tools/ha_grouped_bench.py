"""Profile selective hourly Home Assistant queries with one flush per hour."""
import argparse
import json
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter

from grouped_rollup_bench import HOUR, PROFILE
from roundtrip import serve

PREFIX = "/datasets/ha/"
DIMS = ["domain", "entity_id"]
PROFILE = dict(PROFILE, tables={"states": [
    ["time", "timestamp_ms", False], ["domain", "text", False],
    ["entity_id", "text", False], ["value", "float64", True],
]}, grouped_rollups={"states": {
    "dimensions": DIMS, "fields": ["value"], "intervals": [HOUR],
}})


def benchmark(binary, root, pairs, hours):
    with serve(binary, root) as post:
        post(PREFIX + "create", PROFILE)
        for hour in range(hours):
            rows = [[hour * HOUR + i * 500, "sensor" if i % 4 else "light",
                     f"electricity_meter_power_consumption_{i % 1200}", i]
                    for i in range(4800)]
            post(PREFIX + "append", {"table": "states", "rows": rows})
            post(PREFIX + "flush")
    with serve(binary, root) as post:
        for dims, entity, domain in [
            (DIMS[1:], 17, False), (DIMS, 17, False), (DIMS, 17, True),
            (DIMS[1:], 17, True), (DIMS, 1201, False),
        ]:
            query = dict(table="states", start=0, end=hours * HOUR, interval=HOUR,
                         group_by=dims, aggregates=[["avg", "value"], ["count", "*"]],
                         filters=[["entity_id", "eq", f"electricity_meter_power_consumption_{entity}"]],
                         explain=True, profile=True)
            if domain:
                query["filters"].append(["domain", "eq", "sensor"])
            samples = {True: [], False: []}
            for i in range(pairs + 1):
                results = {}
                for enabled in (True, False)[::(-1) ** i]:
                    start = perf_counter()
                    result = post(PREFIX + "aggregate", dict(query, use_rollups=enabled))
                    elapsed = (perf_counter() - start) * 1000
                    plan = result.pop("plan")
                    profile = result.pop("profile")
                    assert bool(plan["summary_blocks"]) == enabled, plan
                    assert bool(plan["raw_blocks"]) != enabled, plan
                    results[enabled] = result
                    if i:
                        samples[enabled].append(dict(ms=elapsed, **profile))
                assert results[True] == results[False]
                assert len(result["rows"]) == (hours if entity == 17 else 0)
                assert all(row[-2:] == [1817, 4] for row in result["rows"])
            for enabled, values in samples.items():
                print(dims, entity, "domain" if domain else "-", "rollup" if enabled else "raw",
                      json.dumps({k: round(median(s[k] for s in values), 2)
                                  for k in ("ms", "summary_decode_us", "summary_merge_us")}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--hours", type=int, default=240)
    options = parser.parse_args()
    if min(options.pairs, options.hours) < 1:
        parser.error("--pairs and --hours must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        benchmark(options.binary, Path(tmp), options.pairs, options.hours)
