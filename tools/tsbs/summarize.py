"""Refuse incomplete or incomparable runs before reporting per-family medians."""

import json
import sys
from pathlib import Path


def summarize(files):
    baseline = None
    samples = {}
    print("| Server | Rows/s | CPU s | Cgroup peak MiB |")
    print("|---|---:|---:|---:|")
    for path in files:
        fixture, load, *queries, resource = map(
            json.loads, path.read_text().splitlines()
        )
        name = resource["engine"]
        if name in samples or resource["oom"] or len(queries) != 15:
            raise ValueError(path)
        keys = []
        values = {}
        for q in queries:
            family = q["query"]
            if family in values or not q["verified"] or not q["samples_ms"]:
                raise ValueError(path)
            keys.append((family, q["requests_sha256"], len(q["samples_ms"])))
            values[family] = q["p50_ms"]
        fingerprint = (fixture["fixture_sha256"], load["rows"], keys)
        if baseline is not None and fingerprint != baseline:
            raise ValueError(f"{path} has different points or query parameters")
        baseline = fingerprint
        samples[name] = values
        print(
            f'| {name} | {load["rows_s"]:,.0f} | {resource["server_cpu"]:.2f} | {resource["peak"]/2**20:.1f} |'
        )
    print("\n| Query P50 in ms | " + " | ".join(samples) + " |")
    print("|---|" + "---:|" * len(samples))
    for family in next(iter(samples.values())):
        print(
            f"| {family} | "
            + " | ".join(f"{r[family]:.2f}" for r in samples.values())
            + " |"
        )


if __name__ == "__main__":
    summarize([Path(p) for p in sys.argv[1:]])
