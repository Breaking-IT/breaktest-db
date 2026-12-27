"""Summarize head_to_head runs and compare their HA results with real InfluxDB."""

import argparse
import csv
import io
import json
import math
from pathlib import Path
from statistics import median

from .head_to_head import CASES, END, HOUR, HOURS, IMAGES, SIZE, decode, tick, value


def metadata(api, body):
    """Compare the structure and labels of the single result table per case."""
    if api == 1:
        result = json.loads(body)
        del result["results"][0]["series"][0]["values"]
        return result
    types, groups, defaults, names, *rows = csv.reader(io.StringIO(body))
    return (
        {name: (t, g, d) for name, t, g, d in zip(names, types, groups, defaults)},
        [
            {k: v for k, v in zip(names, row) if k not in ("_time", "_value")}
            for row in rows
            if row
        ],
    )


def expected(api, sensor, fn, hours):
    """Compute each case directly from the input, without either query engine."""
    step = 24 if fn == "window" else hours
    rows = []
    for h in range(HOURS - hours, HOURS, step):
        samples = [value(j, sensor) for j in range(h, h + step)]
        if fn in ("first", "last", "min", "max"):
            if fn == "first":
                index = 0
            elif fn == "last":
                index = step - 1
            else:
                select = min if fn == "min" else max
                index = samples.index(select(samples))
            rows.append([tick(h + index), samples[index]])
            continue
        # InfluxQL timestamps aggregates at the lower bound. Flux windows
        # use the upper bound and unwindowed reductions have no _time.
        start = END - (HOURS - h) * HOUR
        t = start if api == 1 else (start + step * HOUR if fn == "window" else None)
        if fn == "count":
            v = step
        elif fn == "sum":
            v = math.fsum(samples)
        elif fn in ("mean", "window"):
            v = math.fsum(samples) / step
        else:
            raise ValueError(f"unknown case {fn}")
        rows.append([t, v])
    return rows


def differences(left, right):
    if len(left) != len(right):
        raise ValueError("row counts differ")
    diffs = []
    for (t, v), (u, w) in zip(left, right):
        if t != u:
            raise ValueError(f"timestamps differ: {t}, {u}")
        if v != w:
            if (
                isinstance(v, str)
                or isinstance(w, str)
                or not math.isclose(v, w, rel_tol=1e-12, abs_tol=1e-12)
            ):
                raise ValueError(f"values differ: {v}, {w}")
            diffs.append(abs(v - w))
    return diffs


def compare(api, ref, actual):
    left = decode(api, ref.encode())
    right = decode(api, actual.encode())
    diffs = differences(left, right)
    return dict(
        rows=len(left),
        inexact=len(diffs),
        max_error=max(diffs, default=0),
        metadata_equal=metadata(api, ref) == metadata(api, actual),
        body_equal=ref == actual,
    )


def percentiles(values):
    ordered = sorted(values)
    return {
        f"p{p}_ms": ordered[math.ceil(p * len(values) / 100) - 1] for p in (50, 95, 99)
    }


def metrics(r):
    load, reads, mixed = (r[k] for k in ("load", "reads", "mixed"))
    pooled = [v for samples in reads["ms"].values() for v in samples]
    return dict(
        points_s=r["points"] / load["seconds"],
        load_cpu_s=load["cpu_s"],
        load_anon_mib=load["after"]["anon"] / 2**20,
        disk_mib=r["disk_restarted"] / 2**20,
        net_disk_mib=(r["disk_restarted"] - r["disk_empty"]) / 2**20,
        read_qps=len(pooled) / reads["seconds"],
        read_cpu_ms=reads["cpu_s"] * 1000 / len(pooled),
        read_anon_mib=reads["after"]["anon"] / 2**20,
        peak_mib=max(r[k]["after"]["peak"] for k in ("load", "reads", "mixed")) / 2**20,
        mixed_seconds=mixed["seconds"],
        mixed_cpu_s=mixed["cpu_s"],
        mixed_anon_mib=mixed["after"]["anon"] / 2**20,
        **percentiles(pooled),
        **{
            f"{k}_{p}": v
            for k, samples in {
                "load": load["ms"],
                "mixed_read": mixed["ms"]["reads"],
                "mixed_write": mixed["ms"]["writes"],
                **reads["ms"],
            }.items()
            for p, v in percentiles(samples).items()
        },
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    args = parser.parse_args()
    hashes = set()
    rounds = set()
    results = {}
    for name in IMAGES:
        runs = [json.loads((d / (name + ".json")).read_text()) for d in args.runs]
        for r in runs:
            hashes.add(r["input_sha256"])
            rounds.add(r["rounds"])
            if any(len(r["reads"]["ms"][key]) != r["rounds"] for key, *_ in CASES):
                raise ValueError(f"incomplete read phase for {name}")
            if r["verified"] != SIZE * (HOURS + 400) or r["mismatches"]:
                raise ValueError("raw data mismatch")
        results[name] = [metrics(r) for r in runs]
    if len(rounds) != 1:
        raise ValueError("different numbers of rounds")
    if len(hashes) != 1:
        raise ValueError("different input data")
    print("input", *hashes)
    print("metric", *results, sep=",")
    for key in results["influx1"][0]:
        print(
            key,
            *(round(median(r[key] for r in runs), 5) for runs in results.values()),
            sep=",",
        )
    for d in args.runs:
        for api in (1, 2):
            ref, actual = [
                json.loads((d / f"{engine}{api}.json").read_text())["responses"]
                for engine in ("influx", "btdb")
            ]
            for key, sensor, fn, hours in CASES:
                reference = expected(api, sensor, fn, hours)
                for body in (ref[key], actual[key]):
                    differences(reference, decode(api, body.encode()))
                comparison = compare(api, ref[key], actual[key])
                print(d, api, key, comparison)
                if not comparison["metadata_equal"]:
                    raise ValueError(f"metadata differs for {key} on API {api}")


if __name__ == "__main__":
    main()
