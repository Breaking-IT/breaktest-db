"""Validate per-run logs and summarize only complete, successful checks."""

import argparse
import json
import math
import statistics
from pathlib import Path


def read(path):
    with path.open() as f:
        rows = [json.loads(line) for line in f]
    assert rows, path
    for row in rows:
        if "stats" in row:
            assert row["stats"]["oom"] == 0, (path, row)
    return rows


def select(rows, event):
    return [r for r in rows if r["event"] == event]


def one(rows, event):
    (row,) = select(rows, event)
    return row


def main(folder):
    def log(name):
        path = folder / (name + ".log")
        return read(path if path.exists() else folder / (name + ".jsonl"))

    load = log("billion")
    batch_count = one(load, "start")["batches"]
    final = one(load, "acked")
    assert final["rows"] == 10000 * batch_count == 10**9
    assert one(load, "reopened")["at"] >= final["at"]
    assert one(load, "flushed")["at"] >= one(load, "reopened")["at"]
    live = select(load, "live")
    assert len(live) == final["live"]

    def stats(values):
        return dict(
            n=len(values),
            median=statistics.median(values),
            p95=sorted(values)[math.ceil(0.95 * len(values)) - 1],
            maximum=max(values),
        )

    crash = log("crash")
    steps = select(crash, "crash")
    assert len(steps) == 16
    assert all(r["ack"] <= r["recovered"] <= r["attempts"] for r in steps)
    total = {k: sum(r[k] for r in steps) for k in ("ack", "attempts", "recovered")}
    assert one(crash, "crash_verified")["rows"] == 10000 * total["recovered"]
    tests = log("mutations")
    assert one(tests, "mutations_verified")["steps"] == 12
    pressure = log("quota80")
    assert {
        x["operation"] for x in select(pressure, "no_space") if x["status"] == 503
    } == {"append", "flush"}
    assert one(pressure, "space_verified")["rows"] == 70000
    torn = log("torn")
    assert {
        x["path"]
        for x in select(torn, "torn")
        if x["status"] == 503 and "checksum" in x["error"]
    } == {"status", "append", "sql"}
    assert one(torn, "restored")["rows"] == 30000

    def verify_audit(rows, result, batches):
        assert one(rows, "totals_verified")["totals"] == result["totals"]
        assert one(rows, "verified")["batches"] == batches
        cursor = 0
        for r in sorted(select(rows, "checked"), key=lambda x: x["start"]):
            assert cursor == r["start"] < r["stop"]
            cursor = r["stop"]
        assert cursor == batches

    audit = log("audit")
    verify_audit(audit, final, batch_count)
    corrected = log("finalaudit")
    verify_audit(corrected, final, batch_count)
    repeat = log("retest")
    short = one(repeat, "acked")
    assert short["rows"] == 10000000
    assert one(repeat, "flushed")["at"] >= one(repeat, "reopened")["at"] >= short["at"]
    verify_audit(log("recheck"), short, 1000)
    direct = log("random")
    windows = select(direct, "window")
    assert one(direct, "windows_verified")["windows"] == len(windows) == 100
    assert all(w["count"] == 3 and w["calls"] == 62 for w in windows)
    assert len(set(r["first_batch"] for r in windows)) == len(windows)
    whole = log("whole")
    assert one(whole, "large_verified")["rows"] == final["rows"]
    assert one(whole, "groups_verified")["groups"] == 20
    ranks = one(whole, "ranks_verified")["expected"][0]
    assert ranks[:2] == [final["rows"], final["totals"][1]]
    assert len(select(whole, "random_verified")) == 10
    timings = select(audit, "timing") + select(whole, "timing")
    return dict(
        load=final,
        rows_per_second=final["rows"] / final["seconds"],
        live_ms={
            k: stats([r["ms"] for r in live if r["sql"] == (k == "sql")])
            for k in ("sql", "json")
        },
        crashes=dict(steps=len(steps), **total),
        corruption=torn,
        pressure=pressure,
        mutations=one(tests, "mutations_verified"),
        disk_bytes=one(log("switch"), "switch")["disk"],
        batches_verified=batch_count,
        corrected_load_10m=short,
        corrected_audit=select(corrected, "timing"),
        ranks=ranks,
        sqlite_windows=len(windows),
        randomized_requests=sum(r["calls"] for r in windows),
        sampled_rows=sum(r["count"] * 10000 for r in windows),
        whole_requests=len(timings),
        measurements=timings,
        memory_peak_bytes=max(
            r["stats"]["peak"]
            for rows in (audit, load, direct, whole, corrected)
            for r in rows
            if "stats" in r
        ),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    if not __debug__:
        parser.error("enable assertions")
    print(json.dumps(main(parser.parse_args().folder), indent=2))
