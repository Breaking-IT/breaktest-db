"""Time aggregate HTTP responses and validate lossless column expansion."""

import argparse
import http.client
import json
import os
import statistics
import time
from datetime import date
from migrate_telegraf import TABLES, bounds


def expand(result):
    offsets = result["offsets"]
    ids = result["group_ids"]
    groups = result["groups"]
    columns = result["values"]
    if (
        len(offsets) != len(result["times"]) + 1
        or offsets[0] != 0
        or offsets[-1] != len(ids)
        or any(len(c) != len(ids) for c in columns)
    ):
        raise ValueError("inconsistent column lengths")
    for i, t in enumerate(result["times"]):
        for j in range(offsets[i], offsets[i + 1]):
            yield [t, *groups[ids[j]], *(c[j] for c in columns)]


def read(host, q):
    c = http.client.HTTPConnection(host, timeout=60)
    data = json.dumps(q).encode()
    headers = {
        "Authorization": "Bearer " + os.environ["BREAKTEST_DB_ADMIN_TOKEN"],
        "Content-Type": "application/json",
    }
    try:
        start = time.perf_counter()
        c.request("POST", "/datasets/monitoring/aggregate", data, headers)
        r = c.getresponse()
        raw = r.read()
        received = time.perf_counter()
        if r.status != 200:
            raise RuntimeError(r.status, raw[:200])
        result = json.loads(raw)
        decoded = time.perf_counter()
        return result, [(received - start) * 1000, (decoded - start) * 1000, len(raw)]
    finally:
        c.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("host")
    p.add_argument("day", type=date.fromisoformat)
    p.add_argument("--runs", type=int, default=9)
    a = p.parse_args()
    start, end = bounds(a)
    modes = ["rows", "columnar"]
    totals = {mode: [] for mode in modes}
    for run in range(a.runs + 1):
        times = {mode: [] for mode in modes}
        cells = 0
        for i, (key, (dim, field)) in enumerate(TABLES.items()):
            q = dict(
                table=key, start=start, end=end, interval=300000000,
                group_by=["host"] if dim == "host" else ["host", dim],
                aggregates=[["count", "*"], ["min", field], ["max", field], ["avg", field]],
            )
            responses = {}
            for mode in modes if (run + i) % 2 else reversed(modes):
                responses[mode], sample = read(a.host, dict(q, format=mode))
                times[mode].append(sample)
            ref = responses["rows"]
            col = responses["columnar"]
            if ref["columns"] != col["columns"] or ref["rows"] != list(expand(col)):
                raise ValueError(key)
            cells += len(ref["rows"])
        if run:
            for mode in modes:
                totals[mode].append(list(map(sum, zip(*times[mode]))))
    for mode, samples in totals.items():
        print(
            json.dumps(
                dict(
                    mode=mode,
                    queries=len(TABLES),
                    rows=cells,
                    median=list(map(statistics.median, zip(*samples))),
                    samples=samples,
                )
            )
        )


if __name__ == "__main__":
    main()
