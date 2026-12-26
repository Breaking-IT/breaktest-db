"""Replay a headerless, anonymized UniFi usw_ports CSV against two local servers."""
import argparse
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter

from roundtrip import serve

TABLE = "usw_ports"
TAGS = ["device_name", "port_idx", "poe_mode"]
ROUTE = "/datasets/ports/"
STEP = 300_000_000


def load(path):
    with open(path, newline="") as src:
        return [[int(ts), device, int(port), mode or None, float(w) if w else None,
                 int(rx) if rx else None, int(tx) if tx else None]
                for ts, device, port, mode, w, rx, tx in csv.reader(src)]


def profile(tagged):
    spec = {
        "version": 1, "lifecycle": "continuous",
        "tables": {TABLE: [
            ["time", "timestamp_us", False], ["device_name", "text", False],
            ["port_idx", "int32", False], ["poe_mode", "text", True],
            ["poe_power", "float64", True], ["rx_bytes", "int64", True],
            ["tx_bytes", "int64", True]]},
        "settings": {"partition": "month", "flush_ms": 60000,
                     "flush_bytes": 64 << 20, "flush_rows": 100000},
        "grouped_rollups": {TABLE: {"dimensions": TAGS, "fields": ["poe_power", "rx_bytes", "tx_bytes"],
                                    "intervals": [STEP, 12 * STEP]}},
    }
    if tagged:
        spec["tags"] = {TABLE: TAGS}
    return spec


def check(rows, result, device):
    # Independent reference, including null-only groups and exact counter sums.
    groups = defaultdict(list)
    for t, name, port, _, w, rx, tx in rows:
        if name == device:
            groups[t - t % STEP, port].append((w, rx, tx))
    if len(result) != len(groups):
        raise ValueError("group cardinality mismatch")
    for t, port, count, avg, rx, tx in result:
        bucket = groups.pop((t, port))
        if count != len(bucket):
            raise ValueError("count mismatch")
        for i, actual in enumerate([avg, rx, tx]):
            values = [x[i] for x in bucket if x[i] is not None]
            expected = sum(values) if values else None
            if i == 0 and values:
                expected /= len(values)
                if actual is not None and math.isclose(actual, expected, rel_tol=1e-12):
                    continue
            if actual != expected:
                raise ValueError("aggregate mismatch")


def replay(binary, tagged, rows, payloads, reads):
    start = min(r[0] for r in rows) // STEP * STEP
    end = (max(r[0] for r in rows) // STEP + 1) * STEP
    device = sorted(set(r[1] for r in rows if r[4] is not None))[0]
    with tempfile.TemporaryDirectory() as root, serve(binary, root) as post:
        post(ROUTE + "create", profile(tagged))
        before = perf_counter()
        for payload in payloads:
            post(ROUTE + "append", payload)
        post(ROUTE + "flush")
        elapsed = perf_counter() - before
        files = [p for p in Path(root, ".datasets").rglob("*") if p.is_file()]
        record = {"rows_per_s": len(rows) / elapsed, "bytes": sum(p.stat().st_size for p in files)}
        window = dict(table=TABLE, start=start, end=end)
        count = post(ROUTE + "aggregate", dict(window, interval=end-start, aggregates=[["count","*"]]))
        if sum(row[-1] for row in count["rows"]) != len(rows):
            raise ValueError("total mismatch")
        for raw in [False, True]:
            label = "raw" if raw else "rollup"
            for aliases in ([False, True] if tagged else [False]):
                prefix = "tag." if aliases else ""
                query = dict(window, interval=STEP, group_by=[prefix+"port_idx"],
                             filters=[[prefix+"device_name", "eq", device]], use_rollups=not raw,
                             aggregates=[["count","*"], ["avg","poe_power"], ["sum","rx_bytes"], ["sum","tx_bytes"]])
                result = post(ROUTE + "aggregate", dict(query, explain=True))
                if result["plan"]["interval"] != (None if raw else STEP):
                    raise ValueError("unexpected rollup selection")
                check(rows, result["rows"], device)
                timings = []
                for _ in range(reads):
                    before = perf_counter()
                    post(ROUTE + "aggregate", query)
                    timings.append(1000 * (perf_counter() - before))
                record[prefix + label + "_ms"] = median(timings)
        if tagged:
            if post(ROUTE + "tags", {}) != {"tags": {TABLE: sorted(TAGS)}}:
                raise ValueError("missing tags")
            for i, key in enumerate(TAGS, 1):
                values = post(ROUTE + "tags", dict(window, tag=key))["values"]
                if sorted(values) != sorted({r[i] for r in rows if r[i] is not None}):
                    raise ValueError("tag values mismatch")
        return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv")
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--reads", type=int, default=7)
    parser.add_argument("--tagged-baseline", action="store_true",
                        help="also declare tags and exercise aliases on the previous tagged build")
    args = parser.parse_args()
    if args.rounds < 1 or args.reads < 1:
        parser.error("rounds and reads must be positive")
    rows = load(args.csv)
    payloads = [json.dumps({"table": TABLE, "rows": rows[i:i+4096]}).encode()
                for i in range(0, len(rows), 4096)]
    results = {"baseline": [], "candidate": []}
    binaries = [("baseline", args.baseline, args.tagged_baseline), ("candidate", args.candidate, True)]
    for i in range(args.rounds):
        for name, binary, tagged in (binaries if i % 2 == 0 else reversed(binaries)):
            results[name].append(replay(binary, tagged, rows, payloads, args.reads))
    summary = {k: {m: median(r[m] for r in reps) for m in reps[0]} for k, reps in results.items()}
    print(json.dumps({"rows": len(rows), "medians": summary, "runs": results}, indent=2))


if __name__ == "__main__":
    main()
