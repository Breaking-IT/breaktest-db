"""Paired, disposable HTTP benchmark for discrete telemetry and shared dashboards."""
import argparse
import json
from contextlib import ExitStack
from math import ceil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from roundtrip import serve

PREFIX = "/datasets/site/"
RANKS = [50, 90, 95, 99]


def emit(**data):
    print(json.dumps(data), flush=True)


def populate(binary, root, size, levels, indexed):
    schema = {"version": 1, "lifecycle": "continuous",
              "tables": {"power": [["time", "timestamp_s", False], ["watts", "int64", True],
                                   ["device", "text", False]]},
              "settings": {"partition": "month", "flush_ms": 60000, "flush_rows": 100000, "flush_bytes": 64 << 20}}
    if indexed:
        schema["grouped_rollups"] = {
            "power": {"dimensions": ["device", "watts"], "intervals": [3600], "fields": ["watts"]}}
    with serve(binary, root) as post:
        post(PREFIX + "create", schema)
        t = perf_counter()
        for start in range(0, size, 5000):
            rows = [[i, None if i % 53 == 0 else (i // 4) % levels - 5, f"d{i % 4}"]
                    for i in range(start, min(size, start + 5000))]
            post(PREFIX + "append", dict(table="power", rows=rows))
        flush = perf_counter()
        post(PREFIX + "flush")
        end = perf_counter()
        emit(binary=str(binary), indexed=indexed, rows=size, levels=levels,
             rows_s=size / (end - t), flush_ms=(end - flush) * 1000,
             bytes_row=sum(p.stat().st_size for p in root.rglob("*") if p.is_file()) / size)


def compare(case, clients, queries, pairs):
    samples = [[], []]
    plans, sizes = [None, None], [0, 0]
    for trial in range(pairs + 1):
        results = [None, None]
        for j in (trial % 2, 1 - trial % 2):
            t = perf_counter()
            answers = [clients[j](PREFIX + "aggregate", q) for q in queries[j]]
            samples[j].append(1000 * (perf_counter() - t))
            sizes[j] = sum(len(json.dumps(a, separators=(",", ":")).encode()) for a in answers)
            plans[j] = {k: sum(a["plan"][k] for a in answers)
                        for k in ("raw_blocks", "summary_blocks")}
            if case == "dashboard" and j:
                a = answers[0]
                results[j] = [[[row[i] for i in panel] for row in a["rows"]] for panel in a["panels"]]
            elif case == "history" and j:
                results[j] = [[row[:2] + row[6:] for row in answers[0]["rows"]]]
            else:
                results[j] = [a["rows"] for a in answers]
        assert results[0] == results[1], case
    delta = [100 * (y / x - 1) for x, y in zip(samples[0][1:], samples[1][1:])]
    emit(case=case, first_ms=[s[0] for s in samples], paired_pct=median(delta),
         slower=sum(d > 0 for d in delta), plans=plans, bytes_compact=sizes,
         percentiles_ms={p: [sorted(s[1:])[ceil(p * pairs / 100) - 1] for s in samples]
                         for p in (50, 95, 99)}, samples_ms=samples)


def run(args, root):
    bins = [args.baseline, args.candidate, args.candidate]
    for j, binary in enumerate(bins):
        populate(binary, root / str(j), args.rows, args.levels, j == 2)
    with ExitStack() as stack:
        clients = []
        for j, binary in enumerate(bins):
            t = perf_counter()
            clients.append(stack.enter_context(serve(binary, root / str(j))))
            clients[-1](PREFIX + "status")
            emit(open_ms=(perf_counter() - t) * 1000, index=j)
        base = dict(table="power", start=0, end=args.rows, interval=86400,
                    group_by=["device"], explain=True)
        raw = dict(base, aggregates=[["percentile", "watts", p] for p in RANKS])
        history = dict(base, distribution=dict(field="watts", percentiles=RANKS,
                                               max_bins=args.levels))
        compare("history", clients[::2], [[raw], [history]], args.pairs)
        before = clients[2](PREFIX + "aggregate", history)
        started = perf_counter()
        stats = clients[2](PREFIX + "compact", dict(
            confirm=True, consolidate_grouped=dict(table="power", period=197001, interval=3600)))
        elapsed = perf_counter() - started
        after = clients[2](PREFIX + "aggregate", history)
        assert before["rows"] == after["rows"]
        emit(consolidate_ms=1000 * elapsed, stats=stats, before=before["plan"], after=after["plan"])
        compare("ordinary", clients[:2], [[raw], [raw]], args.pairs)
        panels = [[["avg", "watts"]], [["max", "watts"]], [["p95", "watts"]],
                  [["count_if", "*", ["watts", "gt", 2]], ["avg", "watts"]]]
        compare("dashboard", clients[:2], [[dict(base, aggregates=p) for p in panels],
                                          [dict(base, panels=panels)]], args.pairs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rows", type=int, default=432000)
    parser.add_argument("--levels", type=int, default=12)
    parser.add_argument("--pairs", type=int, default=21)
    with TemporaryDirectory() as tmp:
        run(parser.parse_args(), Path(tmp))
