"""Validate the replay outputs and export per-trial measurements to CSV."""

import argparse
import csv
import json
from math import ceil
from pathlib import Path
from statistics import median

MIB = 2**20
VERSIONS = {"tag": "v0.6.0", "previous": "708afd2", "initial": "7a15484"}
FILTERS = ["eq", "ne", "in", "range", "combined", "prefix"]


def read_trial(path):
    with path.open() as src:
        items = [json.loads(line) for line in src]
    phases = {x["phase"]: x for x in items}
    mem = phases["memory"]
    assert (
        len(phases) == len(items) and mem["passed"] and mem["status"] == "false 0"
    ), path
    assert mem["limits"] == [4096 * MIB, 0, 400000, 100000], path
    assert not mem["stopped"] and not any(x["reduced"] for x in items), path
    assert phases["init"]["batch"] == 10_000 and phases["init"]["wire"] == 0
    assert all(x["engine"] == "bt" for x in items)
    assert (
        phases["init"]["id"]
        == "sha256:52c3b5c854f45e7a5091b144dc52fd8c30044456bd40e0a7d3445ab0b5a897d4"
    ), path
    data = phases["samples"]
    assert data["producers"] == 4 and data["live"], path
    assert all(ok and n == 5000 for _, _, n, ok in data["live"]), path
    return phases


def standard(path, version, trial, rows):
    p = read_trial(path)
    assert len(p) == 53 and p["samples"]["n"] == rows
    result = dict(rows=rows, version=version, trial=trial)
    query_rows = []
    cpu = [0.0, 0.0, 0.0]
    for k, item in p.items():
        if "latency_ms" not in item or k.startswith(("r1_", "r2_")):
            continue
        passes = [item, p["r1_" + k], p["r2_" + k]]
        count = (
            1
            if k == "percentiles"
            else (7 if k.startswith("stats_") or k == "samples_small" else 3)
        )
        assert all(len(x["latency_ms"]) == count for x in passes), (path, k)
        if k.startswith("filter_"):
            assert len({(x["matched"], x["sum_ms"]) for x in passes}) == 1, (path, k)
        if k == "percentiles":
            assert all(x["response_ms"] == p["init"]["expected_ms"] for x in passes)
        ms = [m for x in passes for m in x["latency_ms"]]
        for j, x in enumerate(passes):
            cpu[j] += x["cpu_s"]
        query_rows.append(
            dict(
                **result,
                query=k,
                reads=len(ms),
                first_ms=ms[0],
                median_ms=median(ms),
                subsequent_ms=median(ms[1:]),
                max_ms=max(ms),
                cpu_ms_per_read=1000 * sum(x["cpu_s"] for x in passes) / len(ms),
                matched=item.get("matched", ""),
                sum_ms=item.get("sum_ms", ""),
            )
        )
    assert len(query_rows) == 15
    s = p["samples"]
    live = sorted(m for _, m, _, _ in s["live"])
    result.update(
        rows_per_s=s["rps"],
        ack_s=s["ack_s"],
        ingest_cpu_s=s["cpu_s"],
        client_cpu_s=s["client_cpu_s"],
        retries=s["retries"],
        flush_ms=1000 * p["samples_flush"]["seconds"],
        flush_cpu_s=p["samples_flush"]["cpu_s"],
        ingest_peak_mib=s["anon_peak"] / MIB,
        peak_anon_mib=p["memory"]["anon_peak"] / MIB,
        peak_cgroup_mib=p["memory"]["cgroup_peak"] / MIB,
        raw_mib=p["samples_storage"]["growth"] / MIB,
        with_summaries_mib=p["stats_storage"]["growth"] / MIB,
        live_count=len(live),
        live_p50_ms=median(live),
        live_p95_ms=live[ceil(len(live) * 0.95) - 1],
        live_max_ms=max(live),
        first_pass_cpu_s=cpu[0],
        repeat_pass_cpu_s=median(cpu[1:]),
    )
    return result, query_rows


def extra(path, suite, rows):
    p = read_trial(path)
    assert p["samples"]["n"] == rows
    key_list = (
        ["all", "combined"]
        if suite == "quantiles"
        else FILTERS + (["changed"] if suite == "sliced" else [])
    )
    for name in key_list:
        a, b = (p[f"{e}_{name}"] for e in ("sql", "aggregate"))
        for k in ("matched", "sum_ms", "reference"):
            assert a.get(k) == b.get(k), (path, name)
        for item in (a, b):
            ms = item["latency_ms"]
            assert len(ms) == (5 if suite == "quantiles" else 4)
            yield dict(
                rows=rows,
                suite=suite,
                query=item["phase"],
                first_ms=ms[0],
                subsequent_ms=median(ms[1:]),
                cpu_ms=1000 * item["cpu_s"],
                reads=len(ms),
                peak_anon_mib=p["memory"]["anon_peak"] / MIB,
                matched=item.get("matched", ""),
                sum_ms=item.get("sum_ms", ""),
                reference=item.get("reference", ""),
            )


def runs(data, platform, mode, batch):
    first = next(iter(data.values()))
    assert len(first) > 0
    assert {"payload_sha256", "results_sha256"} <= first[0].keys()
    for k in first[0]:
        if k.endswith("sha256"):
            assert len({r[k] for series in data.values() for r in series}) == 1, (
                batch,
                platform,
                k,
            )
    for name, series in data.items():
        assert len(series) == len(first)
        assert all(("live_sql_us" in r) == (mode == "sql") for r in series)
        keys = [
            "rows_per_s",
            "live_p95_us",
            "live_sql_us",
            "seal_ms",
            "cpu_ms",
            "live_rss_mib",
            "query_p50_us",
            "query_p95_us",
            "aggregate_us",
            "grouped_us",
            "bundle_bytes",
        ]
        result = dict(
            platform=platform, mode=mode, batch=batch, version=name, trials=len(series)
        )
        result.update(
            {k: median(r[k] for r in series) if k in series[0] else "" for k in keys}
        )
        result["seal_q1_ms"] = sorted(r["seal_ms"] for r in series)[len(series) // 4]
        result["seal_q3_ms"] = sorted(r["seal_ms"] for r in series)[
            3 * len(series) // 4
        ]
        yield result


def write(folder, name, rows):
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / (name + ".csv")).open("w", newline="") as out:
        w = csv.DictWriter(out, fieldnames=rows[0].keys(), lineterminator="\n")
        w.writeheader()
        w.writerows(
            {k: round(x, 5) if isinstance(x, float) else x for k, x in row.items()}
            for row in rows
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--version", default="final13")
    parser.add_argument("--runs", nargs="+", default=["guards13", "repeat13"])
    parser.add_argument("--trials", default="abc")
    parser.add_argument(
        "--http-tail",
        type=int,
        default=1,
        help="Include the extra Platform SQL run with this many passes of sealed reads",
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with assertions enabled")
    trials, queries, checks, products = [], [], [], []
    for rows in (10**7, 10**8):
        controls = {}
        for v in [*VERSIONS, args.version]:
            name = VERSIONS.get(v, "candidate")
            for trial in "a" if v == "initial" else args.trials:
                path = args.input / f"{trial}-{v}-{rows}.jsonl"
                result, times = standard(path, name, trial, rows)
                trials.append(result)
                queries.extend(times)
                for q in times:
                    if q["matched"] != "":
                        ref = q["matched"], q["sum_ms"]
                        assert controls.setdefault(q["query"], ref) == ref, path
        suites = (
            ["quantiles", "jsonfirst"]
            if rows == 10**7
            else ["quantiles", "sqlfirst", "sliced"]
        )
        for suite in suites:
            checks.extend(
                extra(args.input / f"{suite}-{args.version}-{rows}.jsonl", suite, rows)
            )
    for mode in ("standard", "sql"):
        for prefix, label in [("", "embedded"), ("http_", "Platform")]:
            combined = {}
            for batch in args.runs:
                path = args.input / f"bench-{prefix}{batch}_{mode}.json"
                raw = json.loads(path.read_text())
                data = {
                    "candidate" if v == batch else VERSIONS[v]: series
                    for v, series in raw.items()
                }
                assert set(data) == (
                    {"708afd2", "7a15484", "candidate"}
                    | ({"v0.6.0"} if mode == "standard" else set())
                )
                for key, series in data.items():
                    combined.setdefault(key, []).extend(series)
                products.extend(runs(data, label, mode, batch))
            products.extend(runs(combined, label, mode, "combined"))
    if args.http_tail > 1:
        batch = args.runs[0]
        path = args.input / f"bench-http_tail{args.http_tail}_{batch}_sql.json"
        raw = json.loads(path.read_text())
        assert set(raw) == {"previous", "initial", batch}
        data = {
            "candidate" if v == batch else VERSIONS[v]: series
            for v, series in raw.items()
        }
        products.extend(runs(data, "Platform", "sql", f"tail{args.http_tail}"))
    for k, items in [
        ("trials", trials),
        ("queries", queries),
        ("direct", checks),
        ("runs", products),
    ]:
        write(args.output, k, items)
        print(k, len(items))


if __name__ == "__main__":
    main()
