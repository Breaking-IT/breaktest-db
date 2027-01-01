"""Compare bounded raw reads via dataset SQL/JSON and sealed run HTTP/embedded."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
from time import perf_counter

from roundtrip import serve
from run_profile_bench import managed


def cases(dataset):
    if dataset:
        start, span = 1508674200000000000, 86400 * 10**9
        label, number = "measurement", "metric_id"
        first, second, n = "Temperature", "Humidity", 197
    else:
        start, span = 0, 50_000_000
        label, number = "sampler_name", "response_size"
        first, second, n = "request-5", "request-6", 197
    for name, filters in [
        ("window", {}),
        ("equal", {label: first}),
        ("in", {label: [first, second]}),
        ("absent", {label: "__missing__"}),
        ("integer", {number: n}),
        ("integer_in", {number: list(range(n, n + 64))}),
        ("combined", {label: first, number: n}),
        ("combined_in", {label: [first, second], number: list(range(n, n + 64))}),
    ]:
        end = start + (span // 100 if name == "window" else span)
        if not dataset:
            yield ("run", name, "/runs/example/query",
                   dict(table="requests_raw", start_us=start, end_us=end, filters=filters))
            continue
        tests = []
        where = [f"time >= {start}", f"time < {end}"]
        for col, value in filters.items():
            if isinstance(value, list):
                tests.append([col, "in", value] if col == label else
                             [col, "between", [value[0], value[-1]]])
                where.append(f"{col} IN {tuple(value)}")
            else:
                tests.append([col, "eq" if col == label else "between",
                              value if col == label else [value, value]])
                where.append(f"{col} = {value!r}")
        body = dict(table="readings", start=start, end=end)
        if tests:
            body["filters"] = tests
        yield "json", name, "/datasets/domoticz_archive/query", body
        yield "sql", name, "/datasets/domoticz_archive/sql", dict(
            sql="SELECT * FROM readings WHERE " + " AND ".join(where))

    if dataset:
        for name, tests, expr in [
            ("range", [["value", "ge", 20]], "value >= 20"),
            ("mixed", [[label, "eq", first], ["value", "ge", 20]],
             f"{label} = '{first}' AND value >= 20"),
        ]:
            end = start + span
            yield "json", name, "/datasets/domoticz_archive/query", dict(
                table="readings", start=start, end=end, filters=tests)
            yield "sql", name, "/datasets/domoticz_archive/sql", dict(
                sql=f"SELECT * FROM readings WHERE time >= {start} AND time < {end} AND {expr}")
    else:
        for name, filters in [("distinct_labels", {}), ("distinct_filtered", {number: n})]:
            yield ("run", name, "/runs/example/query",
                   dict(table="requests_raw", start_us=start, end_us=start + span,
                        distinct=True, columns=["sampler_name"], filters=filters))
        for name, extra in [("filtered_groups", {"bucket_us": 1000000}),
                            ("filtered_metrics", {"metrics_bucket_us": 1000000})]:
            yield ("run", name, "/runs/example/query",
                   dict(table="requests_reduced", start_us=start, end_us=start + span,
                        filters={label: [first, second]}, **extra))


def suite_cases(dataset, suite):
    if suite in ("ranks", "ranks_sql"):
        start, span = 1508674200000000000, 86400 * 10**9
        for name, fractions, group, filtered in [
            ("p95", [0.95], False, False),
            ("three", [0.5, 0.95, 0.99], False, False),
            ("by_measurement", [0.5, 0.95], True, False),
            ("temperature", [0.95], False, True),
        ]:
            terms = [f"percentile(value,{p})" for p in fractions]
            body = dict(table="readings", start=start, end=start + span,
                        origin=start, interval=span,
                        aggregates=[["percentile", "value", p] for p in fractions])
            where = f"time >= {start} AND time < {start + span}"
            if filtered:
                where += " AND measurement='Temperature'"
                body["filters"] = [["measurement", "eq", "Temperature"]]
            if group:
                terms.insert(0, "measurement")
                body["group_by"] = ["measurement"]
                where += " GROUP BY measurement"
            yield "sql", name, "/datasets/domoticz_archive/sql", dict(
                sql=f"SELECT {', '.join(terms)} FROM readings WHERE {where}")
            if suite == "ranks":
                yield "json", name, "/datasets/domoticz_archive/aggregate", body
        return
    if suite in ("statistics", "statistics_archive"):
        full = suite == "statistics_archive"
        start = 0 if full else 1508674200000000000
        span = 2**63 - 1 if full else 86400 * 10**9
        for name, ops in [
            ("moments", ["variance", "stddev"]),
            ("extrema", ["min", "min_time", "max", "max_time"]),
            ("median", ["median"]),
        ]:
            if full and name == "median":
                continue  # The exact median retains samples under a fixed byte budget.
            expressions = ", ".join(f"{op}(value)" for op in ops)
            yield "sql", name, "/datasets/domoticz_archive/sql", dict(
                sql=f"SELECT {expressions} FROM readings WHERE time >= {start} AND time < {start + span}")
            yield "json", name, "/datasets/domoticz_archive/aggregate", dict(
                table="readings", start=start, end=start + span, origin=start, interval=span,
                aggregates=[[op, "value"] for op in ops])
        return
    if suite == "grouped":
        end = 2**63 - 1
        for name, condition, filters in [
            ("groups", "", []),
            ("selective_groups", " WHERE metric_id = 197", [["metric_id", "between", [197, 197]]]),
        ]:
            # Native buckets carry a time field, SQL groups omit it.
            yield "sql", "sql_" + name, "/datasets/domoticz_archive/sql", dict(
                sql="SELECT measurement, COUNT(*), SUM(value), MIN(value), MAX(value), "
                    "AVG(value) FROM readings" + condition + " GROUP BY measurement")
            yield "json", "json_" + name, "/datasets/domoticz_archive/aggregate", dict(
                table="readings", start=0, end=end, interval=end, group_by=["measurement"],
                **({"filters": filters} if filters else {}), aggregates=[["count", "*"], ["sum", "value"], ["min", "value"],
                                             ["max", "value"], ["avg", "value"]])
        return
    if suite == "raw":
        if not dataset:
            for case in cases(False):
                if case[1] in ("equal", "absent", "integer", "integer_in", "combined", "combined_in"):
                    yield case
        return
    if suite == "metrics":
        if not dataset:
            for seconds in (1, 10, 50):
                for label, filters in [("all", {}), ("two", {"sampler_name": ["request-5", "request-6"]})]:
                    yield ("run", f"{seconds}s_{label}", "/runs/example/query",
                           dict(table="requests_reduced", start_us=0, end_us=seconds * 1000000,
                                metrics_bucket_us=1000000, filters=filters))
        return
    controls = ("equal", "in", "combined") if dataset else ("absent", "in", "filtered_metrics")
    for case in cases(dataset):
        if suite != "controls" or case[1] in controls:
            yield case


def measure(call, dataset, channel, repeats, expected, suite):
    for kind, name, path, body in suite_cases(dataset, suite):
        times, rss = [], []
        for i in range(repeats + 1):
            result = call(path, body)
            if suite in ("statistics", "statistics_archive", "ranks") and kind == "json":
                # Single native bucket includes its lower bound ahead of the measures.
                assert result["columns"][0] == "time"
                result["columns"] = result["columns"][1:]
                result["rows"] = [row[1:] for row in result["rows"]]
            rows = result["rows"]
            assert (len(rows) == 0) == (name == "absent"), (name, len(rows))
            digest = hashlib.sha256(json.dumps(
                [result["columns"], rows], separators=(",", ":")).encode()).hexdigest()
            key = dataset, name
            assert expected.setdefault(key, digest) == digest, (channel, kind, name)
            if i:
                times.append(result["ms"])
                rss.append(result["rss"])
        print(channel if not dataset else kind, name, len(rows), digest,
              round(statistics.median(times), 4), max(rss), flush=True)


def direct(binary, root, dataset, repeats, expected, suite):
    with subprocess.Popen([binary, root], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as proc:
        def call(path, body):
            print(json.dumps(dict(path=path, body=body)), file=proc.stdin, flush=True)
            return json.loads(proc.stdout.readline())
        measure(call, dataset, "embedded", repeats, expected, suite)
        proc.stdin.close()
        if proc.wait():
            raise subprocess.CalledProcessError(proc.returncode, proc.args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("binaries", "archive", "platform_profile", "embedded_profile"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--repeats", type=int, default=9)
    parser.add_argument("--suite", choices=["main", "controls", "metrics", "raw", "grouped", "statistics", "statistics_archive", "ranks", "ranks_sql"], default="main")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    binaries = args.binaries
    expected = {}
    direct(binaries / "driver", args.archive, True, args.repeats, expected, args.suite)
    if args.suite in ("grouped", "statistics", "statistics_archive", "ranks", "ranks_sql"):
        return
    with tempfile.TemporaryDirectory() as work:
        fixture = Path(work) / "fixture"
        fixture.mkdir()
        os.environ["BT_BENCH_BLOCK_SECONDS"] = "10"
        os.environ["BT_STORAGE_PROFILE"] = "1"
        env = dict(os.environ, BT_EXPORT_FIXTURE=str(fixture), BT_FIXTURE_SECONDS="50",
                   BT_FIXTURE_BATCH_MS="1000")
        env.pop("BT_FIXTURE_MS", None)
        subprocess.run([binaries / "embedded"], check=True, env=env)
        for channel, profile in [("http", args.platform_profile),
                                 ("embedded", args.embedded_profile)]:
            root = Path(work) / channel
            root.mkdir()
            managed(binaries / "server", fixture, root, profile, 1)
            if channel == "embedded":
                direct(binaries / "driver", root, False, args.repeats, expected, args.suite)
                continue
            with serve(binaries / "server", root) as post:
                def call(path, body):
                    start = perf_counter()
                    response = post(path, body)
                    response["ms"] = (perf_counter() - start) * 1000
                    response["rss"] = post("/status")["memory"]["rss_bytes"]
                    return response
                measure(call, False, channel, args.repeats, expected, args.suite)


if __name__ == "__main__":
    main()
