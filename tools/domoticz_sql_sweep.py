#!/usr/bin/env python3
"""Read-only Domoticz SQL workload. Run against a release build with --features studio."""

import argparse
import csv
import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from contextlib import contextmanager

DB = "domoticz_archive"
DAY = "time >= '2026-07-26' AND time < '2026-07-27'"
MONTH = "time >= '2026-07-01' AND time < '2026-08-01'"
YEAR = "time >= '2025-01-01' AND time < '2026-01-01'"
PV = "name = 'PV-Sum'"
WIND = "name = 'Wind' AND measurement IN ('Speed','Gust')"
TEMP = "measurement = 'Temperature'"
SPARSE = "measurement IN ('Setpoint','Gas-usage')"


def cases():
    for label, expr in [
        ("rows", "COUNT(*)"),
        ("numeric", "COUNT(value)"),
        ("text", "COUNT(text_value)"),
        ("name", "COUNT(name)"),
        ("average", "AVG(value)"),
        ("sum", "SUM(value)"),
        ("min_max", "MIN(value), MAX(value)"),
        ("first_last", "FIRST(value), LAST(value)"),
        ("time_bounds", "MIN(time), MAX(time)"),
        ("integer", "AVG(metric_id), SUM(metric_id)"),
        ("stats", "COUNT(*),COUNT(value),AVG(value),SUM(value),MIN(value),MAX(value)"),
        ("math", "MAX(value)-MIN(value) AS spread, AVG(value)*1.8+32 AS scaled"),
    ]:
        yield "all." + label, f"SELECT {expr} FROM readings"

    for label, predicate in [
        ("pv", PV),
        ("temperature", TEMP),
        ("field", "field = 'value'"),
        ("idx", "idx = '711'"),
        ("id", "metric_id = 107"),
        ("absent", "name = 'missing_sensor_000'"),
        ("empty", "name = ''"),
        ("ne", "measurement != 'Instant'"),
        ("angle", "measurement <> 'Instant'"),
        ("in", SPARSE),
        ("or", "measurement = 'Setpoint' OR measurement = 'Gas-usage'"),
        ("not_in", "measurement NOT IN ('Setpoint','Gas-usage')"),
        ("two_ne", "measurement != 'Setpoint' AND measurement != 'Gas-usage'"),
        ("like", "measurement LIKE 'Temp%'"),
        ("not_like", "measurement NOT LIKE 'Temp%'"),
        ("name_prefix", "name LIKE 'PV%'"),
        ("text_gt", "name > 'P'"),
        ("text_lt", "measurement < 'Gas'"),
        ("value_gt", "value > 10"),
        ("value_lt", "value < 0"),
        ("value_absent", "value > 1e30"),
        ("between", "value BETWEEN 10 AND 20"),
        ("range", "value >= 10 AND value <= 20"),
        ("outside", "value NOT BETWEEN 10 AND 20"),
        ("outside_or", "value < 10 OR value > 20"),
        ("is_null", "value IS NULL"),
        ("present", "value IS NOT NULL"),
        ("text_present", "text_value IS NOT NULL"),
        ("text_null", "text_value IS NULL"),
        ("integer_in", "metric_id IN (107,179,183,300)"),
        ("integer_range", "metric_id >= 100 AND metric_id < 200"),
        ("int_not_in", "metric_id NOT IN (107,179,183,300)"),
        ("wind", WIND),
        ("three_text", WIND + " AND field = 'value'"),
        ("pv_positive", PV + " AND value > 0"),
        ("positive_pv", "value > 0 AND " + PV),
        ("four", PV + " AND idx = '711' AND metric_id = 107 AND value >= 1"),
        ("mixed", "(" + PV + " OR " + TEMP + ") AND value > 10"),
        ("columns_or", TEMP + " OR value < 0"),
        ("different_or", "name = 'Wind' OR idx = '711'"),
    ]:
        yield "where." + label, f"SELECT COUNT(*), AVG(value) FROM readings WHERE {predicate}"

    for label, predicate in [
        ("plain", ""),
        ("eq", PV),
        ("ne", "measurement != 'Instant'"),
        ("prefix", "name LIKE 'PV%'"),
        ("in", SPARSE),
        ("not_in", "measurement NOT IN ('Setpoint','Gas-usage')"),
        ("negative", "value < 0"),
        ("multi", WIND + " AND value > 0"),
        ("historical", "name = 'modulation_level'"),
        ("missing_text", "name = 'missing_sensor_000'"),
        ("missing_number", "metric_id = 999999"),
        ("missing_value", "value > 1e30"),
        ("mixed_or", TEMP + " OR value < 0"),
        ("null", "text_value IS NOT NULL"),
    ]:
        where = " WHERE " + predicate if predicate else ""
        yield "latest." + label, f"SELECT * FROM readings{where} ORDER BY time DESC LIMIT 1000"
    yield "raw.earliest", "SELECT * FROM readings ORDER BY time LIMIT 1000"
    yield "raw.narrow", "SELECT time,value FROM readings ORDER BY time DESC LIMIT 1000"
    yield (
        "raw.math",
        "SELECT time, value*1.8+32 AS fahrenheit FROM readings WHERE "
        + TEMP
        + " ORDER BY time DESC LIMIT 1000",
    )

    for label, window in [("day", DAY), ("month", MONTH), ("year", YEAR)]:
        yield "range." + label, f"SELECT COUNT(*),AVG(value),SUM(value) FROM readings WHERE {window}"
        yield (
            "range." + label + "_wind",
            f"SELECT COUNT(*),AVG(value),SUM(value) FROM readings WHERE {window} AND {WIND}",
        )
    for dim in ("measurement", "name", "idx", "field", "metric_id", "name,measurement"):
        yield (
            "group." + dim.replace(",", "_"),
            f"SELECT {dim}, COUNT(*) AS n, AVG(value) AS mean FROM readings GROUP BY {dim} ORDER BY n DESC LIMIT 20",
        )
    yield "group.latest", "SELECT name,LAST(value) FROM readings GROUP BY name"
    yield "group.count", "SELECT measurement,COUNT(*) FROM readings GROUP BY measurement"
    yield (
        "group.wind",
        f"SELECT measurement,COUNT(*),AVG(value) FROM readings WHERE {WIND} GROUP BY measurement",
    )
    yield (
        "group.top",
        "SELECT name,MAX(value) AS peak FROM readings GROUP BY name ORDER BY peak DESC LIMIT 10",
    )
    for label, interval, predicate, group in [
        ("daily", "1d", "", ""),
        ("daily_pv", "1d", PV, ""),
        ("daily_groups", "1d", "", ", measurement"),
        ("hourly", "1h", MONTH, ""),
        ("hourly_wind", "1h", MONTH + " AND " + WIND, ", measurement"),
        ("day_minute", "1m", DAY, ""),
        ("daily_numeric", "1d", "value >= 10", ""),
    ]:
        where = " WHERE " + predicate if predicate else ""
        yield (
            "bucket." + label,
            (
                f"SELECT TIME_BUCKET('{interval}',time) AS bucket{group}, COUNT(*),AVG(value) "
                f"FROM readings{where} GROUP BY bucket{group} ORDER BY bucket DESC LIMIT 5000"
            ),
        )

    for label, query in [
        ("p95_pv", "SELECT P95(value) FROM readings WHERE " + PV),
        ("p95_month", "SELECT P50(value), P95(value), P99(value) FROM readings WHERE " + MONTH),
        ("p95_group", "SELECT measurement,P95(value) FROM readings WHERE " + MONTH + " GROUP BY measurement"),
        (
            "moving",
            "SELECT time,AVG(value) OVER (PARTITION BY measurement ORDER BY time ROWS 5 PRECEDING) AS moving FROM readings WHERE "
            + MONTH
            + " AND "
            + WIND
            + " ORDER BY time DESC LIMIT 100",
        ),
        (
            "lag",
            "SELECT time, value-LAG(value) OVER (ORDER BY time) AS diff FROM readings WHERE "
            + PV
            + " ORDER BY time DESC LIMIT 100",
        ),
        ("delta", "SELECT DELTA(value), RATE(value) FROM readings WHERE " + MONTH + " AND " + PV),
        (
            "gapfill",
            "SELECT TIME_BUCKET_GAPFILL('1h',time) AS bucket,AVG(value) FROM readings WHERE "
            + MONTH
            + " AND "
            + WIND
            + " GROUP BY bucket ORDER BY bucket",
        ),
        ("distinct", "SHOW VALUES name FROM readings"),
    ]:
        yield "series." + label, query

    for label, expr in [
        ("regex", "name REGEXP '^PV'"),
        ("tilde", "name ~ '^PV'"),
        ("regexp_like", "REGEXP_LIKE(name, '^PV')"),
        ("ilike", "name ILIKE 'pv%'"),
        ("contains", "name LIKE '%Sum%'"),
        ("suffix", "name LIKE '%Sum'"),
        ("not", "NOT (measurement = 'Instant')"),
    ]:
        yield "syntax." + label, f"SELECT COUNT(*) FROM readings WHERE {expr}"
    yield "syntax.distinct", "SELECT DISTINCT name FROM readings"
    yield "syntax.count_distinct", "SELECT COUNT(DISTINCT name) FROM readings"
    yield "syntax.sum_math", "SELECT SUM(value * 2) FROM readings"

    # Change one part of a plan at a time to isolate common performance cliffs.
    for label, query in [
        (
            "int_count",
            "SELECT metric_id,COUNT(*) AS n FROM readings GROUP BY metric_id ORDER BY n DESC LIMIT 20",
        ),
        ("text_count", "SELECT name,COUNT(*) AS n FROM readings GROUP BY name ORDER BY n DESC LIMIT 20"),
        (
            "two_counts",
            "SELECT name,measurement,COUNT(*) AS n FROM readings GROUP BY name,measurement ORDER BY n DESC LIMIT 20",
        ),
        (
            "int_avg_month",
            f"SELECT metric_id,COUNT(*) AS n,AVG(value) FROM readings WHERE {MONTH} GROUP BY metric_id ORDER BY n DESC LIMIT 20",
        ),
        (
            "two_avg_month",
            f"SELECT name,measurement,COUNT(*) AS n,AVG(value) FROM readings WHERE {MONTH} GROUP BY name,measurement ORDER BY n DESC LIMIT 20",
        ),
        ("last_month", f"SELECT name,LAST(value) FROM readings WHERE {MONTH} GROUP BY name"),
        ("id_with_name", "SELECT COUNT(*),AVG(value) FROM readings WHERE metric_id = 107 AND " + PV),
        ("null_count", "SELECT COUNT(*) FROM readings WHERE value IS NULL"),
        ("nonnull_count", "SELECT COUNT(*) FROM readings WHERE value IS NOT NULL"),
        ("text_count_present", "SELECT COUNT(*) FROM readings WHERE text_value IS NOT NULL"),
        ("numeric_count", "SELECT COUNT(*) FROM readings WHERE value > 10"),
        ("numeric_count_month", f"SELECT COUNT(*), AVG(value) FROM readings WHERE {MONTH} AND value > 10"),
        ("one_not_in", "SELECT COUNT(*), AVG(value) FROM readings WHERE measurement NOT IN ('Instant')"),
        (
            "in_two",
            "SELECT COUNT(*), AVG(value) FROM readings WHERE measurement IN ('Temperature','Instant')",
        ),
        (
            "or_two",
            "SELECT COUNT(*), AVG(value) FROM readings WHERE measurement='Temperature' OR measurement='Instant'",
        ),
        ("before", "SELECT time FROM readings ORDER BY time LIMIT 1"),
        ("after", "SELECT time FROM readings ORDER BY time DESC LIMIT 1"),
        ("time", "SELECT FIRST(time),LAST(time) FROM readings"),
        (
            "raw_wind",
            f"SELECT time,value FROM readings WHERE {MONTH} AND {WIND} ORDER BY time DESC LIMIT 100",
        ),
        (
            "join",
            "SELECT a.time,a.value AS speed,b.value AS gust FROM readings a JOIN readings b ON a.time=b.time AND a.name=b.name "
            "WHERE a.time >= '2026-07-26' AND a.time < '2026-07-27' AND a.name='Wind' AND a.measurement='Speed' AND b.measurement='Gust' ORDER BY a.time DESC LIMIT 100",
        ),
        ("order_value", f"SELECT time,value FROM readings WHERE {DAY} ORDER BY value DESC LIMIT 10"),
        ("having", "SELECT name,COUNT(*) AS n FROM readings GROUP BY name HAVING COUNT(*) > 100"),
        (
            "lag_day",
            f"SELECT time, value-LAG(value) OVER (ORDER BY time) AS diff FROM readings WHERE {PV} AND {DAY} ORDER BY time DESC LIMIT 100",
        ),
    ]:
        yield "control." + label, query


@contextmanager
def studio(binary, store):
    process = subprocess.Popen(
        [binary, "studio", "--local", store, "-d", DB], stdout=subprocess.PIPE, text=True
    )
    api = None
    try:
        link = next((line.strip() for line in process.stdout if line.startswith("http://")), None)
        if not link:
            raise RuntimeError("Studio did not start")
        origin, key = link.split("/#")
        client = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def api(action, sql):
            body = json.dumps(dict(action=action, database=DB, table="readings", sql=sql))
            req = urllib.request.Request(
                origin + "/api",
                data=body.encode(),
                headers={"Origin": origin, "X-Studio-Session": key, "Content-Type": "application/json"},
            )
            with client.open(req, timeout=60) as response:
                return json.load(response)

        api("schema", "")
        yield api
    finally:
        process.terminate()
        # Per-child high-water mark, independent of earlier cases in this sweep.
        if hasattr(os, "wait4") and process.returncode is None:
            for _ in range(300):
                pid, status, usage = os.wait4(process.pid, os.WNOHANG)
                if pid:
                    process.returncode = os.waitstatus_to_exitcode(status)
                    if api is not None:
                        api.peak_mib = round(
                            usage.ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024), 2
                        )
                    break
                time.sleep(0.01)
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        process.stdout.close()


def measure(api, sql, repeats):
    times, wall = [], []
    try:
        for i in range(repeats + 1):
            start = time.perf_counter()
            result = api("run", sql)
            wall.append((time.perf_counter() - start) * 1000)
            times.append(result["elapsed_us"] / 1000)
            digest = hashlib.sha256(json.dumps(result["result"], sort_keys=True).encode()).hexdigest()
            if i == 0:
                count = result["count"]
                reference = digest
                sample = result["result"]["rows"] if count == 1 else None
            elif count != result["count"] or reference != digest:
                raise RuntimeError("inconsistent result for " + sql)
    except urllib.error.HTTPError as error:
        if times or error.code != 400:
            raise
        return dict(error=json.load(error)["error"])
    row = dict(
        first_ms=times[0],
        median_ms=statistics.median(times[1:]),
        warm_ms=json.dumps(times[1:]),
        wall_ms=round(statistics.median(wall[1:]), 3),
        rows=count,
        sha256=reference,
        scalar=json.dumps(sample[0]) if sample else "",
    )
    if sql.startswith("SELECT"):
        plan = api("run", "EXPLAIN " + sql)["result"]
        row["path"] = plan["operation"]
        if row["path"] == "aggregate":
            profile = api("profile", sql)
            row["scan"] = json.dumps(profile["scan"], separators=(",", ":"))
            row["timings"] = json.dumps(profile["timings"], separators=(",", ":"))
    return row


def compare_results(results):
    """Compare equivalent scalar requests, including their treatment of NULL."""
    for a, b in [
        ("where.ne", "where.angle"),
        ("where.in", "where.or"),
        ("where.two_ne", "where.not_in"),
        ("where.between", "where.range"),
        ("where.outside", "where.outside_or"),
        ("where.pv_positive", "where.positive_pv"),
        ("where.ne", "control.one_not_in"),
        ("control.in_two", "control.or_two"),
        ("all.numeric", "control.nonnull_count"),
        ("all.text", "control.text_count_present"),
    ]:
        if a in results and b in results:
            if not results[a].get("scalar") or results[a]["scalar"] != results[b].get("scalar"):
                raise RuntimeError(f"Different or missing scalar results for {a} and {b}")
            print(f"{a} and {b} matched", file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("store")
    parser.add_argument("--binary", default="target/release/breaktest-db")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--match", default="")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("at least one warm repetition is required")
    fields = "case first_ms median_ms warm_ms wall_ms rows path scalar scan timings error sql sha256 peak_mib".split()
    output = csv.DictWriter(sys.stdout, fieldnames=fields, lineterminator="\n")
    output.writeheader()
    results = {}
    for label, sql in cases():
        if args.match not in label:
            continue
        with studio(args.binary, args.store) as api:
            row = measure(api, sql, args.repeats)
        row["peak_mib"] = getattr(api, "peak_mib", "")
        results[label] = row
        output.writerow(dict(case=label, sql=sql, **row))
        sys.stdout.flush()
        print(label, row.get("median_ms", row.get("error")), file=sys.stderr)
    if not results:
        parser.error("no matching cases")
    compare_results(results)


if __name__ == "__main__":
    main()
