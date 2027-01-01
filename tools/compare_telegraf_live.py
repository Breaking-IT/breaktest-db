"""Read-only live comparison of dockerserver samples in a closed UTC window."""

import argparse
import datetime as dt
import json
import math
import os
import subprocess
import time
import urllib.request
from telegraf_live_profile import tables


def get(a, table):
    req = urllib.request.Request(
        a.url + "/datasets/telegraf_live/query",
        json.dumps(
            dict(table=table, start=a.start * 1000000, end=a.end * 1000000)
        ).encode(),
        {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + os.environ["BREAKTEST_DB_DATASET_READ_TOKEN"],
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def postgres(a, sql):
    cmd = [
        "docker",
        "exec",
        "-i",
        a.container,
        "psql",
        "-XAtq",
        "-U",
        a.user,
        "-d",
        "telegraf",
        "-v",
        "ON_ERROR_STOP=1",
        "-v",
        "host=" + a.host,
    ]
    text = (
        "BEGIN READ ONLY; SET LOCAL statement_timeout='10s'; SET LOCAL lock_timeout='1s'; "
        + sql
        + "; COMMIT;"
    )
    return [
        json.loads(r)
        for r in subprocess.check_output(
            cmd, input=text.encode(), timeout=20
        ).splitlines()
    ]


def matches(x, y):
    if isinstance(x, float) and isinstance(y, (int, float)):
        return math.isclose(x, y, abs_tol=1e-8, rel_tol=1e-9)
    return x == y


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18099")
    parser.add_argument("--host", default="dockerserver")
    parser.add_argument("--container", default="timescaledb")
    parser.add_argument("--user", default="timescaledb")
    parser.add_argument("--end", type=int, default=int(time.time()) - 30)
    parser.add_argument("--start", type=int)
    a = parser.parse_args()
    if a.start is None:
        a.start = a.end - 120
    if not 0 < a.end - a.start <= 900:
        parser.error("choose a 1–900 second window")
    print(
        "UTC",
        *(dt.datetime.fromtimestamp(t, dt.UTC).isoformat() for t in (a.start, a.end)),
    )
    total = bad = 0
    for table, fields in tables.items():
        bt = get(a, table)
        columns = [n for n, _, _ in fields if n != "influx_extra"]
        selected = [bt["columns"].index(n) for n in columns]
        rows = [
            [row[i] for i in selected]
            for row in bt["rows"]
            if row[bt["columns"].index("host")] == a.host
        ]
        sqlfields = ",".join(f'"{c}"' for c in columns[1:])
        ref = postgres(
            a,
            f"""SELECT json_build_array((extract(epoch from time)*1000000)::bigint,{sqlfields})
            FROM public.{table} WHERE host=:'host' AND time>=to_timestamp({a.start}) AND time<to_timestamp({a.end})""",
        )
        # Match by timestamp and all typed text tags, including container ID.
        order = [i for i, f in enumerate(fields) if f[1] == "text"]

        def key(row):
            return (row[0], *(str(row[i]) for i in order))

        rows.sort(key=key)
        ref.sort(key=key)
        wrong = {
            c: sum(not matches(x[i], y[i]) for x, y in zip(rows, ref))
            for i, c in enumerate(columns)
        }
        wrong = {k: v for k, v in wrong.items() if v}
        print(table, len(ref), len(rows), len(columns), wrong)
        if wrong or len(rows) != len(ref) or not ref:
            bad += 1
        total += len(rows)
    print(
        "Total BreakTest DB rows",
        total,
        "measurements with discrepancies or no data",
        bad,
    )
    if bad:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
