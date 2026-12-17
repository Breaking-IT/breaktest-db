"""Replay a closed UTC day of Telegraf measurements into a NEW dataset.

Uses psql (PG* environment or --container with local socket authentication).
The source must be stable. Failed loads must be discarded, never appended again.
"""
import argparse
import datetime as dt
import http.client
from itertools import groupby
import json
import os
from pathlib import Path
import re
import subprocess
import time

TABLES = {
    "cpu": ("host", "usage_idle"),
    "mem": ("host", "available_percent"),
    "net": ("interface", "bytes_recv"),
    "docker_container_cpu": ("container_name", "usage_percent"),
    "docker_container_mem": ("container_name", "usage"),
}
# Only project fields used by the Raw 2w dashboard. In particular pf contains
# both hyphenated and underscored names that would collide after normalization.
DASHBOARD = {
    "cpu": (["host", "cpu"], ["usage_idle"]),
    "mem": (["host"], ["available_percent"]),
    "disk": (["host", "path"], ["free"]),
    "diskio": (["host", "name"], ["writes", "reads"]),
    "net": (["host", "interface"], ["bytes_recv", "bytes_sent"]),
    "docker_container_cpu": (["container_name"], ["usage_percent"]),
    "docker_container_mem": (["container_name"], ["usage"]),
    "docker_container_net": (["container_name"], ["rx_bytes", "tx_bytes"]),
    "ping": (["name"], ["average_response_ms", "percent_packet_loss"]),
    "temp": (["host", "sensor"], ["temp"]),
    "sensors": (["host", "chip", "feature"], ["temp_input"]),
    "pf": (["host"], ["entries", "match", "searches"]),
    "netstat": (["host"], ["tcp_established", "tcp_listen", "udp_socket"]),
}

TYPES = {"timestamptz": "timestamp_us", "float8": "float64", "int8": "int64",
         "numeric": "uint64", "text": "text"}
NET = "time host interface bytes_recv bytes_sent drop_in drop_out err_in err_out packets_recv packets_sent speed".split()


def arguments(*, importing=False):
    p = argparse.ArgumentParser(description=__doc__)
    if importing:
        p.add_argument("--dashboard", action="store_true", help="project 13 dashboard measurements, treating naive timestamps as UTC")
        p.add_argument("--host", default="127.0.0.1", help="trusted private BreakTest DB host")
        p.add_argument("--rollups", action="store_true", help="add benchmark five-minute summaries")
    p.add_argument("day", type=dt.date.fromisoformat)
    p.add_argument("--dataset", default="telegraf_day")
    p.add_argument("--container", help="run psql via docker exec")
    p.add_argument("--database", default="telegraf")
    p.add_argument("--user", default=os.environ.get("PGUSER", "postgres"))
    p.add_argument("--port", type=int, default=8099, help="local BreakTest DB port")
    a = p.parse_args()
    if not re.fullmatch("[a-z0-9_]{1,64}", a.dataset) or a.day >= dt.datetime.now(dt.UTC).date():
        p.error("expected a valid dataset ID and a completed UTC day")
    return a


def sql(a, query):
    cmd = ["docker", "exec", "-i", a.container] if a.container else []
    cmd += ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", a.user, "-d", a.database]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        proc.stdin.write(("BEGIN READ ONLY; SET LOCAL TIME ZONE 'UTC'; "
                          "SET LOCAL lock_timeout='2s'; SET LOCAL statement_timeout='5min'; "
                          + query + "; COMMIT;\n").encode())
        proc.stdin.close()
        try:
            yield from proc.stdout
        finally:
            proc.stdout.close()
        if proc.wait():
            raise RuntimeError("psql failed")


def post(a, action, data):
    body = data if isinstance(data, bytes) else json.dumps(data).encode()
    conn = http.client.HTTPConnection(getattr(a, "host", "127.0.0.1"), a.port, timeout=180)
    try:
        conn.request("POST", f"/datasets/{a.dataset}/{action}", body,
                     {"Authorization": "Bearer " + os.environ["BREAKTEST_DB_ADMIN_TOKEN"],
                      "Content-Type": "application/json"})
        response = conn.getresponse()
        result = response.read()
        if response.status != 200:
            raise RuntimeError(action, response.status, result[:300])
        return json.loads(result)
    finally:
        conn.close()


def bounds(a):
    day = (a.day - dt.date(1970, 1, 1)).days
    return day * 86400000000, (day + 1) * 86400000000


def window(a):
    return f"time >= '{a.day} 00:00+00' AND time < '{a.day + dt.timedelta(days=1)} 00:00+00'"


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def plan(table, columns, project=False):
    if columns.get("time") != "timestamptz":
        raise ValueError(f"{table} requires timestamptz")
    names = NET if table == "net" and not project else ["time"] + [n for n in columns if n != "time"]
    fields, expressions, mapping = [], [], {}
    for name in names:
        key = re.sub("[^a-z0-9_]", "_", name.lower())
        if key in mapping or len(key) > 64:
            raise ValueError(f"ambiguous or long column {name}")
        mapping[key] = name
        fields.append([key, TYPES[columns[name]], name != "time"])
        expressions.append("(extract(epoch from time)*1000000)::bigint" if name == "time" else quote(name))
    extra = [c for c in columns if c not in names]
    if extra:
        # Store sparse protocol counters as exact JSON text, only for nonempty rows.
        fields.append(["extra_fields", "text", True])
        mapping["extra_fields"] = extra
        keys = ",".join("'" + k + "'" for k in NET)
        expressions.append(f"CASE WHEN ROW({','.join(map(quote, extra))}) IS NULL THEN NULL "
                           f"ELSE jsonb_strip_nulls(to_jsonb(t)-ARRAY[{keys}])::text END")
    if len(fields) > 64:
        raise ValueError(f"{table} exceeds column limit")
    return fields, expressions, mapping


def batches(lines):
    batch, size = [], 0
    for line in lines:
        if len(line) > 7 << 20:
            raise ValueError("oversized row")
        if batch and (len(batch) == 16384 or size + len(line) > 7 << 20):
            yield batch
            batch, size = [], 0
        batch.append(line)
        size += len(line) + 1
    if batch:
        yield batch


def flush_groups(lines, align):
    # A split floating-point bucket can force a raw replay to preserve sum order.
    if not align:
        yield lines
        return
    for _, group in groupby(lines, lambda line: int(line[1:line.index(b",")]) // 3600000000):
        yield group


def migrate(a):
    profile = {"version": 1, "lifecycle": "continuous", "tables": {},
               "settings": {"flush_ms": 60000, "flush_rows": 100000, "flush_bytes": 60 << 20}}
    selects, mapping = {}, {}
    for table in (DASHBOARD if a.dashboard else TABLES):
        schema = f"""SELECT json_build_array(column_name,udt_name)
          FROM information_schema.columns WHERE table_schema='public' AND table_name='{table}'
          ORDER BY ordinal_position"""
        columns = dict(map(json.loads, sql(a, schema)))
        if a.dashboard:
            dims, measures = DASHBOARD[table]
            if columns["time"] == "timestamp":
                columns["time"] = "timestamptz"  # extract(epoch) interprets wall time as UTC
            columns = {n: columns[n] for n in ["time", *dims, *measures]}
            fields, expr, mapping[table] = plan(table, columns, project=True)
        else:
            fields, expr, mapping[table] = plan(table, columns)
        profile["tables"][table] = fields
        selects[table] = f"SELECT json_build_array({','.join(expr)}) FROM public.{table} t WHERE {window(a)} ORDER BY time"
    if a.dashboard and a.rollups:
        profile["grouped_rollups"] = {
            table: dict(dimensions=dims, fields=measures, intervals=[60000000, 300000000])
            for table, (dims, measures) in DASHBOARD.items()
        }
    elif a.rollups:
        profile["grouped_rollups"] = {
            table: dict(dimensions=sorted({"host", dim}), fields=[field], intervals=[300000000])
            for table, (dim, field) in TABLES.items()
        }
    with Path(a.dataset + ".json").open("x") as f:
        json.dump(dict(day=str(a.day), profile=profile, mapping=mapping), f, indent=2)
    post(a, "create", profile)
    start, end = bounds(a)
    for table, query in selects.items():
        before = time.perf_counter()
        count = 0
        align = a.rollups and (a.dashboard or table in ("cpu", "docker_container_cpu"))
        for group in flush_groups(sql(a, query), align):
            for batch in batches(group):
                post(a, "append", b'{"table":"' + table.encode() + b'","rows":[' + b','.join(batch) + b']}')
                count += len(batch)
            post(a, "flush", {})
        elapsed = time.perf_counter() - before
        result = post(a, "aggregate", dict(table=table, start=start, end=end,
                      interval=end-start, aggregates=[["count", "*"]]))
        if not count or result["rows"] != [[start, count]]:
            raise RuntimeError(table, count, result)
        print(table, count, round(elapsed, 3), "seconds through flush", flush=True)


if __name__ == "__main__":
    migrate(arguments(importing=True))
