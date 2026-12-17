"""Measure grouped reads against an isolated copy with matching *_bench views.

Each materialized view must expose bucket, the dimensions, n, low, high, mean.
Run once per binary against the same snapshot. No writes or view refreshes.
"""
import http.client
import os
import json
from statistics import median
from time import perf_counter

from compare_telegraf import check
from migrate_telegraf import TABLES, arguments, bounds, post, sql, window


def timed_read(a, query):
    conn = http.client.HTTPConnection("127.0.0.1", a.port, timeout=180)
    body = json.dumps(query)
    headers = {"Authorization": "Bearer " + os.environ["BREAKTEST_DB_ADMIN_TOKEN"],
               "Content-Type": "application/json"}
    try:
        start = perf_counter()
        conn.request("POST", f"/datasets/{a.dataset}/aggregate", body, headers)
        response = conn.getresponse()
        data = response.read()
        received = perf_counter()
        if response.status != 200:
            raise RuntimeError(response.status, data[:300])
        decoded = json.loads(data)
        end = perf_counter()
        return (received - start) * 1000, (end - received) * 1000, len(data), decoded
    finally:
        conn.close()


def benchmark(a):
    start, end = bounds(a)
    for table, (dim, field) in TABLES.items():
        dims = ["host"] if dim == "host" else ["host", dim]
        keys = ",".join(dims)
        source = (f"FROM public.{table}_bench WHERE {window(a).replace('time ', 'bucket ')} "
                  f"ORDER BY bucket,{keys}")
        reference = f"SELECT json_build_array((extract(epoch from bucket)*1000000)::bigint,{keys},n,low,high,mean) {source}"
        expected = list(map(json.loads, sql(a, reference)))
        if not expected:
            raise ValueError(f"empty {table} reference")
        query = dict(table=table, start=start, end=end, interval=300000000, group_by=dims,
                     aggregates=[["count", "*"], ["min", field], ["max", field], ["avg", field]])
        raw = post(a, "aggregate", dict(query, use_rollups=False))["rows"]
        check(raw, expected)
        for avg_only in (False, True):
            if avg_only:
                query["aggregates"] = query["aggregates"][-1:]
                raw = [r[:-4] + r[-1:] for r in raw]
            result = post(a, "aggregate", dict(query, explain=True))
            # Serialized comparison also checks the sign of zero.
            if json.dumps(result["rows"]) != json.dumps(raw):
                raise ValueError(f"{table} differs from forced raw")
            measures = "mean" if avg_only else "n,low,high,mean"
            statement = f"SELECT bucket,{keys},{measures} {source};\n"
            lines = sql(a, "\n\\timing on\n" + statement * 13 + "\\timing off\n")
            pg = [float(line.split()[1]) for line in lines if line.startswith(b"Time:")][2:]
            if len(pg) != 11:
                raise RuntimeError("expected English psql timings")
            bt, decode, profiles = [], [], []
            for i in range(13):
                elapsed, parsing, size, data = timed_read(a, query)
                if i >= 2:
                    bt.append(round(elapsed, 3))
                    decode.append(round(parsing, 3))
            for _ in range(7):
                answer = post(a, "aggregate", dict(query, profile=True))
                if answer["profile"]["response_bytes"] != size or answer["rows"] != data["rows"]:
                    raise ValueError(f"{table} profiling changed result")
                profiles.append(answer["profile"])
            profile = {k: median(p[k] for p in profiles) for k in profiles[0]}
            print(json.dumps(dict(dataset=a.dataset, table=table, avg_only=avg_only,
                                  groups=len(raw), plan=result["plan"], timescale_ms=pg,
                                  http_ms=bt, decode_ms=decode, profile=profile,
                                  median_ms=[median(pg), median(bt), median(decode)])), flush=True)


if __name__ == "__main__":
    benchmark(arguments())
