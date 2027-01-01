"""Check five-minute buckets and measure warm full-day reads on an isolated replay."""
import json
import math
import statistics
import time

from migrate_telegraf import TABLES, arguments, bounds, post, sql, window


def check(actual, reference):
    def keyed(rows):
        result = {tuple(row[:-4]): row[-4:] for row in rows}
        if len(result) != len(rows):
            raise ValueError("duplicate bucket keys")
        return result

    left, right = keyed(actual), keyed(reference)
    if left.keys() != right.keys():
        raise ValueError("different time or dimension keys")
    for key, values in left.items():
        for x, y in zip(values, right[key]):
            if x == y:
                continue
            if (x is None or y is None or isinstance(x, int) and isinstance(y, int)
                    or not math.isclose(x, y, rel_tol=1e-10, abs_tol=1e-9)):
                raise ValueError((key, values, right[key]))


def compare(a):
    start, end = bounds(a)
    for table, (dim, field) in TABLES.items():
        dims = ["host"] if dim == "host" else ["host", dim]
        keys = ",".join(dims)
        bucket = "time_bucket(interval '5 minutes',time)"
        measures = f"count(*),min({field}),max({field}),avg({field})"
        source = f"FROM public.{table} WHERE {window(a)} GROUP BY {bucket},{keys} ORDER BY {bucket},{keys}"
        query = f"SELECT json_build_array((extract(epoch from {bucket})*1000000)::bigint,{keys},{measures}) {source}"
        expected = list(map(json.loads, sql(a, query)))
        payload = dict(table=table, start=start, end=end, interval=300000000, group_by=dims,
                       aggregates=[["count", "*"], ["min", field], ["max", field], ["avg", field]])
        rows = post(a, "aggregate", payload)["rows"]
        if not rows:
            raise ValueError("empty replay")
        check(rows, expected)
        # psql times the statement and local transfer, excluding process startup.
        statement = f"SELECT {bucket},{keys},{measures} {source};\n"
        lines = sql(a, "\n\\timing on\n" + statement * 5 + "\\timing off\n")
        pg = [float(line.split()[1]) for line in lines if line.startswith(b"Time:")]
        if len(pg) != 5:
            raise RuntimeError("expected five psql timings with English locale")
        bt = []
        for _ in range(5):
            before = time.perf_counter()
            post(a, "aggregate", payload)
            bt.append(round((time.perf_counter() - before) * 1000, 3))
        print(json.dumps(dict(table=table, rows=sum(r[-4] for r in rows), buckets=len(rows),
                              timescale_ms=pg, breaktest_ms=bt,
                              median_ms=[statistics.median(v) for v in (pg, bt)])), flush=True)


if __name__ == "__main__":
    compare(arguments())
