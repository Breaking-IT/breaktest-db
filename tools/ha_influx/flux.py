"""A bounded Flux pipeline over the HA samples table, returned as annotated CSV."""

import csv
import io
from collections import defaultdict
from .query import Parser, REDUCERS, duration, compare, reduce_points, stamp
from .store import MAX_ROWS


class Timestamp(int):
    pass


TIMES = {"_time", "_start", "_stop"}
FUNCTIONS = REDUCERS - {"spread", "integral", "difference", "derivative"}


def csv_result(tables, keys):
    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    for i, rows in enumerate(tables):
        if not rows:
            continue
        cols = list(dict.fromkeys(k for row in rows for k in row))
        kinds = {bool: "boolean", str: "string", int: "long", float: "double"}
        types = []
        for k in cols:
            values = {type(row[k]) for row in rows if k in row}
            if len(values) > 1:
                raise ValueError("mixed Flux column types")
            types.append(
                "dateTime:RFC3339"
                if k in TIMES or Timestamp in values
                else kinds[values.pop()]
            )
        writer.writerow(["#datatype", "string", "long", *types])
        writer.writerow(
            ["#group", "false", "false", *(str(k in keys).lower() for k in cols)]
        )
        writer.writerow(["#default", "_result", "", *([""] * len(cols))])
        writer.writerow(["", "result", "table", *cols])
        for row in rows:
            writer.writerow(
                [
                    "",
                    "",
                    i,
                    *(
                        stamp(row[k])
                        if (k in TIMES and k in row)
                        or isinstance(row.get(k), Timestamp)
                        else str(row[k]).lower()
                        if type(row.get(k)) is bool
                        else row.get(k, "")
                        for k in cols
                    ),
                ]
            )
            if buf.tell() > 16 * 1024 * 1024:
                raise ValueError("response budget")
        writer.writerow([])
    return buf.getvalue().encode()


def args(p, allowed):
    result = {}
    if not p.take(")"):
        while True:
            key = p.pop()
            if key not in allowed or key in result:
                raise ValueError("unsupported argument")
            p.need(":")
            if key == "columns":
                p.need("[")
                val = []
                if not p.take("]"):
                    while True:
                        val.append(p.name())
                        if p.take("]"):
                            break
                        p.need(",")
            elif key in ("start", "stop"):
                val = p.instant(True)
            elif key in ("n", "offset"):
                val = p.number()
            elif key in ("every", "unit"):
                val = duration(p.pop())
            elif key in ("desc", "createEmpty"):
                val = p.pop()
                if val not in ("true", "false"):
                    raise ValueError("expected boolean")
                val = val == "true"
            else:
                val = p.name()
            result[key] = val
            if p.take(")"):
                break
            p.need(",")
    return result


def reduce_table(rows, keys, fn):
    if fn not in FUNCTIONS:
        raise ValueError("unsupported Flux function")
    if fn == "first":
        return rows[:1]
    if fn == "last":
        return rows[-1:]
    if fn in ("min", "max"):
        return [(min if fn == "min" else max)(rows, key=lambda r: r["_value"])]
    result = {k: v for k, v in rows[0].items() if k in keys}
    result["_value"] = reduce_points(fn, [(0, r["_value"]) for r in rows])[0][1]
    return [result]


def transform(rows, keys, fn, a):
    if fn == "sort":
        return sorted(
            rows,
            key=lambda r: tuple(r[k] for k in a.get("columns", ["_value"])),
            reverse=a.get("desc", False),
        )
    if fn == "limit":
        start = a.get("offset", 0)
        return rows[start : start + a["n"]]
    if fn == "aggregateWindow":
        if a["fn"] == "count" and a.get("createEmpty", True):
            raise ValueError("use createEmpty:false for window counts")
        width = a["every"]
        windows = defaultdict(list)
        for r in rows:
            windows[r["_time"] // width * width].append(r)
        output = []
        for start, window in sorted(windows.items()):
            v = reduce_table(window, keys, a["fn"])[0]["_value"]
            output.append(
                {
                    **{k: x for k, x in window[0].items() if k in keys},
                    "_time": min(start + width, window[0]["_stop"]),
                    "_value": v,
                }
            )
        return output
    if a.get("column", "_value") != "_value":
        raise ValueError("only _value reductions supported")
    if fn == "integral":
        if not {"_start", "_stop"} <= keys:
            raise ValueError("integral requires range bounds")
        result = {k: v for k, v in rows[0].items() if k in keys}
        result["_value"] = reduce_points(
            fn, [(r["_time"], r["_value"]) for r in rows], a["unit"]
        )[0][1]
        return [result]
    return reduce_table(rows, keys, fn)


def query(store, q):
    p = Parser(q)
    if p.take("buckets"):
        p.need("(")
        p.need(")")
        p.done()
        store.read("tags", tag="unit", start=0, end=1)
        return csv_result([[{"name": store.dataset}]], set())
    while p.take("import"):
        name = p.name()
        if name not in ("strings", "regexp"):
            raise ValueError("unsupported import")
        p.imports.add(name)
    p.need("from")
    p.need("(")
    if args(p, {"bucket"}).get("bucket") != store.dataset:
        raise ValueError("unknown bucket")
    p.need("|>")
    p.need("range")
    p.need("(")
    bounds = args(p, {"start", "stop"})
    p.start = bounds["start"]
    p.end = bounds.get("stop", p.now)
    pipeline = []
    allowed = {
        "group": {"columns"},
        "keep": {"columns"},
        "integral": {"unit", "column"},
        "limit": {"n", "offset"},
        "sort": {"columns", "desc"},
        "aggregateWindow": {"every", "fn", "createEmpty"},
    }
    while p.take("|>"):
        fn = p.pop()
        p.need("(")
        if fn == "filter" and not pipeline:
            for word in ("fn", ":", "(", "r", ")", "=>"):
                p.need(word)
            p.where(True)
            p.need(")")
        elif fn == "map":
            p.call(
                "fn",
                ":",
                "(",
                "r",
                ")",
                "=>",
                "(",
                "{",
                "_value",
                ":",
                "r",
                ".",
                "_time",
                "}",
                ")",
                ")",
            )
            pipeline.append(("map", {}))
        elif fn in allowed or fn in FUNCTIONS:
            pipeline.append((fn, args(p, allowed.get(fn, {"column"}))))
        else:
            raise ValueError("unsupported Flux operator or order")
    p.done()
    rows = []
    keys = {"_measurement", "_field", "_start", "_stop"}
    if len(pipeline) > 32:
        raise ValueError("too many stages")
    cells = 0
    for t, m, tags, fields in p.fetch(store, flux=True):
        if any(k.startswith("_") or k in ("table", "result") for k in tags):
            raise ValueError("reserved Flux tag")
        keys.update(tags)
        cells += (len(tags) + 6) * len(fields)
        if len(keys) > 64 or cells > 2000000:
            raise ValueError("reduce Flux input")
        for field, v in fields.items():
            row = {
                **tags,
                "_measurement": m,
                "_field": field,
                "_value": v,
                "_time": t,
                "_start": p.start,
                "_stop": p.end,
            }
            if all(compare(row.get(k), op, x) for k, op, x in p.conditions):
                rows.append(row)
                if len(rows) > MAX_ROWS:
                    raise ValueError("Flux row limit")

    def group():
        groups = defaultdict(list)
        names = sorted(keys)
        for row in rows:
            groups[tuple(row.get(k) for k in names)].append(row)
        return list(groups.values())

    tables = group()
    for fn, a in pipeline:
        if len(a.get("columns", [])) > 64:
            raise ValueError("column limit")
        if fn in ("keep", "map"):
            if fn == "map":
                keys = set()
                rows = [
                    {"_value": Timestamp(r["_time"])} for table in tables for r in table
                ]
            else:
                columns = set(a["columns"])
                keys &= columns
                rows = [
                    {k: v for k, v in r.items() if k in columns}
                    for table in tables
                    for r in table
                ]
            tables = group()
        elif fn == "group":
            keys = set(a.get("columns", []))
            rows = [r for table in tables for r in table]
            tables = group()
        else:
            tables = [transform(r, keys, fn, a) for r in tables if r]
    return csv_result(tables, keys)
