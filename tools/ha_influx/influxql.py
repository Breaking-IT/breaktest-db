"""Read-only InfluxQL for Home Assistant's single-expression sensors."""

from collections import defaultdict
from .query import (
    Parser,
    REDUCERS,
    UNITS,
    compare,
    duration,
    reduce_points,
    stamp,
)
from .store import MAX_ROWS, MAX_TIME


def series(name, columns, values):
    return {"name": name, "columns": columns, "values": values}


def show(p, store):
    if p.take("databases"):
        p.done()
        return [series("databases", ["name"], [[store.dataset]])]
    if p.take("measurements"):
        p.done()
        names = store.measurements()
        return (
            [series("measurements", ["name"], [[x] for x in sorted(names)])]
            if names
            else []
        )
    field = p.take("field")
    if not field:
        p.need("tag")
    p.need("keys")
    measure = p.name() if p.take("from") else None
    p.done()
    result = defaultdict(set)
    kinds = {bool: "boolean", int: "integer", float: "float", str: "string"}
    for _, m, tags, fields in p.fetch(store, measure):
        if field:
            result[m].update((k, kinds[type(v)]) for k, v in fields.items())
        else:
            result[m].update((k,) for k in tags)
    return [
        series(m, ["fieldKey", "fieldType"] if field else ["tagKey"], sorted(keys))
        for m, keys in sorted(result.items())
        if keys
    ]


def buckets(p, rows, fn, width, fill):
    if not width:
        if not fn:
            return rows
        reduced = reduce_points(fn, rows)
        if fn in ("sum", "mean", "spread", "count"):
            return [(p.start, v) for _, v in reduced]
        return reduced
    if not fn or fn in ("derivative", "difference", "integral"):
        raise ValueError("unsupported time aggregation")
    end = p.now + 1 if p.end == MAX_TIME else p.end
    if (end - p.start) // width >= MAX_ROWS:
        raise ValueError("restrict GROUP BY time range")
    groups = defaultdict(list)
    for t, v in rows:
        if t < end:
            groups[t // width * width].append((t, v))
    if not groups:
        return []
    out = []
    prev = None
    for t in range(p.start // width * width, end, width):
        if t in groups:
            prev = reduce_points(fn, groups[t])[0][1]
            out.append((t, prev))
        elif fill != "none":
            value = (
                prev
                if fill == "previous"
                else (0 if fn == "count" else None)
                if fill == "null"
                else fill
            )
            out.append((t, value))
    return out


def select(p, store, epoch):
    name = p.name()
    fn = None
    if p.take("("):
        fn = name.lower()
        if fn not in REDUCERS:
            raise ValueError("unsupported function")
        field = p.name()
        p.need(")")
    else:
        field = name
    alias = p.name() if p.take("as") else fn or field
    p.need("from")
    measure = p.name()
    if p.take("."):
        if measure != "autogen":
            raise ValueError("only default retention supported")
        measure = p.name()
    if p.take("where"):
        p.where()
    width = None
    keys = []
    fill = "null"
    if p.take("group"):
        p.need("by")
        while True:
            if p.take("time"):
                p.need("(")
                width = duration(p.pop())
                p.need(")")
            else:
                keys.append(p.name())
            if not p.take(","):
                break
        if p.take("fill"):
            p.need("(")
            fill = p.pop().lower()
            if fill not in ("previous", "null", "none"):
                fill = float(fill)
            p.need(")")
    desc = False
    if p.take("order"):
        p.need("by")
        p.need("time")
        desc = p.take("desc")
        if not desc:
            p.take("asc")
    limit = p.number() if p.take("limit") else MAX_ROWS
    offset = p.number() if p.take("offset") else 0
    p.done()
    if len(keys) > 16:
        raise ValueError("too many group keys")
    if epoch and epoch not in UNITS:
        raise ValueError("invalid epoch")
    groups = defaultdict(list)
    for t, _, tags, fields in p.fetch(
        store, measure, selector=fn if not width and not keys else None, field=field
    ):
        if field not in fields:
            continue
        if all(compare(tags.get(k, fields.get(k)), op, v) for k, op, v in p.conditions):
            groups[tuple((k, tags[k]) for k in keys if k in tags)].append(
                (t, fields[field])
            )
    if (
        width
        and len(groups)
        * (
            (min(p.end, p.now + 1 if p.end == MAX_TIME else p.end) - p.start) // width
            + 2
        )
        > MAX_ROWS
    ):
        raise ValueError("too many time groups")
    output = []
    remaining = MAX_ROWS
    for key, rows in sorted(groups.items()):
        results = buckets(p, rows, fn, width, fill)
        if desc:
            results.reverse()
        values = [
            [t // UNITS[epoch] if epoch else stamp(t), v]
            for t, v in results[offset : offset + limit]
        ]
        if not values:
            continue
        remaining -= len(values)
        if remaining < 0:
            raise ValueError("output limit")
        item = series(measure, ["time", alias], values)
        if key:
            item["tags"] = dict(key)
        output.append(item)
    return output


def query(store, q, db, epoch=None):
    if db and db != store.dataset:
        raise ValueError("unknown database")
    p = Parser(q)
    if p.take("show"):
        items = show(p, store)
    else:
        p.need("select")
        if db != store.dataset:
            raise ValueError("database required")
        items = select(p, store, epoch)
    result = {"statement_id": 0}
    if items:
        result["series"] = items
    return {"results": [result]}
