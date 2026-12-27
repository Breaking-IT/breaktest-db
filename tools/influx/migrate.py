"""Reconcile immutable windows. The destination itself is the resume journal."""

import csv
import io
import json
import urllib.parse
import urllib.request
from ..influx_export import source, types, escaped, field, NoRedirect
from .store import MAX_TIME, MAX_ROWS, PREFIX
from .timestamps import nanos, stamp, SECOND


def limit(points):
    if len(points) >= MAX_ROWS:
        raise ValueError("reduce --window-seconds")


def v1(url, database):
    query = source(url, database)
    names = types(query("SHOW FIELD KEYS"), [])
    if not names:
        raise ValueError("no measurements found")

    def fetch(lo, hi):
        points = {}
        # One request per window even with hundreds of unit measurements.
        sql = f"SELECT * FROM /.*/ WHERE time >= {lo} AND time < {hi} GROUP BY *"
        for item in query(sql):
            m = item["name"]
            cols = item["columns"]
            if m not in names or cols[0] != "time" or len(set(cols)) != len(cols):
                raise ValueError("ambiguous columns")
            tags = tuple(sorted((k, v) for k, v in item.get("tags", {}).items() if v))
            for row in item["values"]:
                t = row[0]
                if not lo <= t < hi:
                    raise ValueError("timestamp outside range")
                dst = points.setdefault((t, m, tags), {})
                for k, v in zip(cols[1:], row[1:], strict=True):
                    if v is not None:
                        kind = names[m][k]
                        field(kind, v)
                        dst[k] = float(v) if kind == "float" else v
                limit(points)
        return points

    return fetch


def v2(url, bucket, org, token):
    if not org or not token or "$" in bucket:
        raise ValueError("set organization, bucket and INFLUX_TOKEN")
    client = urllib.request.build_opener(NoRedirect, urllib.request.ProxyHandler({}))
    path = url + "/api/v2/query?" + urllib.parse.urlencode({"org": org})

    def fetch(lo, hi):
        q = f"from(bucket:{json.dumps(bucket,ensure_ascii=False)}) |> range(start:{stamp(lo)},stop:{stamp(hi)})"
        req = urllib.request.Request(
            path,
            json.dumps(
                {
                    "query": q,
                    "type": "flux",
                    "dialect": {"annotations": ["datatype", "group", "default"]},
                }
            ).encode(),
            headers={
                "Content-Type": "application/json",
                "Authorization": "Token " + token,
                "Accept": "application/csv",
            },
        )
        points = {}
        with client.open(req, timeout=90) as reply:
            kinds = None
            header = None
            for row in csv.reader(
                io.TextIOWrapper(reply, encoding="utf-8", newline=""), strict=True
            ):
                if not row:
                    continue
                if row[0] == "#datatype":
                    kinds = row
                    header = None
                elif row[0] in ("#group", "#default"):
                    continue
                elif header is None:
                    if not kinds or "_value" not in row or len(set(row)) != len(row):
                        raise ValueError("unexpected Flux response")
                    header = row
                    kind = kinds[header.index("_value")]
                else:
                    obj = dict(zip(header, row, strict=True))
                    t = nanos(obj.pop("_time"))
                    if not lo <= t < hi:
                        raise ValueError("timestamp outside range")
                    m = obj.pop("_measurement")
                    k = obj.pop("_field")
                    val = obj.pop("_value")
                    for col in ("", "result", "table", "_start", "_stop"):
                        obj.pop(col)
                    tags = tuple(sorted((k, v) for k, v in obj.items() if v))
                    convert = {
                        "double": float,
                        "long": int,
                        "unsignedLong": int,
                        "string": str,
                        "boolean": {"true": True, "false": False}.__getitem__,
                    }
                    points.setdefault((t, m, tags), {})[k] = convert[kind](val)
                    limit(points)
        return points

    return fetch


def line(key, fields, legacy=False):
    t, m, tags = key
    if m.startswith("#") or any(k.startswith(PREFIX) for k in fields):
        raise ValueError("reserved name")
    head = escaped(m) + "".join(f",{escaped(k)}={escaped(v)}" for k, v in tags)
    values = []
    for k, v in fields.items():
        kind = {int: "integer", float: "float", bool: "boolean", str: "string"}[type(v)]
        if kind == "integer" and v >= 2**63:
            kind = "unsigned"
        if (
            legacy
            and k == "value"
            and (kind not in ("integer", "float") or float(v) != v)
        ):
            raise ValueError("expected numeric HA value")
        if legacy and k == "state" and kind != "string":
            raise ValueError("expected textual HA state")
        values.append(f"{escaped(k)}={field(kind,v)}")
    if not values:
        raise ValueError("empty point")
    return f"{head} {','.join(values)} {t}\n".encode()


def same_fields(source, dest, legacy=False):
    # bool is an int subclass. Ordinary dict equality would treat True and 1 as equal.
    return source == dest and all(
        type(v) is type(source[k])
        or (legacy and k == "value" and type(source[k]) is int and type(v) is float)
        for k, v in dest.items()
    )


def migrate(store, fetch, start, end, seconds, verify_only=False):
    if not 0 <= start < end <= MAX_TIME or seconds <= 0:
        raise ValueError("invalid interval")
    if not verify_only:
        store.write(b"")
    total = written = 0
    for lo in range(start, end, seconds * SECOND):
        hi = min(end, lo + seconds * SECOND)
        expected = fetch(lo, hi)
        existing = store.points(lo, hi)
        if any(
            not same_fields(expected.get(k), v, store.legacy)
            for k, v in existing.items()
        ):
            raise ValueError(
                f"target conflict in [{lo},{hi}), stopped before writing window"
            )
        missing = sorted(expected.keys() - existing.keys())
        if missing:
            if verify_only:
                raise ValueError(f"missing points in [{lo},{hi})")
            batch = bytearray()
            for k in missing:
                item = line(k, expected[k], store.legacy)
                if batch and len(batch) + len(item) > 512 * 1024:
                    store.write(bytes(batch))
                    batch.clear()
                batch.extend(item)
            store.write(bytes(batch))
            actual = store.points(lo, hi)
            if actual.keys() != expected.keys() or any(
                not same_fields(expected[k], v, store.legacy) for k, v in actual.items()
            ):
                raise ValueError(f"verification failed in [{lo},{hi})")
        total += len(expected)
        written += len(missing)
        print(
            json.dumps(dict(verified_until_ns=hi, verified=total, written=written)),
            flush=True,
        )
    if not total:
        raise ValueError(
            "no source points verified, check database, permissions and time bounds"
        )
    return total, written
