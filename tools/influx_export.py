"""Export a closed InfluxDB 1.x time range for btdb-cli influx inspect/import."""

import argparse
import base64
from collections import Counter
import gzip
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import tempfile
import urllib.parse
import urllib.request


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def loopback(hostname):
    if hostname == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return False


def source(url, database, *, allow_insecure_http=False):
    if not database.strip():
        raise ValueError("choose a source database")
    host = urllib.parse.urlsplit(url)
    if (
        host.scheme not in ("http", "https")
        or not host.hostname
        or host.username is not None
        or host.query
        or host.fragment
    ):
        raise ValueError(
            "use an HTTP(S) base URL without credentials, query or fragment"
        )
    user, password = os.getenv("INFLUX_USERNAME"), os.getenv("INFLUX_PASSWORD")
    headers = {"Accept": "application/json"}
    handlers = [NoRedirect]
    if user is not None or password is not None:
        if not user or not password or ":" in user:
            raise ValueError("set both INFLUX_USERNAME and INFLUX_PASSWORD")
        if host.scheme == "http" and not allow_insecure_http:
            if not loopback(host.hostname):
                raise ValueError(
                    "use HTTPS or a loopback tunnel for credentials, or explicitly opt in with --allow-insecure-http"
                )
            # Do not let an environment proxy forward loopback credentials.
            handlers.append(urllib.request.ProxyHandler({}))
        key = base64.b64encode(f"{user}:{password}".encode()).decode()
        headers["Authorization"] = "Basic " + key
    client = urllib.request.build_opener(*handlers)

    def query(statement):
        params = urllib.parse.urlencode(
            dict(db=database, epoch="ns", chunked="true", chunk_size=4096, q=statement)
        )
        req = urllib.request.Request(
            url.rstrip("/") + "/query?" + params, headers=headers
        )
        with client.open(req, timeout=90) as reply:
            if reply.status != 200:
                raise ValueError("unexpected InfluxDB status")
            yield from chunks(reply)

    return query


def chunks(reply):
    incomplete = True
    for line in reply:
        if not line.strip():
            continue
        data = json.loads(line)
        if "error" in data or not data.get("results"):
            raise ValueError("missing or failed InfluxDB response")
        for result in data["results"]:
            if "error" in result or result.get("messages"):
                raise ValueError("InfluxDB returned a warning or error")
            series = result.get("series", [])
            incomplete = result.get("partial", False) or any(
                s.get("partial") for s in series
            )
            yield from series
    if incomplete:
        raise ValueError("empty or incomplete InfluxDB response")


def types(series, selected):
    fields = {}
    for item in series:
        if selected and item["name"] not in selected:
            continue
        if item["columns"] != ["fieldKey", "fieldType"]:
            raise ValueError("unexpected SHOW FIELD KEYS result")
        columns = fields.setdefault(item["name"], {})
        for key, kind in item["values"]:
            if columns.setdefault(key, kind) != kind:
                raise ValueError("inconsistent field types across shards")
    return fields


def escaped(value):
    if not isinstance(value, str) or not value or any(c in value for c in "\r\n\0"):
        raise ValueError("invalid line protocol name or tag")
    if "\t" in value or value.endswith("\\"):
        raise ValueError("unsupported tab or trailing backslash in name or tag")
    return re.sub(r"([, =\\])", r"\\\1", value)


def field(kind, value):
    if kind == "integer" and type(value) is int and -(1 << 63) <= value < (1 << 63):
        return f"{value}i"
    if kind == "unsigned" and type(value) is int and 0 <= value < (1 << 64):
        return f"{value}u"
    if (
        kind == "float"
        and type(value) in (float, int)
        and math.isfinite(value)
        and float(value) == value
    ):
        return repr(float(value))
    if kind == "boolean" and type(value) is bool:
        return "true" if value else "false"
    if (
        kind == "string"
        and isinstance(value, str)
        and not any(c in value for c in "\r\n\0")
    ):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    raise ValueError("field cannot be represented losslessly with its declared type")


def points(series, name, columns, start, end):
    for item in series:
        keys = item["columns"]
        if item["name"] != name or keys[0] != "time" or len(set(keys)) != len(keys):
            raise ValueError("unexpected measurement or ambiguous result columns")
        tags = item.get("tags", {})
        # GROUP BY * includes empty dimensions for keys absent on this series.
        head = name + "".join(
            f",{escaped(k)}={escaped(v)}"
            for k, v in sorted(tags.items())
            if v not in (None, "")
        )
        schema = [(escaped(k), columns[k]) for k in keys[1:]]
        for row in item["values"]:
            t = row[0]
            if type(t) is not int or not start <= t < end:
                raise ValueError("timestamp outside requested nanosecond window")
            values = [
                f"{k}={field(kind, v)}"
                for (k, kind), v in zip(schema, row[1:], strict=True)
                if v is not None
            ]
            if not values:
                raise ValueError("point has no non-null fields")
            yield f"{head} {','.join(values)} {t}\n"


def export(query, output, start, end, window, measurements):
    if not 0 <= start < end <= (1 << 63) - 1 or window <= 0:
        raise ValueError(
            "expected ordered non-negative nanoseconds and positive window"
        )
    if os.path.lexists(output):
        raise FileExistsError("output already exists")
    fields = types(query("SHOW FIELD KEYS"), measurements)
    names = measurements or sorted(fields)
    if not names or len(set(names)) != len(names):
        raise ValueError("empty or duplicate measurement selection")
    for name in names:
        if name not in fields or not re.fullmatch("[a-z0-9_]{1,64}", name):
            raise ValueError("measurement missing or not a valid btdb table name")
    counts = Counter(dict.fromkeys(names, 0))
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        path = Path(temp) / "points"
        opener = gzip.open if output.suffix == ".gz" else open
        with opener(path, "xt", encoding="utf-8", newline="") as stream:
            for lo in range(start, end, window):
                hi = min(end, lo + window)
                for name in names:
                    sql = f'SELECT * FROM "{name}" WHERE time >= {lo} AND time < {hi} GROUP BY *'
                    for point in points(query(sql), name, fields[name], lo, hi):
                        stream.write(point)
                        counts[name] += 1
        if not sum(counts.values()):
            raise ValueError("no points in selected time range")
        path.chmod(0o600)
        # Closing the writer above flushes text buffers and finalizes the gzip
        # footer. Only publish once the complete file has reached disk.
        with path.open("r+b") as complete:
            os.fsync(complete.fileno())
        os.link(path, output)  # Never replace a competing job's output.
        if os.name == "posix":
            directory = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        help="allow sending credentials without encryption to a non-loopback server",
    )
    parser.add_argument("--start-ns", type=int, required=True)
    parser.add_argument("--end-ns", type=int, required=True, help="exclusive")
    parser.add_argument("--window-seconds", type=int, default=3600)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--measurement", action="append")
    choice.add_argument("--all", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        counts = export(
            source(
                args.url, args.database, allow_insecure_http=args.allow_insecure_http
            ),
            args.output,
            args.start_ns,
            args.end_ns,
            args.window_seconds * 1_000_000_000,
            args.measurement,
        )
    except (
        ValueError,
        KeyError,
        TypeError,
        IndexError,
        OSError,
        OverflowError,
    ) as error:
        parser.exit(1, f"Export failed: {error}\n")
    print(json.dumps({"points": sum(counts.values()), "measurements": counts}))


if __name__ == "__main__":
    main()
