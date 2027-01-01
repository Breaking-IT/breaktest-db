"""Single-dataset adapter. No administrator privileges at runtime."""

import os
import json
import re
import urllib.parse
import urllib.request

from ..influx_export import NoRedirect, loopback

MAX_TIME = 2**63 - 1
MAX_ROWS = 100_000
PREFIX = "tag:"


def validate_dataset(dataset):
    if not re.fullmatch("[a-z0-9_]{1,64}", dataset):
        raise ValueError("invalid dataset")


def secret(key):
    value = os.environ.get(key, "")
    if (
        len(value) < 32
        or not value.isascii()
        or not value.isprintable()
        or value.strip() != value
    ):
        raise ValueError(
            f"set {key} to a separate secret of at least 32 ASCII characters"
        )
    return value


def checked_url(url):
    u = urllib.parse.urlsplit(url)
    if (
        not u.hostname
        or u.username is not None
        or u.query
        or u.fragment
        or not (u.scheme == "https" or (u.scheme == "http" and loopback(u.hostname)))
    ):
        raise ValueError("use an HTTPS or loopback base URL without credentials")
    return url.rstrip("/")


class Store:
    legacy = False
    table = "points"
    measurement = "measurement"
    token_prefix = "BT_INFLUX"

    def __init__(self, url, dataset, plan=None):
        if not self.legacy:
            self.plan = plan or layout(dataset)
            self.profile = self.plan["profile"]

        self.base = checked_url(url)
        validate_dataset(dataset)
        self.dataset = dataset
        self.reader = secret(self.token_prefix + "_READ_TOKEN")
        self.writer = secret(self.token_prefix + "_WRITE_TOKEN")
        if self.reader == self.writer:
            raise ValueError("use separate credentials")
        self.http = urllib.request.build_opener(
            NoRedirect, urllib.request.ProxyHandler({})
        )

    def post(self, path, body, auth, encoding="identity"):
        req = urllib.request.Request(
            self.base + path,
            body,
            headers={
                "Authorization": auth,
                "Content-Encoding": encoding,
                "Content-Type": "application/json"
                if path.startswith("/datasets/")
                else "text/plain",
            },
        )
        with self.http.open(req, timeout=60) as res:
            data = res.read(32 * 1024 * 1024 + 1)
            if len(data) > 32 * 1024 * 1024:
                raise ValueError("reduce query range")
            return json.loads(data) if data else None

    def write(self, data, precision="ns", encoding="identity"):
        if precision not in ("ns", "n", "us", "u", "ms", "s") or encoding not in (
            "identity",
            "gzip",
        ):
            raise ValueError("unsupported precision or encoding")
        self.post(
            f"/api/v2/write?bucket={self.dataset}&precision={precision}",
            data,
            "Token " + self.writer,
            encoding,
        )

    def read(self, op, **params):
        return self.post(
            f"/datasets/{self.dataset}/{op}",
            json.dumps(dict(table=self.table, **params)).encode(),
            "Bearer " + self.reader,
        )

    def check_queries(self):
        params = urllib.parse.urlencode({"db": self.dataset, "q": "SHOW DATABASES"})
        result = self.post("/query?" + params, b"", "Token " + self.reader)
        if [self.dataset] not in result["results"][0]["series"][0]["values"]:
            raise ValueError("query dataset mismatch")

    def measurements(self):
        result = self.read("tags", tag=self.measurement, start=0, end=MAX_TIME)
        if result.get("truncated"):
            raise ValueError("too many measurements")
        return result["values"]

    def points(self, start, end, filters=(), **options):
        if not 0 <= start < end <= MAX_TIME:
            raise ValueError("invalid time range")
        result = self.read(
            "query",
            start=start,
            end=end,
            **({"filters": filters} if filters else {}),
            columns=[c[0] for c in self.profile["tables"][self.table]],
            **options,
        )
        if result.get("truncated") or len(result["rows"]) >= MAX_ROWS:
            raise ValueError("reduce --window-seconds")
        return self.unpack(result["rows"])

    def unpack(self, rows):
        mapping = self.plan["routes"][self.dataset]["tables"][self.table]
        points = {}
        for row in rows:
            values = dict(
                zip(
                    (c[0] for c in self.profile["tables"][self.table]), row, strict=True
                )
            )
            tags, fields = {}, {}
            for dest, key in [(tags, "tag_aliases"), (fields, "field_aliases")]:
                for name, col in mapping[key].items():
                    if values[col] is not None:
                        dest[name] = values[col]
            for k, v in (values["attributes"] or {}).items():
                if k.startswith(PREFIX):
                    tags[k[len(PREFIX) :]] = v
                else:
                    fields[k] = v
            key = (values["time"], values["measurement"], tuple(sorted(tags.items())))
            points.setdefault(key, {}).update(fields)
        return points


def layout(dataset, tags=(), floats=()):
    """Map user keys to stable, unambiguous physical slots. Keep overflow lossless."""
    validate_dataset(dataset)
    columns = [["time", "timestamp_ns", False], ["measurement", "text", False]]
    mapping = {"extra": "attributes", "extra_tag_prefix": PREFIX, "aliases_only": True}
    for names, role, kind in [(tags, "tag", "text"), (floats, "field", "float64")]:
        aliases = {}
        for i, name in enumerate(sorted(set(names))):
            if not name or i >= 16:
                raise ValueError("choose at most 16 promoted keys of each kind")
            column = f"{role}_{i}"
            columns.append([column, kind, True])
            aliases[name] = column
        mapping[role + "_aliases"] = aliases
    columns.append(["attributes", "json", True])
    profile = {
        "version": 1,
        "lifecycle": "continuous",
        "settings": {
            "partition": "month",
            "durable_writes": True,
            "flush_ms": 60000,
            "flush_rows": 10000,
            "flush_bytes": 8388608,
        },
        "tables": {"points": columns},
        "tags": {"points": ["measurement", *mapping["tag_aliases"].values()]},
    }
    routes = {
        dataset: {
            "dataset": dataset,
            "token_env": "BT_INFLUX_WRITE_TOKEN",
            "default_table": "points",
            "measurement_column": "measurement",
            "capture_measurement": True,
            "tables": {"points": mapping},
        }
    }
    return {"profile": profile, "routes": routes}
