"""Single-dataset adapter. No administrator privileges at runtime."""

import os
import json
import re
import urllib.parse
import urllib.request

from ..influx_export import NoRedirect, loopback

MAX_TIME = 2**63 - 1
MAX_ROWS = 100_000
TAGS = ("domain", "entity_id", "friendly_name")
PREFIX = "tag:"
PROFILE = {
    "version": 1,
    "lifecycle": "continuous",
    "settings": {
        "partition": "month",
        "durable_writes": True,
        "flush_ms": 60000,
        "flush_rows": 10000,
        "flush_bytes": 8388608,
    },
    "tables": {
        "samples": [
            ["time", "timestamp_ns", False],
            ["unit", "text", True],
            *[[t, "text", True] for t in TAGS],
            ["value", "float64", True],
            ["state", "text", True],
            ["attributes", "json", True],
        ]
    },
    "tags": {"samples": ["unit", "domain", "entity_id"]},
}


def validate_dataset(dataset):
    if not re.fullmatch("[a-z0-9_]{1,64}", dataset):
        raise ValueError("invalid dataset")


def route(dataset):
    validate_dataset(dataset)
    return {
        dataset: {
            "dataset": dataset,
            "token_env": "HA_WRITE_TOKEN",
            "default_table": "samples",
            "measurement_column": "unit",
            "tables": {
                "samples": {
                    "extra": "attributes",
                    "extra_tag_prefix": PREFIX,
                    "aliases_only": True,
                    "tag_aliases": {t: t for t in TAGS},
                    "field_aliases": {"value": "value", "state": "state"},
                    "string_fallback": {"value": "state"},
                }
            },
        }
    }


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


def unpack(rows):
    # Reconstruct the logical point view, including field unions on retries.
    points = {}
    for t, unit, domain, entity, friendly, value, state, extra in rows:
        tags = {k: v for k, v in zip(TAGS, (domain, entity, friendly)) if v is not None}
        fields = {}
        for k, v in (extra or {}).items():
            if k.startswith(PREFIX):
                tags[k[len(PREFIX) :]] = v
            else:
                fields[k] = v
        if value is not None:
            fields["value"] = float(value)
        if state is not None:
            fields["state"] = state
        key = (t, unit, tuple(sorted(tags.items())))
        points.setdefault(key, {}).update(fields)
    return points


class Store:
    def __init__(self, url, dataset):
        self.base = checked_url(url)
        validate_dataset(dataset)
        self.dataset = dataset
        self.reader = secret("HA_READ_TOKEN")
        self.writer = secret("HA_WRITE_TOKEN")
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
            json.dumps(dict(table="samples", **params)).encode(),
            "Bearer " + self.reader,
        )

    def check_queries(self):
        params = urllib.parse.urlencode({"db": self.dataset, "q": "SHOW DATABASES"})
        result = self.post("/query?" + params, b"", "Token " + self.reader)
        if [self.dataset] not in result["results"][0]["series"][0]["values"]:
            raise ValueError("query dataset mismatch")

    def measurements(self):
        result = self.read("tags", tag="unit", start=0, end=MAX_TIME)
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
            columns=[c[0] for c in PROFILE["tables"]["samples"]],
            **options,
        )
        return unpack(result["rows"])
