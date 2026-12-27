"""Original Home Assistant layout, shared client and migration engine."""

from ..influx.store import (
    Store as BaseStore,
    PREFIX,
    MAX_TIME,
    MAX_ROWS,
    validate_dataset,
    secret,
    checked_url,
)

__all__ = [
    "Store",
    "PROFILE",
    "route",
    "secret",
    "checked_url",
    "MAX_TIME",
    "MAX_ROWS",
    "unpack",
]

TAGS = ("domain", "entity_id", "friendly_name")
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


class Store(BaseStore):
    legacy = True
    table = "samples"
    measurement = "unit"
    profile = PROFILE
    unpack = staticmethod(unpack)
    token_prefix = "HA"
