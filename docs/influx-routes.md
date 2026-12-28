# Route Influx writes to datasets

A writer selects a bucket with `/write?db=...` or `/api/v2/write?bucket=...`. The operator chooses its destination. Create the [datasets](datasets.md) before sending points. By default, each measurement must match a configured destination table. A single batch can populate several tables in one dataset.

## JSON routes

Set `BREAKTEST_DB_INFLUX_ROUTES` to a private JSON file. Omit the TOML `[ingestion.influxdb]` section when using JSON. This example accepts two independent buckets without a global `BREAKTEST_DB_INFLUX_BUCKET`.

```json
{
  "poller": {
    "dataset": "unifi",
    "token_env": "UNIFI_WRITE_TOKEN",
    "normalize_keys": "hyphen_to_underscore",
    "tables": {
      "usw_ports": {},
      "uap_radios": {
        "tag_aliases": {"radio": "radio_name", "channel": "channel_name"},
        "field_aliases": {"radio": "radio", "channel": "channel"}
      }
    }
  },
  "hosts": {
    "dataset": "infrastructure",
    "token_env": "HOST_WRITE_TOKEN",
    "tables": {"cpu": {}, "disk": {}}
  }
}
```

- Bucket, dataset and table names use 1 to 64 lowercase ASCII letters, digits or underscores. The destination defaults to `BREAKTEST_DB_INFLUX_BUCKET` only when `dataset` is omitted.
- Supply either `token_env` or the legacy inline `token`. Use a separate random secret of at least 32 characters per independent writer. Keep reader and administrator credentials separate. Environment secrets come from the server process. Restart after changing them.
- JSON requires a nonempty `tables` allowlist. An empty table **object** such as `"cpu": {}` accepts matching keys for that table. Missing files, unknown options, invalid destinations and unavailable credentials fail closed. Schema-specific mappings are checked against the destination on use.
- Replace the file atomically. Each write checks the file contents and only reuses parsed rules for unchanged bytes. A request already in progress finishes with the rules it loaded.

### Upgrading JSON routes from 0.5.0

Check **every entry** before switching. The server validates the replacement file as a unit. One malformed route returns 503 for all Influx writes until corrected. This prevents a broken replacement from silently keeping a revoked credential active. Remove disabled buckets instead of leaving empty `tables` or empty `allow` value lists. Use tokens of at least 32 characters without surrounding whitespace. Keep projection targets out of `tables` and use distinct bucket names.

Test the complete file against a staging instance with the same schemas. Send an authenticated empty POST to each bucket, then replay representative points for each table to check field mappings. Replace the file atomically and retain a tested rollback copy.

## TOML writers

The optional TOML ingestion section takes precedence over JSON and environment routing, including when disabled. In a [server configuration](configuration.md), the database name supplies the destination. A mapped TOML writer uses the same table rules and point deduplication as JSON. Existing table mappings compile during startup. If the dataset is created later, they compile on first use. Check `allow` column names and projection layouts with representative writes, since those checks still happen during ingestion.

```toml
[ingestion.influxdb]
enabled = true

[databases.unifi.ingestion.influxdb]
enabled = true
bucket = "poller"
token_env = "UNIFI_WRITE_TOKEN"
normalize_keys = "hyphen_to_underscore"

[databases.unifi.ingestion.influxdb.tables.usw_ports]

[databases.unifi.ingestion.influxdb.tables.uap_radios]
tag_aliases = { radio = "radio_name", channel = "channel_name" }
field_aliases = { radio = "radio", channel = "channel" }
```

Omitting `tables` and all mapping options preserves the 0.5.0 TOML behavior. The writer may send any table in the dataset and only identical ordered batches with explicit timestamps qualify for retry suppression. An explicitly empty `tables` map is rejected.

## Translate keys without losing values

For example, the poller route maps `uap_radios,radio=5G,channel=36 radio="wifi0",channel=36i` to text columns `radio_name`, `channel_name`, `radio` and an integer column `channel`. Tag and field values remain independent even when one side is missing on a later line.

| Setting | Behavior |
| --- | --- |
| `tag_aliases`, `field_aliases` | Map original names to existing typed columns. A role-specific entry overrides the shared `aliases` entry. |
| `normalize_keys` | Defaults to `none`. Use `hyphen_to_underscore` for `tx-rate` → `tx_rate`, or `snake_case` for `TxRate` → `tx_rate`. Applies to keys after explicit aliases. |
| `collision` | Defaults to `error`. With `suffix`, declare both `radio_tag` and `radio_field` in place of `radio`. The schema determines the destination even for sparse points. |
| `extra` | Select a JSON column for unmapped keys. A JSON column named `influx_extra` is recognized automatically. Unknown keys otherwise reject the batch. |
| `extra_tag_prefix` | Prefix unmapped tag names inside the JSON column, for example `tag_`. This keeps overflow tags distinct from fields of the same name. |
| `aliases_only` | Disable automatic matching for keys outside the alias maps. Combine with `extra` when only selected keys belong in typed columns. |
| `coerce` | Opt into conversion of compatible values, such as numeric text into numeric columns. Invalid or out-of-range values still reject the batch. |

Set `normalize_keys` and `collision` at route level or override them per table. All other settings in the table above belong to individual table objects. Multiple values mapping to the same destination within a line reject the whole batch. The [allow and projection rules](influx-write.md) operate on mapped columns.

## Ignore selected inputs

Writers reject unknown measurements by default. Unmapped tags and fields need an overflow column or an explicit policy. Both JSON and TOML mapped writers support the following options. Start with exact, case-sensitive names so a misspelled metric still fails.

```json
{
  "poller": {
    "dataset": "network",
    "token_env": "POLLER_WRITE_TOKEN",
    "ignore_measurements": ["unused_stats"],
    "tables": {
      "ports": {"ignore_keys": ["debug_message"]}
    }
  }
}
```

| Scope | Option | Effect |
| --- | --- | --- |
| Writer | `ignore_measurements` | Skip points for listed measurement names only when they have no destination. |
| Writer | `ignore_unknown_measurements = true` | Skip every measurement without a destination. |
| Table | `ignore_keys` | Discard listed unmapped wire keys before writing any remaining overflow JSON. |
| Table | `drop_unknown = true` | Discard all unmapped tags and fields. Incompatible with an explicit or automatic overflow column. |

All switches default to false and lists default to empty. Set the writer options alongside `tables`, with a nonempty table allowlist. In TOML, put writer options above the table sections. A default table takes precedence over skipping. Without a fallback, an existing table outside the allowlist still returns 403. A configured destination missing from the dataset remains an error.

Aliases, normalization and column lookup run before key exclusions. Listed keys that resolve to columns still populate those columns. With `aliases_only`, only aliases resolve. An ignored key removes that value from the stored row and from its retry identity. Points differing only in discarded values can collapse into a single stored point. The writer still validates required columns, types, duplicate keys and allowed column values. Malformed lines reject the whole batch. Skipped points and discarded keys count toward input budgets.

A successful mixed write returns 204 and stores only retained points. A completely skipped request also returns 204. Check the per-writer counters after enabling a policy. Discarded values cannot be recovered from this database.

## Dynamic measurement names and mixed fields

For [generic InfluxDB queries](influx-compatibility.md), set `capture_measurement` to true with one dynamic table, a `default_table` and a `measurement_column`. This preserves every measurement, including one named after the table itself. Use a nanosecond time column. The overflow tag prefix is reserved for tags. The default remains false for existing routes.

For [Home Assistant](home-assistant.md), set the writer's `default_table` to an existing table listed in its `tables` map. Explicit table names still win, including the default table's own name. All other measurements use the default table's mapping, even if another unlisted table has the same name as an incoming measurement. Without a default, the allowlist stays strict.

Optionally set `measurement_column` to a text column of the default table. Only fallback rows receive the original measurement there. Omitting this column discards the original measurement and allows otherwise identical points from different units to be deduplicated. Configure it for mixed units. A tag or field mapped to the same slot rejects the batch. Use `aliases_only` with `extra` to keep unlisted keys in JSON instead. The timestamp and JSON overflow slots are reserved.

A table can set `"string_fallback": {"value": "state"}` using final column names. A quoted field destined for a numeric column (float64, int64, uint64 or decimal) goes to the configured text slot before coercion, even when it looks numeric. If that slot is already occupied the batch fails. Numeric fields and tags follow the usual rules. The measurement column cannot double as the fallback text destination.

## Retries and diagnostics

Send explicit timestamps. Mapped writers compare complete normalized rows by table within each destination dataset. Two different observations at the same timestamp are preserved. Writers targeting the same dataset share a 65,536-entry fingerprint cache. On first use, the writer loads the last two minutes of each routed table and projection target. Newly routed tables warm independently on reload. This bounded cache cannot guarantee deduplication of old backfills. Use the offline importer for historical data where repeated identical rows must be preserved.

Inspect `influx_routes` on the administrator-only `/status` response. JSON counters appear once the route file has been loaded. The latest successfully parsed map remains visible during a malformed replacement, while writes fail. Counters reset on process restart or a change of destination.

| Counter | Meaning |
| --- | --- |
| `dataset` | Destination dataset ID |
| `accepted_requests`, `rejected_requests` | Authenticated, decoded batches accepted or rejected by ingestion |
| `accepted_points`, `duplicate_points` | Input points accepted after retry suppression and input points suppressed. Derived projection rows are excluded. |
| `rejected_points` | Nonempty, non-comment input lines in rejected batches |
| `ignored_points`, `dropped_keys` | Points skipped for an unknown measurement and unmapped keys discarded from retained input points. Counted on successful requests before retry suppression. Rejected batches contribute neither. |
| `unknown_measurements`, `unknown_keys`, `mapping_collisions` | Batches rejected at the first missing or disallowed measurement, unknown or duplicate overflow key, or reserved or duplicate mapped column |
| `last_write_us` | Unix microseconds of the latest successful request, including an acknowledged retry |
| `points_per_second` | Mean accepted points per second since the first observed batch, using at least one second of elapsed time |

These counters exclude requests rejected before batch processing, such as failed authentication or invalid gzip. They include no credentials or point values.
