# Write Home Assistant states directly to BreakTest DB

Use the built-in [InfluxDB integration](https://www.home-assistant.io/integrations/influxdb/) in API v2 mode. No bridge or custom component is required for writes. For query sensors and historical migration, use the [native InfluxDB query feature](ha-influx.md). Direct BreakTest DB reads use the dataset API.

## Create the dataset once

Send this JSON as an administrator to `POST /datasets/ha/create`. Time is in nanoseconds. Both value columns are nullable because the integration can send either or both.

```json
{
  "version": 1,
  "lifecycle": "continuous",
  "settings": {
    "partition": "month", "durable_writes": true,
    "flush_ms": 60000, "flush_rows": 10000, "flush_bytes": 8388608
  },
  "tables": {
    "samples": [
      ["time", "timestamp_ns", false], ["unit", "text", true],
      ["domain", "text", true], ["entity_id", "text", true],
      ["friendly_name", "text", true], ["value", "float64", true],
      ["state", "text", true], ["attributes", "json", true]
    ]
  },
  "tags": {"samples": ["unit", "domain", "entity_id"]}
}
```

## Configure the writer

Add the following bucket to `routes.json`. Set `BREAKTEST_DB_INFLUX_ROUTES` to its path and `HA_WRITE_TOKEN` to a separate random secret of at least 32 characters in the server environment. Omit the TOML ingestion section when using JSON. See [route precedence](influx-routes.md) and [reader credentials](configuration.md#dataset-readers).

```json
{
  "ha": {
    "dataset": "ha",
    "token_env": "HA_WRITE_TOKEN",
    "default_table": "samples",
    "measurement_column": "unit",
    "tables": {
      "samples": {
        "extra": "attributes",
        "aliases_only": true,
        "tag_aliases": {"domain": "domain", "entity_id": "entity_id", "friendly_name": "friendly_name"},
        "field_aliases": {"value": "value", "state": "state"},
        "string_fallback": {"value": "state"}
      }
    }
  }
}
```

To store only typed columns in a **new dataset**, omit the nullable `attributes` column above and replace `"extra": "attributes"` with `"drop_unknown": true`. Keep `aliases_only`, the aliases and the string fallback. The route retains the listed tags and values and discards all other attributes. For an existing nullable column, the same route change leaves it null on future writes and preserves historical rows. Compare a representative import before estimating storage savings. See [ignore policies and counters](influx-routes.md#ignore-selected-inputs).

The original mapping keeps units such as `°C`, `kWh`, `%` and `m³` as data. Unlisted attributes, including an attribute named `unit`, go into JSON under their original wire names. Without `tags_attributes: [friendly_name]` in Home Assistant's `configuration.yaml`, Home Assistant sends `friendly_name_str` as a field instead of a `friendly_name` tag; add `"friendly_name_str": "friendly_name"` to `field_aliases` if you use UI-only setup without YAML event options. A numeric `value` can accompany a textual `state`. A quoted `value` uses the state column, so sending both a quoted value and a state rejects the batch. The integration decides which events to send and may skip unavailable entities.

## Home Assistant

For a new installation, add **InfluxDB** under **Settings → Devices & services**. Select API v2, URL `http://breaktest-db:8086`, organization `home`, bucket `ha` and the writer token. Use a trusted private network for plain HTTP or enable TLS via a reverse proxy.

In `configuration.yaml`, keep only the event options below the connection block for UI setup. The full example shows the equivalent connection settings for versions supporting YAML setup or migration. For YAML credentials, store the writer secret under `ha_influx_token` in `secrets.yaml`.

```yaml
influxdb:
  # Connection settings for YAML-based setup only
  api_version: 2
  host: breaktest-db
  port: 8086
  ssl: false
  organization: home
  bucket: ha
  token: !secret ha_influx_token
  # Event options for all versions
  measurement_attr: unit_of_measurement
  default_measurement: state
  tags_attributes:
    - friendly_name
```

Use the actual listener port. The organization is accepted for protocol compatibility. Access is determined by the bucket and token. Check `influx_routes.ha` on the administrator's `/status` response after a sensor changes.

## Latest numeric reading

Send the following to `POST /datasets/ha/query` with a reader or administrator Bearer token. The integration normally sends the object ID without the domain in `entity_id`. To include a sample exactly at time T, set the exclusive `end` to T + 1 nanosecond for this schema.

```json
{
  "table": "samples", "start": 0, "end": 1800000000000000001,
  "columns": ["time", "value", "unit"],
  "filters": [["domain", "eq", "sensor"], ["entity_id", "eq", "p1_power"], ["value", "is_not_null"]],
  "order": "desc", "limit": 1
}
```

For the latest textual state, filter on `state` instead. Recent matches allow the [reverse scan](queries.md) to skip older blocks. Sparse matches or overlapping ranges can require more work.

See the [time-series follow-ups](time-series-follow-ups.md) for proposed rollup verification, schema evolution and calendar days.
