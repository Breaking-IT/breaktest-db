# Tags on continuous datasets

Declare tags on existing columns at dataset creation. This UniFi example
stores the device and port once per row in their existing typed columns.
A tag declaration adds no columns or secondary indexes.

```json
{
  "version": 1,
  "lifecycle": "continuous",
  "tables": {
    "usw_ports": [
      ["time", "timestamp_us", false],
      ["device_name", "text", false],
      ["port_idx", "int32", false],
      ["poe_mode", "text", true],
      ["poe_power", "float64", true]
    ]
  },
  "tags": {"usw_ports": ["device_name", "port_idx", "poe_mode"]},
  "settings": {"partition": "month", "flush_ms": 60000, "flush_bytes": 8388608, "flush_rows": 100000},
  "grouped_rollups": {
    "usw_ports": {
      "dimensions": ["device_name", "port_idx"],
      "fields": ["poe_power"],
      "intervals": [300000000, 3600000000]
    }
  }
}
```

Each table can declare 1–62 distinct grouping columns using the same
types as [grouped rollups](datasets.md). The optional declaration replaces
the inferred roles for that table. With no declaration the server exposes the
union of the table's grouped and legacy rollup dimensions. Older profiles
retain their original fingerprints. Servers without tag support will reject
profiles with a nonempty `tags` declaration. Keep the matching server version
when moving or restoring those datasets.

## Discover keys and values

Send POST requests to `/datasets/{id}/tags` with the same bearer token used
for queries. An empty object returns a table-to-keys map under `tags`.
`{"table":"usw_ports"}` returns the sorted list for that table under `tags`.
Supply the key and a time window for distinct non-null values.

```json
{
  "table": "usw_ports",
  "tag": "port_idx",
  "start": 1798122600000000,
  "end": 1798209300000000,
  "filters": [["tag.device_name", "eq", "switch1"]]
}
```

The `values` array keeps the column type. Bounds are half-open in table ticks
or use `start_us` and `end_us`. This query groups one window by tag and
inherits the aggregate planner's snapshot, cardinality, retention and byte
limits. Use a smaller range for large result sets.

## Filter and group

Use `tag.<name>` in query and aggregate filters or in aggregate `group_by`.
The engine checks the role before resolving the name to the physical column.
Results use physical column names. Ordinary column references continue to work.
Tag declarations describe dimensions and do not restrict access to columns.

```json
{
  "table": "usw_ports",
  "start": 1798122600000000,
  "end": 1798209300000000,
  "interval": 300000000,
  "group_by": ["tag.port_idx"],
  "filters": [["tag.device_name", "eq", "switch1"]],
  "aggregates": [["avg", "poe_power"], ["count", "*"]],
  "explain": true
}
```

Include the grouping and filter dimensions in grouped rollups for frequent
queries. A filter on `poe_mode` in this example requires raw data. See the
[Grafana datasource](../grafana/breaktest-datasource/README.md) for dashboard
variables and the [UniFi replay](dataset-tags-benchmark.md) for measurements.
