# Export an InfluxDB 1.x time range

Use the Python 3.10+ standard-library tool from the repository root. Read from a stable, closed time range in the database’s **default retention policy**. The exporter issues read-only InfluxQL queries against the HTTP query endpoint. It does not stop writers or take a database snapshot. For a live migration, record a cutover timestamp and reconcile late arrivals separately.

For authenticated access set both `INFLUX_USERNAME` and `INFLUX_PASSWORD` in the environment. Use a read-only account with HTTPS or a trusted local tunnel. Authenticated HTTP is limited to loopback addresses and `localhost` by default. An explicit `--allow-insecure-http` override sends credentials and data in clear text and should only be used on an isolated trusted network. The example uses a local endpoint.

```sh
python3 tools/influx_export.py --url http://127.0.0.1:8086 \
  --database unifi --start-ns 1798205490000000000 --end-ns 1798209090000000000 \
  --window-seconds 300 --measurement clients --measurement uap_radios \
  --output unifi.lp.gz
btdb-cli influx inspect unifi.lp.gz --dataset unifi --precision ns \
  --normalize-keys hyphen_to_underscore
```

Replace the measurement flags with `--all` for every measurement reported by `SHOW FIELD KEYS`. Choose explicit integer Unix nanoseconds. Each window includes its start and excludes its end. The tool requests chunks of 4,096 points per measurement and defaults to one-hour windows. Smaller windows reduce work per query. A `.gz` suffix selects gzip compression.

`GROUP BY *` keeps tags separate from fields of the same name. The exporter skips absent tag dimensions returned as empty strings and null field values. It preserves nanosecond timestamps and uses the field metadata for signed and unsigned integers, floating-point values, strings and booleans. It rejects inconsistent field types across shards, incomplete responses, invalid measurement names, unsupported line breaks, and incompatible values. Measurement names must use 1–64 lowercase ASCII letters, digits or underscores. If other measurements cannot be represented, explicitly select the supported ones.

The exporter writes privately in the destination directory, closes and syncs the complete file, then publishes it with a hard link. On POSIX it also syncs the destination directory. If this final sync fails, the export may already exist. Verify the file before retrying. Existing files are never replaced. Choose a filesystem supporting hard links and a fresh path for each run. No points in the entire interval, or any failed query, stops publication. Read the JSON counts per measurement at completion and compare them with the source and [inspection and import results](influx-import.md). Preserve the export until row counts, field types, representative queries and timestamp boundaries agree. Protect it as production data.
