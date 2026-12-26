# Inspect and import historical InfluxDB points

Use `btdb influx` to migrate a line-protocol export into a **new dataset**. It works in both the standard and generic server builds. The same commands work through `breaktest-db influx`. The importer runs locally with no HTTP endpoint, Influx credentials or live database connection.

## Inspect before importing

Use a regular UTF-8 file with one point per line. A `.gz` suffix enables gzip decoding. Blank lines and lines beginning with `#` are ignored. Export a single database and retention policy at a time. Split multi-database dumps and remove DDL first. The importer does not interpret InfluxQL.

```sh
btdb influx inspect unifi.lp.gz --dataset unifi --precision ns \
  --normalize-keys hyphen_to_underscore --token-env UNIFI_WRITE_TOKEN > report.json
jq '{points,missing_timestamps,type_conflicts,measurements}' report.json
```

The report contains schema and key names and counts. Keep it private. Each measurement lists the source key, its role, the destination column, the number of points missing that key and whether a collision required a rename. Tag cardinality uses at most 256 distinct hashes per tag. Above that limit, `estimated` is true and the estimate may vary between scans.

The generated `profile` contains a continuous dataset with monthly partitions, a required timestamp, nullable data columns and explicit tag declarations. The types follow the line-protocol literals. For instance, `3i`, `3u` and `3` produce signed integer, unsigned integer and floating-point fields respectively. Mixing types in one field produces `type_conflicts` and suppresses the generated profile and route. Resolve those conflicts in the source before importing.

A tag and a field may share the same name. For example, `wifi,channel=wide channel=36i 123` produces separate `channel_tag` and `channel_field` columns. The reserved name `time`, other normalization collisions and existing suffixes also get unique aliases. With `--normalize-keys snake_case`, `RxBytes` becomes `rx_bytes`. The default `none` skips case conversion. The inspector still replaces characters invalid in DB columns with underscores and limits column names to 64 characters. Inspect the generated aliases before using them.

## Import

Stop the destination writer first. Use the same input file, precision and naming options that you inspected.

```sh
btdb influx import unifi.lp.gz --dataset unifi --create --data-dir ./data \
  --precision ns --normalize-keys hyphen_to_underscore \
  --token-env UNIFI_WRITE_TOKEN > imported.json
jq '{points,imported}' imported.json
```

The data directory defaults to `BTDB_DATA_DIR`, then `~/.local/share/btdb`. The importer requires an explicit timestamp on every point. Choose `ns` (default), `us`, `ms` or `s` to match the source. It preserves those ticks in storage. Each physical point is imported once, **including duplicate lines**. Export the historical state you intend to retain. The importer does not reproduce InfluxDB's overwrite semantics or discard duplicates.

The importer scans the file, builds an isolated dataset and streams the second pass through the native Influx mapping code. It compares both input digests and the point counts, flushes all tables, closes the writer and publishes the dataset with a directory rename. On Linux and macOS, the filesystem must support atomic rename without replacement. If that operation is unavailable the import fails before publication. No existing dataset can be appended to or replaced. If interrupted before publication, retry from the original export. A forced stop can leave a hidden `.datasets/.influx-import-*` staging directory. Confirm no import is active before removing an abandoned directory. If the destination already exists, verify it before retrying.

## Continue live ingestion

The generated `routes` object references a write token environment variable (default `INFLUX_WRITE_TOKEN`). The inspection and import commands never read the token. To continue with [Influx writes](influx-write.md), extract the route and merge it into your server's private JSON route file. Use a separate write token for each dataset.

```sh
jq '.routes' imported.json > unifi-routes.json
```

The bucket defaults to the dataset ID. The generated aliases cover only the observed keys in their original tag or field role. A new measurement or key requires an explicit schema decision. Check that the generated schema and durability settings fit your live workload before directing traffic to it. Keep the historical export until you have verified counts, timestamps and representative queries.

## Bounds

- One decompressed physical line including its terminator may occupy up to 1 MiB. Quoted values spanning multiple physical lines are unsupported.
- A dataset supports up to 64 measurements and 63 keys per measurement in addition to time. Measurements and dataset IDs use 1–64 lowercase ASCII letters, digits or underscores.
- Source keys are limited to 1,024 bytes. Text and tag values are limited to 65,536 bytes. The generated profile must fit in 128 KiB.
- The importer reads bounded batches of up to 8,192 points or about 1 MiB. Dataset validation and storage limits also apply.
