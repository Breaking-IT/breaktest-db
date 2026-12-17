# Live Telegraf ingestion

Run a single writer on persistent storage. Keep the database on loopback or a private network and use TLS across untrusted links. Set these server environment variables before starting the service.

- `BREAKTEST_DB_INFLUX_BUCKET=telegraf_live` selects one existing dataset.
- `BREAKTEST_DB_INFLUX_TOKEN` grants line protocol writes.
- `BREAKTEST_DB_DATASET_READ_TOKEN` grants Grafana access to status, aggregate and query for this dataset.

Use independent random tokens of at least 32 characters and keep the admin token separate. Create the dataset once with the admin credential.

```sh
python3 tools/telegraf_live_profile.py > profile.json
curl --fail-with-body -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @profile.json \
  "$BT_DB_URL/datasets/telegraf_live/create"
```

The generator defaults to buffered writes. For crash recovery of acknowledged batches, run `python3 tools/telegraf_live_profile.py --durable-writes > profile.json` before creating the dataset. Existing datasets keep the policy recorded at creation. Use a server supporting buffered Influx writes before creating a buffered dataset. Older servers reject those writes with HTTP 409.

Check the profile against the enabled inputs. Back up the Telegraf configuration, keep the PostgreSQL output and add the following output. Supply the writer secret in Telegraf's environment. This example assumes host networking and a local port mapping.

```toml
[[outputs.influxdb_v2]]
  urls = ["http://127.0.0.1:18099"]
  token = "${BREAKTEST_DB_INFLUX_TOKEN}"
  bucket = "telegraf_live"
  organization = "breaktest"
  content_encoding = "gzip"
  influx_uint_support = true
  timeout = "5s"
```

Restart Telegraf and verify both outputs loaded. Check for rejected batches and dropped metrics. With the reader token exported, run `python3 tools/compare_telegraf_live.py --host HOSTNAME` on the Docker host. It compares two minutes ending 30 seconds ago by default. It checks typed columns, excluding `influx_extra`, with tolerance for floating-point values. Use `--start` and `--end` in Unix seconds for a closed window of up to 15 minutes. To roll back, restore the saved configuration with restricted permissions, restart Telegraf and verify PostgreSQL writes before stopping the extra database.

## Write contract

POST line protocol to `/api/v2/write?bucket=telegraf_live&precision=ns` or `/write?db=telegraf_live` with Token or Bearer authorization. The organization parameter does not select a tenant. The endpoint accepts plain or gzip bodies up to 8 MiB before and after decoding and up to 65,536 points, subject to expansion limits. Unknown measurements and incompatible types reject the batch. The supplied profile stores extra fields and tags as JSON and truncates timestamps to microseconds.

HTTP 204 acknowledges the whole validated batch. Both endpoints follow the target dataset's write policy.

- **Buffered (default)** with `settings.durable_writes=false` makes rows immediately queryable by the writer. A crash can lose acknowledged rows since the last completed flush. Use the dataset flush endpoint for an explicit durability barrier.
- **Durable** with `settings.durable_writes=true` requires a calendar dataset with `align_rollups` disabled. The writer syncs a WAL record and its directory before acknowledging each batch. Keep the log alongside the dataset so the writer can replay pending records on reopen.

The profile schedules a flush when the oldest buffered row reaches five minutes, the buffer reaches 50,000 rows, or it reaches 32 MiB, whichever comes first. Background flush time adds to the possible loss window. A separate read-only process sees checkpointed data. Both modes build one-minute and five-minute grouped rollups. Monitor disk usage and plan retention separately.

Retry the same ordered batch with explicit timestamps. The writer remembers up to 128 recent normalized batch hashes. Buffered mode keeps this history in memory only, so a retry after restart may duplicate previously flushed points. Durable mode retains retry history across restarts. Repacked or reordered requests and points without timestamps can produce duplicates. The endpoint provides append semantics and does not implement InfluxDB upserts or its query API.

See the [Telegraf write comparison](telegraf-write-benchmark.md) for measured disk traffic, storage size and latency in both modes.

## Route multiple buckets into one dataset

For a server with several existing writers, set `BREAKTEST_DB_INFLUX_BUCKET` to the destination dataset and `BREAKTEST_DB_INFLUX_ROUTES` to the path of a private JSON file. When configured, the file replaces single-token authentication for line protocol. Only listed buckets are accepted. Use separate random tokens of at least 32 characters. Restrict the file to the server user and keep it outside version control.

```json
{
  "west": {
    "token": "<replace with a secret>",
    "hosts": ["node1", "node2"],
    "tables": {
      "cpu": {"aliases": {"usage-idle": "usage_idle"}},
      "disk": {"extra": "metadata"}
    },
    "projections": [
      {"source": "disk", "matches": {"device": "sda"}, "target": "primary_disk", "fields": ["used"]}
    ]
  }
}
```

Every allowed input table requires a text column named `host`. The host allowlist checks the supplied value. A shared bucket token can write for every listed host. Map external keys to existing column names through `aliases`. An optional JSON column specified by `extra` holds unmapped keys. A projection copies the source timestamp and the listed values, in order, into a separate table in the same batch. Use equal time units. Decimal strings projected into int64 columns must fit exactly. Keep projection targets out of the input allowlist.

The server checks recent routed points by table and complete normalized row. This preserves different values at the same timestamp. The cache holds up to 65,536 fingerprints and loads the most recent two minutes on first use after startup. Send explicit timestamps for retries. Older replays, administrative appends and backfills need separate reconciliation. Keep each table's warm-up range within the raw query size limits.

## Materialize completed windows

Create the target tables in the profile. Place a file named `windows.json` in the dataset directory before the writer opens it. The example uses a sample Unix timestamp in microseconds. Choose the first aligned window that still needs to be produced.

```json
{
  "start_us": 1800000000000000,
  "width_us": 300000000,
  "delay_us": 180000000,
  "rules": [
    {
      "source": "cpu",
      "target": "cpu_5m",
      "dimensions": ["host"],
      "present": "usage_idle",
      "metrics": [["avg", "usage_idle"], ["min", "usage_idle"]]
    }
  ]
}
```

Source and target tables use microsecond timestamps. Output columns are the start of the half-open window, text dimensions in order, then one column per metric. Rules can filter by exact text `matches` or require a non-null `present` field. Aggregates ignore nulls and support `avg`, `min`, `max` and `delta` (maximum minus minimum). Use float64 for floating results, decimal for high-precision numeric results and int64 only for integral results that fit. Keep each source window within raw query limits and each output within one append batch. Each rule needs a distinct target that is never a window source.

After the configured delay the maintenance worker flushes the dataset and advances `windows-through.json`. This can shorten the buffered write interval. Status exposes `windows.through_us` and `windows.error`. Recovery checks previously written results and stops at a conflicting window. A `windows.paused` file in the same directory holds processing during migrations. Remove it once raw data has been verified. Data arriving after finalization stays available in raw tables and requires separate reconciliation for closed windows.

For monitoring servers where floating-point approximation is acceptable, `BREAKTEST_DB_APPROXIMATE_DECIMAL=1` enables decimal arithmetic in ad hoc aggregate queries via float64. This applies to the whole process and can lose precision for large counters. Stored decimal values and decimal window calculations retain their own precision.
