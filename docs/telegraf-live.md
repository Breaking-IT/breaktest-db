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
