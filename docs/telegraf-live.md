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

With `settings.durable_writes=true`, calendar datasets log a validated batch and sync the record and directory before acknowledging it. Keep the log alongside the dataset. On reopen the writer recovers pending records. A separate read-only process sees checkpointed data. The profile checkpoints at five minutes, 50,000 rows or 32 MiB and builds one-minute and five-minute grouped rollups. Leave `align_rollups` disabled. Monitor disk usage and plan retention separately.

HTTP 204 acknowledges a successful write. The writer remembers the last 128 normalized line protocol batch hashes across restarts. Retry the same ordered batch with explicit timestamps. Repacked or reordered requests and points without timestamps can produce duplicates. The endpoint provides append semantics and does not implement InfluxDB upserts or its query API.
