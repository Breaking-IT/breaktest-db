# InfluxDB-compatible writes

Any client that sends InfluxDB line protocol can write to an existing [dataset](datasets.md). The server accepts the v1 and v2 write formats. Queries use the [BreakTest DB API](api.md). For compatible mapped datasets the [native InfluxQL and Flux endpoints](influx-compatibility.md) share the same listener. A [Telegraf configuration example](telegraf-live.md) is available separately.

For [multiple destinations, aliases and tag conflicts](influx-routes.md), [Home Assistant](home-assistant.md) or [UniFi Poller](unifi-influx.md), configure mapped writers. For a single unrestricted dataset, set `BREAKTEST_DB_INFLUX_BUCKET` to the destination dataset ID and `BREAKTEST_DB_INFLUX_TOKEN` to an independent write secret of at least 32 characters. For a dataset named `metrics` with a `queue` table containing `time` and an integer `depth`, send a point with no tags using either endpoint.

```sh
curl --fail-with-body -H "Authorization: Token $BREAKTEST_DB_INFLUX_TOKEN" \
  --data-binary 'queue depth=42i 1800000000' \
  "$BT_DB_URL/api/v2/write?bucket=metrics&precision=s"
```

The v1 equivalent is `/write?db=metrics&precision=s`. Both accept Token or Bearer authentication, plain or gzip bodies and timestamps in seconds, milliseconds, microseconds or nanoseconds (default). The v1 path also accepts HTTP Basic with a nonempty username and the writer token as password. By default measurements select tables. Tags and fields map to columns. Unknown keys require an overflow JSON column. Unknown measurements and incompatible types reject the batch. Requests are limited to 8 MiB before and after decompression and 65,536 points, subject to expansion limits.

For legacy clients that only support URL credentials, set `allow_query_password = true` under `[ingestion.influxdb]` with TOML writers enabled. Without TOML set `BREAKTEST_DB_INFLUX_QUERY_PASSWORD=1`. Only v1 `/write?db=metrics&u=ignored&p=ENCODED_TOKEN` accepts this option. The username is optional. Form-encode the route token, including literal plus signs as `%2B`. Duplicate credentials and combinations with Authorization are rejected. The option defaults off. Prefer header authentication because proxies may log full URLs. Use TLS and redact query strings when enabling this option.

HTTP 204 acknowledges the validated batch. Buffered writes become queryable immediately and may be lost before a flush. For crash recovery, calendar datasets with aligned rollups disabled can opt into `settings.durable_writes=true` at creation. The writer then syncs a write-ahead log before acknowledging the batch, or publishes the final data and catalog when [direct commits](dataset-wal.md#direct-durable-commits) are enabled. Both modes use append semantics. Retry the same ordered batch with explicit timestamps. The last 128 normalized batch hashes are remembered in memory and persist across restarts only in durable mode.

## Route multiple buckets into one dataset

A JSON route can set `dataset` and `token_env` independently. For a shared destination, set `BREAKTEST_DB_INFLUX_BUCKET` to the destination dataset and `BREAKTEST_DB_INFLUX_ROUTES` to the path of a private JSON file. When configured, the file replaces single-token authentication for line protocol. Only listed buckets are accepted. Use separate random tokens of at least 32 characters. Restrict the file to the server user and keep it outside version control.

```json
{
  "west": {
    "token": "<replace with a secret>",
    "allow": {"region": ["eu", "us"]},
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

If upgrading from the experimental routing build, replace each `"hosts": [...]` entry with `"allow": {"host": [...]}` when switching binaries. Keep the existing values. The server reads the route file on each write and reuses parsed rules only for identical contents. A missing or malformed file, including an unknown key, rejects writes. Replace the file atomically when rotating tokens.

The optional `allow` map restricts writes by the values of text columns after alias mapping. Every listed column must be present and match an allowed value. These values come from the client. Use separate tokens for independent writers. Omit `allow` for schemas without these restrictions, including measurements with no tags. Map external keys to existing column names through `aliases`. An optional JSON column specified by `extra` holds unmapped keys. A projection copies the source timestamp and the listed values, in order, into a separate table in the same batch. Use equal time units. Decimal strings projected into int64 columns must fit exactly. Keep projection targets out of the input allowlist.

The server checks recent routed points by table and complete normalized row. This preserves different values at the same timestamp. The cache holds up to 65,536 fingerprints and loads the most recent two minutes on first use after startup. Send explicit timestamps for retries. Older replays, administrative appends and backfills need separate reconciliation. Keep each table's warm-up range within the raw query size limits.
