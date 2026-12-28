# Configure the standalone server

Use [the example TOML file](../examples/breaktest-db.toml) with `breaktest-db serve --config /etc/breaktest-db.toml`. Settings load at startup and support [administrator reloads](#changing-settings). Keep credentials in the environment. This interface is optional. The existing `serve ROOT ADDRESS` command and the embedded Rust API do not discover or load TOML files.

See [performance testing, settings and recovery](performance-settings.md) for native run profiles, generic dataset tuning and how to reconcile missing samples.

## Docker

Use the [Docker quick start](docker.md) with the [Compose example](../examples/compose.yaml) and [TOML file](../examples/breaktest-db.toml) in the same folder. Set `BT_DB_IMAGE` to select a version or a local build. Supply independent random tokens of at least 32 characters through the host environment.

The example configures two databases. The application still creates each [dataset and its tables](datasets.md) through the existing API. Each `[databases.ID]` entry selects a generic dataset by its existing ID. It neither creates storage nor restricts database creation. Table definitions, partitioning, physical layout and rollup definitions stay with the application. Native performance runs, host metrics and synthetic monitoring retain their existing storage policies.

## How settings are resolved

For each field, the server uses the first available value in this order.

1. `[databases.ID]`
2. `[storage]`
3. The dataset's creation profile

For example, the sample gives both databases a 100,000-row threshold. The metrics database uses a ten-minute flush interval and buffered writes. The events database uses 30 seconds and sync writes. A global durability setting also affects existing datasets, so leave it out to preserve their current choices.

| Storage key | Values |
| --- | --- |
| `durability` | `"buffered"` or `"sync"` |
| `flush_interval` or `flush_ms` | 100 ms through seven days. Use integer milliseconds or a whole number followed by `ms`, `s`, `m`, `h` or `d`. |
| `auto_compact_after` | [Closed-month compaction](schema-bulk.md#compact-closed-months) above this publication count. Zero disables it by default. |
| `flush_rows` | 1 through 1,000,000 |
| `flush_bytes` | 1 KiB through 64 MiB. Size settings accept integer bytes or whole numbers with `B`, `KiB`, `MiB` or `GiB`. |

A buffered write is visible before disk persistence. A crash can lose data since the last completed flush. The oldest pending row's age, row count and byte count each trigger background flushing. Explicit flushes, shutdown and materialized windows can flush sooner. These thresholds do not guarantee disk completion by a deadline.

Sync mode normally synchronizes the write-ahead log before acknowledging each batch. The optional [direct commit mode](dataset-wal.md#direct-durable-commits) publishes final blocks and the catalog before acknowledging instead. Flush thresholds still control when blocks are published. Sync requires a continuous dataset with calendar partitions and `align_rollups` disabled. An incompatible global policy requires an explicit buffered override for the affected database. The server validates existing profiles at startup and checks new profiles at creation.

## Changing settings

Update the TOML file used by `serve --config` and send an empty JSON object to the writer.

```sh
curl --fail-with-body -sS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
  --data '{}' "$BT_DB_URL/admin/reload"
```

The server validates the candidate before applying reader grants, storage policies and Influx routes together. Invalid files return 400 and leave the active policy in place. Changes to `[server]` require a restart and return 409. An unchanged dataset keeps its writer and buffers. A storage policy change flushes that dataset before activation. Reload looks for a gap in requests for about 200 ms. Retry a 409 caused by busy requests, maintenance or another reload. New requests may wait during publication, including policy-change flushes. A failed flush leaves the previous policy active. Already flushed data stays published. Reload reads token variables from the running process, so newly exported shell variables require a restart.

For server settings, restart the writer gracefully and allow more than the configured shutdown timeout. Keep the same data directory and never edit `profile.json` or `catalog.bt`. The catalog fingerprint keeps the original profile for compatibility. Changes to runtime policy require no data migration. On first writable open, the server recovers pending WAL records and checkpoints them before it accepts buffered writes. Recovery errors block that dataset. Before downgrading to an older binary, explicitly flush and verify a clean shutdown with the current binary. Version 0.4.0 cannot replay pending binary WAL. It also requires a compatible stored profile without the new tag declarations. See [dataset recovery](dataset-wal.md#wal-mode).

With TOML enabled, `POST /datasets/ID/status` returns the active thresholds and `durable_writes` under `effective_settings`. The original settings remain under `profile.settings`. A create request can omit any flush threshold supplied by TOML. For omitted thresholds the stored compatibility defaults are 60 seconds, 50,000 rows and 8 MiB. If the application omits `durable_writes`, the stored fallback is buffered. Removing TOML overrides restores these stored values.

## Server and ingestion

- `[server]` requires `listen` and `data_dir`. Relative paths resolve from the working directory. The built-in healthcheck probes loopback port 8099.
- Optional `max_connections` accepts at least 37 connections, including reserved capacity. It overrides the connection count derived from `BREAKTEST_DB_CONNECTION_BUFFER_BYTES`.
- Optional `memory_limit` sets the process admission budget. The smallest of this value, `BT_MEMORY_LIMIT_BYTES` and the container limit applies, with 5% headroom. Use Docker for a hard memory limit.
- Optional `shutdown_timeout_seconds` accepts 1 through 300 and overrides `BT_SHUTDOWN_TIMEOUT_SECONDS`.
- Without `[ingestion.influxdb]`, existing environment-based [InfluxDB routing](influx-write.md) remains active. Adding the section replaces environment-based write routing. Set `enabled = false` to disable writes through these endpoints. The optional `max_request_size` applies before and after gzip decoding and cannot exceed 8 MiB.
- Enable both the global endpoint and each database writer. Supply a unique bucket name (defaults to the dataset ID) and a `token_env` variable name. A writer can write to the dataset's tables. Reader and administrator credentials remain separate.
- A TOML writer without a table map remembers ordered batches with explicit timestamps. A writer with a table map supports the same [mapping, routing and recent-point deduplication](influx-routes.md) as JSON.


## Dataset readers

For read-only HTTP clients, add one top-level array entry per independent Bearer token in the standalone server TOML. Each variable must contain a distinct random secret of at least 32 characters. Keep administrator and writer tokens separate.

```toml
[[readers]]
token_env = "DASHBOARD_READ_TOKEN"
datasets = ["unifi", "ha"]

[[readers]]
token_env = "POWER_READ_TOKEN"
datasets = ["ha"]
```

These tokens grant only `status`, `query`, `aggregate` and `tags` under the listed dataset IDs. They work with JSON write routes as well as TOML writers. The list replaces the legacy reader grant. Use `readers = []` at the top of the file to disable all non-admin readers. When omitted, `BREAKTEST_DB_DATASET_READ_TOKEN` still grants reads of the single dataset named by `BREAKTEST_DB_INFLUX_BUCKET`. Restart after changing credentials.
