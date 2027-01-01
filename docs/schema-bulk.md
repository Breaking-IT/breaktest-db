# Evolve and backfill a calendar dataset

## Add columns and tables

Send an administrator request to `POST /datasets/homeassistant/alter`. The embedded admin method accepts the same request. Both maps are optional and at least one must contain an addition.

```json
{
  "add_columns": {
    "states": [
      ["brightness", "float64", true],
      ["temperature", "float64", true],
      ["wind_speed", "float64", true],
      ["wind_gust_speed", "float64", true]
    ]
  },
  "add_tables": {
    "topology_summary": [
      ["time", "timestamp_us", false],
      ["devices", "int64", false]
    ]
  }
}
```

The example adds both to the same dataset. To add a table under another ID, send only the table map to that dataset. Existing tables accept nullable columns appended in declaration order. New tables use the [creation rules](datasets.md#generic-datasets). Drops, renames, changing existing types, and changing rollup definitions are unsupported. The expanded profile is limited to 128 KiB.

Coordinate producers before switching. The writer needs exclusive access to the dataset during the alteration. A concurrent user can cause HTTP 409. The writer validates the whole request, flushes pending rows under the old schema and publishes all additions together in the checksummed catalog. Historical rows return null in the added columns, even when the data was once stored under a different key in JSON. Future JSON rows and BTC frames must use the full new column order. Read the resulting `profile` in the response or via `/status` after a lost response. Repeating an addition fails.

**Compatibility.** This operation requires a continuous monthly or yearly dataset without legacy generation directories. Upgrade every reader and writer before the first alteration and back up the dataset first. An altered dataset uses catalog magic `BTCONT06`. Older readers reject it. The original `profile.json`, shard headers and historical blocks stay unchanged. Keep the profile and catalog together. Evolved datasets write full catalogs even when direct delta commits are enabled. Restore a pre-change backup for rollback.

## Compress online appends

`POST /datasets/{id}/append` accepts `Content-Encoding: gzip` with JSON or [BTC columns](dataset-wal.md#optional-columnar-http-append). Both the compressed and decompressed body must fit in 8 MiB. The existing per-batch validation, durability and backlog limits still apply. Avoid wrapping already compressed BTC frames in gzip.

```sh
gzip -c batch.json | curl --fail-with-body -sS \
  -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -H 'Content-Encoding: gzip' \
  --data-binary @- "$BT_DB_URL/datasets/homeassistant/append"
```

## Publish one period offline

Use `breaktest-db bulk-import ROOT DATASET PERIOD` on a pre-created calendar dataset. Release the dataset writer lock first. Supply a single UTC month (`YYYYMM`) or year (`YYYY00`) matching the partition scheme. The importer appends to existing data and builds configured rollups. It streams into unpublished shard suffixes with bounded batches and publishes one catalog commit for the entire input. File rotation still respects the dataset's shard settings.

Each stdin record is a little-endian unsigned 32-bit byte length followed by a JSON append object or BTC frame. Each frame has the online append limits. Finish with four zero bytes and EOF. Use one process per period. For a file with one JSON append object per line, run the following command.

```sh
python3 - <<'PY' | breaktest-db bulk-import /srv/db homeassistant 202611
import struct
import sys

out = sys.stdout.buffer
with open("november.ndjson", "rb") as source:
    for batch in source:
        out.write(struct.pack("<I", len(batch)))
        out.write(batch)
out.write(bytes(4))
PY
```

A missing terminator, invalid batch or row outside the requested period fails the entire import. Readers see the previous committed prefixes until publication. The next writer open trims unpublished tails. Existing WAL recovery can publish earlier writes separately. After a crash or sync error, verify the committed counts before retrying. Replaying a successful import duplicates rows.

## Compact closed months

Set the threshold in the standalone server configuration and restart the writer.

```toml
[databases.homeassistant]
auto_compact_after = 64
```

Use `[storage]` for a global default. Zero disables the worker and is the default. On opened monthly datasets the worker considers UTC months strictly before the current month, one per dataset per pass. It runs when the number of publications affecting that month exceeds the threshold. For older catalogs without counters the initial estimate is the raw block count of the largest stream. Inspect `POST /datasets/{id}/status` with `{"maintenance_plan":true}` for recorded `maintenance_plan.period_publications`. The dataset-wide `generations` counter remains cumulative.

The worker combines small raw blocks in storage order and copies existing summaries and endpoint data. It skips legacy histories, pending deferred summaries and months with deletion masks. It builds the replacement outside the flush lock, rechecks the period under the lock, and publishes only a smaller replacement for an unchanged month. This resets that month's counter to one and invalidates pending delete previews. If a rewrite does not save bytes, another threshold's worth of writes or a restart enables another attempt. For rebuilding a specific grouped level use [grouped consolidation](datasets.md#consolidating-a-historical-grouped-level).

**Reserve disk space.** The worker needs room for a second copy of the period. Retired files remain available to pinned readers and consume disk until an administrator uses the [offline purge procedure](selective-delete.md). Monitor free space separately from active container bytes.
