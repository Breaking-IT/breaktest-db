# Move an InfluxDB 1.8 database to BreakTest DB

Choose the destination layout before copying. The two workflows produce different tables.

| Goal | Use |
| --- | --- |
| Keep measurement names, query with SQL, try existing Grafana InfluxQL panels | Follow the database copy below. Each populated measurement and retention policy becomes a table. |
| Keep a line-protocol writer, verify individual points or migrate in time windows | Use the [native compatibility workflow](influx-compatibility.md#copy-a-database-or-bucket). It builds a schema plan and routes for the default policy. |
| Already have exported files | See [offline import](influx-import.md). Restore a portable InfluxDB backup to a temporary InfluxDB instance before using the URL-based copy. |

## 1. Prepare a consistent source

Use a restored snapshot or pause ingestion **and** continuous jobs for the final copy. The importer reads measurements separately. A live dry run is fine for inventory. A live copy can miss writes and offers no automatic catch-up. Keep the original data and datasource available until verification is complete.

Record the source database name, default and non-default retention policies, measurement names, time bounds, continuous queries and at least one representative Grafana panel. Include jobs that write to other databases. Check for negative timestamps, changing field types and measurements with more than 63 combined tags and fields. These can prevent a copy.

## 2. Install the two tools

[Start BreakTest DB](install.md) and check readiness. In the 0.7.0 source checkout, build the optional Go client with Go 1.23 or later. The server needs no Go runtime. The following commands assume a POSIX shell in the repository root and `btdb-cli` on PATH.

```sh
(cd tools/influxql && go build -trimpath -o ../../bt-influxql .)
export BT_DB_URL=http://127.0.0.1:8099
source_url=http://127.0.0.1:8086
db=unifi
report="$HOME/$db.influx-copy"
```

Set `INFLUX_USERNAME` and `INFLUX_PASSWORD` through your secret manager for authenticated InfluxDB, or omit both for an unauthenticated loopback source. Supply `BREAKTEST_DB_ADMIN_TOKEN` for the destination. Keep credentials out of URLs and shell history. Use HTTPS for a remote source and a private tunnel for a remote plain HTTP destination. Check which server each URL points to.

## 3. Preview the mapping

```sh
./bt-influxql copy -from "$source_url" -db "$db" -dry-run
btdb-cli databases
```

The preview reads source metadata only. Pick a **new** database name and an unused report directory. Default-policy `cpu` becomes `cpu`. For another policy named `archive` it becomes `archive__cpu`. Check the report for normalized names and collision suffixes. Tags become nullable text columns. A field and tag with the same name are stored separately.

Keep `-precision ns` for an exact copy. Choose `-precision ms` only if losing sub-millisecond timing is acceptable. For example, `.123999999` becomes `.123`. Rows are retained but timestamp ties can change ordering. This applies to rollups too. Savings depend on timestamp variation.

## 4. Copy once

```sh
./bt-influxql copy -from "$source_url" -db "$db" -to "$db" \
  -precision ns -out "$report"
```

The importer streams chunks, batches appends, flushes each populated table and checks destination counts against rows received. It never writes to the source. Save the private `report.json` and `schema.json` files. Review `Complete`, row counts, mappings, warnings and query definitions. Check continuous queries on the source directly if discovery lacked permissions.

**If interrupted**, keep the partial destination isolated. Inspect the report and restart with a fresh `-to` name and `-out` path. A retry into the same table could duplicate accepted rows. Use the actual destination name for subsequent commands.

## 5. Verify the data

```sh
btdb-cli tables -d "$db"
btdb-cli describe cpu -d "$db"
btdb-cli query -d "$db" 'SELECT COUNT(*) AS points, MIN(time), MAX(time) FROM cpu'
```

Replace `cpu` and `usage` with a measurement and numeric field from your report. On both systems, compare non-null field counts, minima, maxima and averages over the same closed period. Use the original measurement on InfluxDB and the mapped table in BreakTest DB. For example, run the following in the Influx shell and use `btdb-cli shell -d "$db"` for the second query.

```sql
SELECT COUNT("usage"), MIN("usage"), MAX("usage"), MEAN("usage") FROM "cpu"
WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-02T00:00:00Z';
```

```sql
SELECT COUNT(usage), MIN(usage), MAX(usage), AVG(usage) FROM cpu
WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-02T00:00:00Z';
```

A field count can be smaller than the table row count for sparse measurements. Check several tag groups, first and last readings and empty intervals. Compare against the chosen precision.

## 6. Rehearse Grafana and cut over

Start a read-only gateway on trusted loopback. It uses `BREAKTEST_DB_DATASET_READ_TOKEN` when set, otherwise the admin token. Ensure the credential covers the copied database. The listener itself has **no client authentication**.

```sh
./bt-influxql -db "$db" -schema "$report/schema.json" -listen 127.0.0.1:18086
```

From another shell on the same host, test the endpoint with a mapped field.

```sh
curl -fsSG http://127.0.0.1:18086/query \
  --data-urlencode 'db=unifi' --data-urlencode 'q=SELECT count(usage) FROM cpu'
```

In a **test** Grafana instance keep the original datasource UID, InfluxQL mode and database if unchanged. Point its URL at the gateway and try **Save & test**. For containers, loopback refers to the current network namespace. Use a private connection that reaches the gateway. Compare variables, tag filters, time zones, missing buckets and heavy panels. Explicit policy names and renamed fields can require edits. See [coverage and limits](../tools/influxql/README.md).

- **Continuous queries** — Historical output in the selected database is copied. Definitions do not start jobs. Review the last complete bucket before starting any replacement. The [foreground runner](../tools/influxql/README.md#writing-aggregates) lacks durable scheduling, restart catch-up, upserts and `RESAMPLE`. Test jobs in a fresh target.
- **Retention and access** — Recreate deletion policies, permissions and users separately. Copying policy metadata does not expire data.
- **Writes** — The gateway handles reads. Plan a separate writer using the [native API](datasets.md) or the [line-protocol workflow](influx-compatibility.md). Confirm its schema and field mappings before switching. Test a new point end to end.
- **Rollback** — If comparisons fail, keep readers and writers on InfluxDB. After a cutover, pause writes and reconcile any points unique to the new destination before switching back. Keep the source backup until those checks pass.
