# InfluxQL for BreakTest DB

This optional client links the [InfluxDB 1.8.10 query engine](https://github.com/influxdata/influxdb/tree/v1.8.10/query) and reads BreakTest dataset tables over HTTP or directly from a local snapshot. The Rust database, Studio, embedded library and Platform have no Go build step or background service.

Build in this directory with Go 1.23 or newer. Keep the token in the environment. The client uses `BREAKTEST_DB_DATASET_READ_TOKEN` first and otherwise `BREAKTEST_DB_ADMIN_TOKEN`. Use a trusted endpoint. The default is loopback, with HTTP proxies and redirects disabled.

```sh
go test .
go build -trimpath -ldflags="-s -w" -o /tmp/bt-influxql .
export BT_DB_URL=http://127.0.0.1:8099
/tmp/bt-influxql -db domoticz_archive -tags name,measurement 'SHOW MEASUREMENTS'
/tmp/bt-influxql -db domoticz_archive -tags name,measurement 'SHOW TAG VALUES FROM readings WITH KEY = "name" LIMIT 20'
/tmp/bt-influxql -db domoticz_archive -tags name,measurement "SELECT mean(value) FROM readings WHERE \"name\" = 'PV-Sum' GROUP BY \"measurement\""
/tmp/bt-influxql -db monitoring -tags host 'SELECT derivative(mean(usage),1m) FROM cpu WHERE time >= now() - 1h GROUP BY time(1m),host fill(linear)'
```

A dataset maps to a database and each table to a measurement. Use `-tags` to identify text columns to group by. All other columns are fields. Quote reserved words such as `"name"`. The supported schema includes timestamps, integers, unsigned integers, floating point, booleans and text. Timestamps convert from table ticks to nanoseconds. The command line accepts one statement and returns JSON with `results[0].series`. Errors go to stderr with nonzero exit status.

## Copy an InfluxDB 1.8 database

Use the optional client built above. Run it on a trusted host with access to both endpoints. Start with a restored backup or stop writes and continuous jobs for a consistent cutover. Each measurement is read separately, so a live source can change during the copy.

Set `INFLUX_USERNAME` and `INFLUX_PASSWORD` in the environment for InfluxDB Basic authentication. Omit both for an unauthenticated local server. Set `BREAKTEST_DB_ADMIN_TOKEN` for the destination. Use HTTPS for remote credentials or a trusted tunnel. Plain HTTP does not encrypt either credential. URLs must not contain credentials, query parameters or fragments.

```sh
export INFLUX_USERNAME=reader
export BT_DB_URL=http://127.0.0.1:8099
# Supply INFLUX_PASSWORD and BREAKTEST_DB_ADMIN_TOKEN through your secret manager.
/tmp/bt-influxql copy -from https://influx.example.org:8086 -db unifi -dry-run
/tmp/bt-influxql copy -from https://influx.example.org:8086 -db unifi
/tmp/bt-influxql -db unifi -schema unifi.influx-copy/schema.json -listen 127.0.0.1:8087
```

The preview reads source metadata only and prints the plan as JSON. It does not need destination credentials. The copy creates a **new** database with the same name. Use `-to unifi_archive` to change it, `-url` to override `BT_DB_URL` and `-out` to choose a new report directory. Existing databases and output directories are never reused.

### Timestamp precision

The default `-precision ns` preserves nanoseconds. To discard sub-millisecond precision across all tables and policies, including stored rollups, use a fresh destination with `-precision ms`.

```sh
/tmp/bt-influxql copy -from https://influx.example.org:8086 -db unifi -to unifi_ms -precision ms
```

The importer converts timestamps using integer division by 1,000,000 and creates `timestamp_ms` columns. For example, `12:00:00.123999999` becomes `12:00:00.123`. Every point is retained, even for the same series and millisecond. The original order within a millisecond cannot be inferred from the timestamp alone. Use milliseconds for numeric SQL time bounds on these tables. The preview and report include `Precision`.

Storage savings depend on timestamp compression. In a synthetic test with 100,000 one-second readings, one tag and one integer field, adding random sub-millisecond offsets produced 527,266 bytes at ns precision and 220,140 at ms precision. With exact-second timestamps, the same test used 220,514 and 220,142 bytes respectively. These are total table file sizes after flush and shutdown.

The importer reads chunked InfluxQL results with nanosecond precision and writes batches of up to 2,000 rows, splitting around 6 MiB. It flushes and checks the destination row count against the number received per table. This verifies accepted rows, not a transactionally consistent source snapshot. It never writes to the source. It does not copy users, permissions, subscriptions or server configuration.

### Retention policies and continuous queries

* The default policy uses the measurement name. Other policies get separate tables such as `archive__cpu`. Only combinations with points create tables. Retention durations are recorded, with no automatic deletion.
* Existing continuous-query output in the selected database is copied like any other measurement. Definitions visible to the source account are saved in `report.json`. If metadata access fails, the copy warns and continues. Check the original server for jobs writing to a different database.
* No query is scheduled or replayed. Before enabling a replacement, review its mapped source, target, time interval, last complete bucket and any `RESAMPLE` clause. A job writing overlapping buckets can duplicate copied rows. The [foreground runner](#writing-aggregates) has no persistent scheduler or upserts. For new jobs, start with a fresh target and compare its output before switching readers.

### Files and limits

The private directory `<destination>.influx-copy` contains `report.json` with the name mappings, row counts, policies, query definitions and completion flag. On success it also contains `schema.json` for the gateway. Treat the report as sensitive because definitions may include literal values.

Names are normalized to lowercase letters, digits and underscores, with numeric suffixes for collisions. Tags become nullable text columns. A same-named field gets a separate column. The schema maps supported field aliases back for InfluxQL. Use the reported physical names for renamed tables, tags or ambiguous fields. Queries that explicitly reference other retention policies need adjustment.

The source must expose a consistent field type and at most 63 combined tags and fields per measurement across policies. Negative timestamps and unsupported schemas fail the copy. A failure can leave a partial database. Check the report and use a fresh destination and output directory for another attempt. The client never retries ambiguous appends.

Run the end-to-end check in this directory with `python3 compare_copy.py /path/to/breaktest-db /tmp/bt-influxql /path/to/influxd`. It uses disposable loopback stores.

## Execution

* The client delegates expression evaluation, selectors, transformations, subqueries, forecasting, time zones, interpolation and result assembly to InfluxQL. For example, `SELECT max(m) FROM (SELECT mean(usage) AS m FROM cpu WHERE time >= now() - 1d GROUP BY time(1h))` computes a maximum of hourly means.
* Timestamp bounds run on the database. Eligible counts, signed integer and floating-point sums and means and grouped first/last selectors run in Rust. Supported plans include tag groups, fixed UTC buckets and conjunctions of tag comparisons. Compatible `count`, `sum` and `mean` expressions over a single measurement share one native scan per set of bounds, filters, groups and ordering. Direct native sums use SQL nulls to distinguish empty fields from zero. Means and explicit counts keep their own non-null counts. Wide requests can fall back to separate reductions. Multiple last values share one scan and each field keeps its own timestamp. Single-window `last` reads indexed blocks newest first. Repeated grouped reads can skip whole blocks after learning their exact group coverage. Simple raw limits can skip older blocks. Unfiltered `SHOW TAG VALUES` uses dictionary-backed `SHOW VALUES`. Eligible filtered lookups use native distinct queries. Other supported catalog forms include `SHOW TAG KEYS`, `SHOW FIELD KEYS`, `SHOW SERIES` and `SHOW MEASUREMENTS`. Use tag predicates for catalog filtering.
* With a local native snapshot, simple ascending `GROUP BY time(...) fill(none)` reductions with fixed bounds and at most one tag can assemble the series directly from native rows. InfluxQL still prepares the query. Limits, transformations, offsets, custom time zones and complex grouping use the normal cursor. Single-statement numeric epoch responses use a buffered JSON writer after validation. The native database JSON API is unchanged. See the [UniFi gateway results](../../docs/benchmarks/unifi-four-paths.md#memory-benchmark).
* Other plans fetch bounded raw rows. Use an explicit time range for large tables. The fallback caches up to 50,000 input rows across measurements per execution. Other limits include 64 measurements, 10,000 series per iterator, 50,000 buckets, 50,000 output rows, 500,000 output cells and 32 MiB of HTTP responses per execution. These are work limits, not an RSS ceiling. Several HTTP reads may see different snapshots during ingestion. Use native SQL for large scans outside the optimized subset.
* Only the current database and the implicit or `autogen` retention policy are accepted. Duplicate points retain BreakTest storage semantics. User and retention policy administration, Flux and a persisted scheduler are outside the adapter. Use only with trusted queries.

### Try an existing Grafana InfluxQL dashboard

Start the optional gateway **on the same trusted machine as Grafana**. The Rust database must already contain the data. Restore a portable InfluxDB backup into InfluxDB first, then [copy the database](#copy-an-influxdb-18-database). Use a fresh dataset and preserve table names, field types, timestamps and tags.

```sh
export BT_DB_URL=http://127.0.0.1:8099
/tmp/bt-influxql -db unifi -listen 127.0.0.1:18086 -schema unifi.json
```

For a **local immutable snapshot**, build the optional Rust static library and link it into the gateway. Run from the repository root with cgo and a C compiler available. Use a fresh Go link after rebuilding the Rust archive because Go does not track changes to external static libraries.

```sh
cargo rustc --release --locked --lib --features influx-native --crate-type staticlib
(cd tools/influxql && go build -tags native -ldflags="-s -w -buildid=$(date +%s)" -o /tmp/bt-influxql-native .)
/tmp/bt-influxql-native -local /path/to/snapshot -db unifi -listen 127.0.0.1:18086 -schema unifi.json
```

Pass a store root containing `.datasets`. Use a flushed, consistent copy and restart the gateway when replacing it. This mode reads files with the gateway process's permissions and caches up to eight table readers. It ignores the HTTP endpoint and tokens. Keep using the HTTP mode for a live writer or remote database.

In local mode Rust executes the dataset queries and partitions raw observations into series. A bounded binary buffer transfers typed rows in process. Grafana still uses the InfluxQL HTTP and JSON interface. The Go engine handles residual expressions, series ordering, pagination and final response assembly. The same 32 MiB request budget applies to binary results. A cancelled request is checked between native calls, so a scan already in progress can finish before cancellation takes effect.

For example, this `unifi.json` declares text columns used as tags for two measurements and maps an old field name to the physical column in BreakTest.

```json
{
  "uap": {"tags": ["name", "site_name", "source"], "fields": {"user-num_sta": "user_num_sta"}},
  "clients": {"tags": ["ap_name", "mac", "site_name", "source"]}
}
```

Supply the complete tag list for each table. Use `-tags` for names common to all measurements. Each logical field needs a unique physical column. Fields that share a name with a tag need special handling during import.

In a test Grafana instance, keep the InfluxQL datasource UID, database, query language and panel queries. Change the datasource URL to `http://127.0.0.1:18086`, then use **Save & test**. For Grafana in Docker Desktop, use `http://host.docker.internal:18086` if it can reach the host loopback interface. Check the selected range and template variables. Allow for Grafana's datasource cache when comparing results.

The listener serves `/ping` and read-only GET or form POST `/query`, including epoch timestamps and up to 16 statements. It accepts one configured database and two active requests at a time. The listener **does not authenticate local clients**. It uses its own upstream token and ignores Grafana credentials. Keep it on trusted loopback and prefer a dataset-scoped read token. It cannot serve writes, continuous queries or the entire InfluxDB API. Stop it with Ctrl+C.

See the [Grafana and native benchmark](../../docs/influxql-benchmark.md) for results and limitations.

### Writing aggregates

Writes require the admin token, an unset read token and an explicit `-into` matching a pre-created SQL table in the same database. For example, create `CREATE TABLE hourly(time TIMESTAMP_MS, host TEXT, average FLOAT)` in BreakTest SQL. Make aliases match target columns. A batch includes time, grouped tags and selected fields. Null-only buckets are skipped. The target must represent the exact timestamp.

```sh
/tmp/bt-influxql -db monitoring -tags host -into hourly 'SELECT mean(usage) AS average INTO hourly FROM cpu WHERE time >= now() - 1d GROUP BY time(1h),host'
/tmp/bt-influxql -db monitoring -tags host -into hourly 'CREATE CONTINUOUS QUERY hourly_cpu ON monitoring BEGIN SELECT mean(usage) AS average INTO hourly FROM cpu GROUP BY time(1h),host END'
```

These are independent examples. Continuous queries run in the foreground until stopped. The first run occurs at the next UTC bucket boundary and reads the just-completed bucket. Fixed intervals of at least one second are supported. There is no durable registration, restart catch-up, `RESAMPLE`, upsert or late-data reconciliation. Each execution sends at most one 8 MiB append. A failure stops the command. Verify the destination after an ambiguous failure before retrying because appends can produce duplicates.

### Repeat the comparison

Build BreakTest DB with `cargo build --locked --bin breaktest-db` at the repository root and build the client as above. Supply a local InfluxDB 1.8.10 server binary. Run this command from the repository root.

```sh
python3 tools/influxql/compare.py target/debug/breaktest-db /tmp/bt-influxql /path/to/influxd
```

Set `BT_TEST_NATIVE=1` and supply the native binary to exercise the local reader in the loopback gateway. The CLI continues to exercise HTTP.

The script starts both binaries on loopback with temporary storage and reporting disabled on the reference server. It compares parsed series names, tag sets, columns, timestamps, values and ordering through the CLI and the loopback HTTP endpoint for 123 deterministic statements over two small tables, including a flushed sparse table. It treats missing and null series as empty. This covers query results on the fixtures. It does not check response headers, the full JSON envelope, error messages, random sampling, continuous execution or every data distribution.

On a separate local copy of Domoticz, the CLI and the native SQL endpoint returned the same count of 28,290,408 non-null values, the same PV-Sum mean (5567.5680013309675) and the same Temperature sum (371604797.2484131). Grouping PV-Sum by measurement also produced identical counts and averages. The client includes process startup and HTTP time. The 123-query test does not require that dataset.
