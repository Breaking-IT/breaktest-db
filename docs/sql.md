# SQL and the database shell

[Native SQL functions and InfluxDB 1.8 differences](sql-function-audit.md)

[Find an interface, route or function](query-reference.md) · [Migrate InfluxDB 1.8](influx-18-migration.md)

Use SQL for generic time series and [performance runs](#query-a-performance-run). A database can be an existing JSON dataset or a new collection of tables. The same engine handles SQL, JSON and embedded reads. Performance runs, host metrics and synthetic monitoring retain their [dedicated routes](queries.md).

See [CSV and Python](csv-python.md) for bulk transfers, sample data and [Tab completion](csv-python.md#shell-completion).

See [interoperability](interop.md) to use PostgreSQL drivers, export Parquet files or query from Node.js.

## Query a performance run

Use the directory containing published runs as the local root and the run directory name as the ID. For an active run, connect to its writer with `--url` instead of `--local` and set `BREAKTEST_DB_ADMIN_TOKEN`. Run SQL is read-only.

```sh
btdb-cli shell --local "$HOME/jmeter/breaktest-rs/my-project/results" --run RUN_ID
```

```sql
SHOW TABLES;
SHOW VIEWS;
DESCRIBE requests_error;

SELECT sampler_name, COUNT(*) AS requests,
       ROUND(AVG(response_time), 2) AS avg_ms
FROM requests_raw
GROUP BY sampler_name
ORDER BY avg_ms DESC;
```

For a sealed run, use `final_statistics` for saved totals and percentiles. To calculate an exact P95 over raw samples, choose an interval within the recording. Replace these UTC bounds with your own. Smaller windows help keep per-group histograms within the [memory budget](studio.md#live-snapshots-and-percentiles).

```sql
SELECT sampler_name, COUNT(*) AS requests,
       ROUND(AVG(response_time), 2) AS avg_ms,
       ROUND(P95(response_time), 2) AS p95_ms
FROM requests_raw
WHERE time >= '2026-11-25T16:20:00Z' AND time < '2026-11-25T16:21:00Z'
GROUP BY sampler_name
ORDER BY p95_ms DESC;
```

The [run catalog](studio.md#run-catalog-and-error-details) explains which views use one-second buckets and which describe the whole run. [Shared SQL functions](sql-function-audit.md) include selectors, ordered calculations and math on aggregate results.

## Try it locally

Build with `cargo build --release --locked`. From the repository root, open a fresh directory with `./target/release/btdb-cli shell --local ./data/sql-demo`. No listener or token is needed. Paste these statements into the shell.

```sql
CREATE DATABASE monitoring;
USE monitoring;
CREATE TABLE cpu (time TIMESTAMP_MS, host TEXT NOT NULL, usage FLOAT);
INSERT INTO cpu VALUES (0,'pi',45), (1000,'pc',32), (500,'pi',67);
SHOW TABLES;
DESCRIBE cpu;
SELECT time_bucket('1s', time) AS bucket, host, COUNT(*) AS samples, AVG(usage) AS mean
FROM cpu
WHERE time >= 0 AND time < 2000
GROUP BY bucket, host
ORDER BY bucket;
```

| bucket | host | samples | mean |
| ---: | --- | ---: | ---: |
| 0 | pi | 2 | 56.0 |
| 1000 | pc | 1 | 32.0 |

Finish each statement with a semicolon on its last line. Use one statement per input block. Enter `\q` on a line by itself to close the shell. Running the creation commands again will report a conflict. Reopen the data with a one-shot query instead.

```sh
./target/release/btdb-cli query --local ./data/sql-demo -d monitoring \
  'SELECT * FROM cpu ORDER BY time DESC LIMIT 10' --json
```

Local mode opens the root for writing. Keep one writable owner. If a server owns the directory, connect to that server.

## Connect to a server

After [starting the server](install.md), keep its `BREAKTEST_DB_ADMIN_TOKEN` in the environment. The client uses plain HTTP, defaults to loopback, disables proxies and redirects, and accepts an explicit `--url`. Use a private connection such as an SSH tunnel for a remote server.

```sh
export BT_DB_URL=http://127.0.0.1:8099
btdb-cli databases
btdb-cli create database sensors
btdb-cli sql -d sensors 'CREATE TABLE meter (time TIMESTAMP, watts DOUBLE)'
btdb-cli sql -d sensors 'INSERT INTO meter VALUES (now(), 115.5)'
btdb-cli tables -d sensors
btdb-cli describe meter -d sensors
btdb-cli query -d sensors "SELECT AVG(watts) FROM meter WHERE time >= now() - INTERVAL '1 hour'"
btdb-cli shell -d sensors
```

`sql` and `query` are equivalent. Commands print tab-separated rows with headers, or JSON for command acknowledgements. Use `--json` for scripts. Errors go to stderr with a nonzero exit code for one-shot and piped commands. `USE` selects a database for the current shell only.

## HTTP and embedded access

Send one statement per request to `POST /sql` with the admin token. Omit `database` for `SHOW DATABASES` or `CREATE DATABASE`. The same body works through `Embedded::admin("/sql", &body)`.

```sh
curl --fail-with-body -sS "$BT_DB_URL/sql" \
  -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"database":"sensors","sql":"SELECT COUNT(*) AS samples FROM meter"}'
```

```json
{"columns":["samples"],"rows":[[1]]}
```

For read-only access use `POST /datasets/{id}/sql` with just `{"sql":"SHOW TABLES"}`. The server accepts the admin token or the [configured dataset read token](telegraf-live.md) for its single configured bucket. This route rejects writes, global discovery and database overrides. To use it in the CLI, unset `BREAKTEST_DB_ADMIN_TOKEN`, set `BREAKTEST_DB_DATASET_READ_TOKEN` and pass `-d`. An admin token takes precedence when both variables are set.

## Catalog and compatibility

- Existing generic datasets appear under their IDs. SQL uses their original profile, rollups, time unit, lifecycle and durability settings. Read and append through either interface. Existing profiles are immutable, so adding tables to them is unsupported.
- `CREATE DATABASE` publishes a namespace under `.datasets/dataset-{id}`. Each `CREATE TABLE` publishes an independent continuous dataset inside that namespace. The native table profile enables [durable writes](dataset-wal.md), yearly partitioning and flush thresholds of 10 seconds, 8,192 rows or 1 MiB. No materialized rollups are created automatically. There is no cross-table transaction.
- To use native JSON with a SQL-created table, call `/datasets/{id}/tables/{name}/{operation}` as admin. Supported operations are `status`, `query`, `aggregate`, `append` and `flush`. Include the usual `table` field for reads and appends. For example, POST `{"table":"cpu","start":0,"end":2000}` to `/datasets/monitoring/tables/cpu/query`. Existing datasets keep `/datasets/{id}/{operation}`.
- `SHOW DATABASES` lists published names on disk without opening datasets. `SHOW TABLES` lists table names and `DESCRIBE name` returns the native column types and nullability. Names use 1–64 lowercase ASCII letters, digits or underscores. Unquoted SQL identifiers fold to lowercase. Double-quote names that start with digits.
- Use the existing JSON or binary ingest endpoints for large batches. Repeating an accepted INSERT can duplicate samples. Read-only stores reject writes.

## Time-series analysis

Run these examples against the `monitoring.cpu` table from [Try it locally](#try-it-locally). They work in the CLI, HTTP and embedded clients, and in [DB Studio](studio.md) for reads.

### Query a rolling time window

```sql
SELECT time, host, usage FROM cpu
WHERE time > NOW() - 5 days AND time <= NOW()
ORDER BY time DESC LIMIT 100;
```

`NOW() - 5 days`, `NOW() - 5d` and `NOW() - INTERVAL '5 days'` are equivalent. Each execution reads the database clock once and converts the bounds to table ticks before scanning. A fixed archive can have no readings in that window. Use an explicit date range for historical data.

Use positive whole numbers with `ns`, `us`, `ms`, `s`, `m`, `h` or `d`. Seconds, minutes, hours and days also accept singular and plural words. A day is exactly 24 hours. Durations must be exactly representable in the table's timestamp unit.

### Find the busiest hosts

```sql
SELECT host, COUNT(*) AS samples, P95(usage) AS p95_pct,
       MAX(usage) - MIN(usage) AS spread
FROM cpu
WHERE time BETWEEN 0 AND 1999
  AND (host IN ('pi', 'pc') OR host LIKE 'worker%')
  AND usage IS NOT NULL
GROUP BY host
ORDER BY p95_pct DESC LIMIT 10;
```

The sample returns `pi` first with two samples, a 95th percentile of 65.9 and a spread of 22. `BETWEEN` includes both endpoints. For adjacent queries prefer `time >= start AND time < end` to avoid counting the boundary twice.

`P50(x)`, `P90(x)`, `P95(x)` and `P99(x)` are shortcuts for `PERCENTILE(x, fraction)`. You can also use `QUANTILE(x, fraction)` or `PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY x)`. The fraction ranges from 0 to 1. The engine skips nulls, finds the rank at `fraction * (count - 1)` and linearly interpolates the adjacent values as float64. Percentiles of the same column share one distribution.

For a single time bucket over one signed int32 or int64 measure, the engine can count exact occurrences in up to 65,536 integer bins. Eligible reads can process more than a million values without allocating a sample per row. See [integer scan statistics](datasets.md#integer-scan-statistics) for the conditions and fallback. The general percentile reader retains at most one million non-null samples across distinct percentile fields and groups. Reduce the time range if a query reaches this limit.

### Statistics and timestamps of extrema

```sql
SELECT measurement, AVG(value), STDDEV(value), VARIANCE(value), MEDIAN(value),
       MIN(value), MIN_TIME(value), MAX(value), MAX_TIME(value)
FROM readings
WHERE time >= NOW() - 24 hours
GROUP BY measurement;
```

`MIN_TIME` and `MAX_TIME` return the earliest timestamp at the minimum and maximum
numeric value, respectively. They use the table's time unit. For the last sample
timestamp regardless of value, use `MAX(time)`.

`VARIANCE` and `STDDEV` use the sample divisor (n − 1), as do `VAR_SAMP` and
`STDDEV_SAMP`. Use `VAR_POP` and `STDDEV_POP` for the population divisor n.
One non-null sample yields null for sample statistics and zero for population
statistics. `MEDIAN` computes the exact midpoint using the same interpolation
as P50. The general reader charges retained samples to the [aggregate memory budget](queries.md#percentiles-and-reset-aware-counters). MEDIAN and percentiles on the same field share their counts or samples.

### Text patterns

```sql
SELECT host, COUNT(*) AS n FROM cpu
WHERE host NOT IN ('test', 'idle') AND host ILIKE '%worker%'
GROUP BY host HAVING COUNT(*) > 100 ORDER BY n DESC LIMIT 10;

SELECT time, host, usage FROM cpu
WHERE REGEXP_LIKE(host, '^worker-[0-9]+$')
ORDER BY usage DESC LIMIT 10;
```

LIKE and ILIKE match the entire string. Use `%` for zero or more characters, `_` for any one character, and a backslash to quote the next character. ILIKE folds ASCII case. A plain literal prefix followed by `%` uses the existing prefix check. For substring regex matching use `host REGEXP 'pattern'`, `host ~ 'pattern'` or `REGEXP_LIKE(host, 'pattern')`. Anchors restrict matches to a boundary. The regex-lite engine excludes lookaround and backreferences. General patterns are limited to 1,024 bytes with bounded nesting and compiled size. Use NOT to exclude matches.

### Fill missing intervals

```sql
SELECT TIME_BUCKET_GAPFILL('1s', time) AS bucket, COUNT(*) AS samples, AVG(usage) AS mean
FROM cpu
WHERE time >= 0 AND time < 4000
GROUP BY bucket ORDER BY bucket;
```

This returns four buckets. Empty buckets have count zero and null for other measures. With `TIME_BUCKET` or `TIME_BUCKET_GAPFILL`, add `FILL(LINEAR)`, `FILL(PREVIOUS)`, `FILL(0)` or `FILL(NULL)` after GROUP BY and before ORDER BY to override the missing measures. Previous values come from the last observed bucket of the same series. Leading gaps are null. A null in an observed bucket stays null.

Provide a finite upper time bound. Studio and SQL use the same epoch-aligned buckets. Partial edge buckets include only samples within the requested range. With grouping, only dimension combinations observed in that range are expanded. The limits are 100,000 generated rows, 500,000 cells and a 32 MiB budget for repeated payloads. LIMIT applies after filling.

### Compare consecutive samples

```sql
SELECT time, host, usage,
       usage - LAG(usage) OVER (PARTITION BY host ORDER BY time) AS change,
       AVG(usage) OVER (PARTITION BY host ORDER BY time ROWS 2 PRECEDING) AS moving_avg
FROM cpu
ORDER BY time DESC LIMIT 20;
```

Window functions see filtered raw samples in ascending time order before final ordering and LIMIT. Use `ROW_NUMBER()`, `LAG(field[, offset])`, `LEAD(field[, offset])`, or a rolling `AVG` or `SUM`. Omit PARTITION BY to use one series. The rolling frame includes the current row and up to N preceding rows, ignoring nulls. `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` is equivalent to `ROWS 2 PRECEDING`. Offsets and frame sizes range from 0 to 100,000. Ties in time have no guaranteed order. One statement supports 16 windows and 500,000 window result cells.

### Match samples by time

Create a second table in the CLI, then run the SELECT from any client.

```sql
CREATE TABLE memory (time TIMESTAMP_MS, host TEXT NOT NULL, used_mb INT);
INSERT INTO memory (host, time, used_mb) VALUES ('pi', 0, 512), ('pc', 1000, 2048);
SELECT time, host, usage, used_mb
FROM cpu LEFT JOIN memory USING (time, host)
WHERE time >= 0 AND time < 2000 ORDER BY time;
```

The sample at time 500 has null memory usage. Use INNER JOIN to omit unmatched samples. You can also qualify names, as in `FROM cpu c JOIN memory m ON c.time = m.time AND c.host = m.host`. Select explicit columns. Both tables must be in the same database with identical time units. The join requires equality on time and supports up to seven more matching text, boolean, integer or UUID keys. Null keys never match. Duplicate keys produce all matching pairs. Each table has its own read snapshot.

Place the smaller input on the right. Studio and the CLI build the same in-memory index, limited to 100,000 right-side rows and a 32 MiB data budget. The maximum is 500,000 matching pairs. A time range on the left input or shared USING time key narrows both scans. Joins support raw projections and windows.

### Add a nullable column

Use an admin connection or the writable CLI on a SQL-created table. Pause other users of that table, including separate offline readers, during migration. Back up the store and allow disk space for a second copy.

```sql
ALTER TABLE cpu ADD COLUMN region TEXT;
INSERT INTO cpu (time, host, usage, region) VALUES (4000, 'pi', 52, 'eu');
SELECT time, host, region FROM cpu ORDER BY time DESC;
```

Old rows get null in the new column. Named INSERTs can omit nullable fields and must include time and all required fields. Positional INSERT and native JSON append still require the full row width. Update positional producers before resuming them.

ADD COLUMN streams the table into a sibling directory in bounded batches and publishes it with an atomic directory exchange. This requires macOS or Linux and filesystem support for directory exchange. A busy table can return a conflict. After an interrupted migration, inspect DESCRIBE and back up any leftover `.alter-<table>` directory before moving it aside. It can contain the previous table. The engine refuses to overwrite it. Existing JSON-created profiles remain immutable.

### Choosing an execution path

Prefix a SELECT with `EXPLAIN` to validate it without scanning samples. Ordinary queries and compatible aggregates retain their native paths, including available rollups. Text IN, NOT IN, LIKE, ILIKE and regular expressions can use native aggregate filters. Same-column equality alternatives can use a single membership test. Arithmetic on aggregate results and gap filling run after aggregation. An operation of `sql_scan` means the SQL executor needs individual samples, for example for a join or residual SQL expression. Exact percentiles now use native aggregation on compatible plans. Its request describes the base read. Use the complete SQL statement to reproduce the result.

Extended raw scans retain at most 100,000 rows, one million input cells and a 32 MiB variable-payload budget. Use a time bound to restrict the scan. A LIMIT can reduce retained rows for raw reads and ascending windows that only need earlier samples. For descending windows or LEAD, also bound the input range.

## Catalog values

`SHOW VALUES` lists distinct, non-null strings in a text column in ascending, case-sensitive order. Use it through the same SQL route as `SHOW TABLES`, including with a database-scoped read token.

```sql
SHOW VALUES "name" FROM "readings";
SHOW VALUES "name" FROM "readings" CONTAINING 'pump';
SHOW VALUES "name" FROM "readings" CONTAINING 'pump' AFTER 'Pump A';
```

`CONTAINING` performs a case-insensitive literal substring search across the entire table. Each response has `columns`, `rows` and a boolean `more`. When `more` is true, pass the last returned value as the exclusive `AFTER` cursor, keeping the same search. Each page uses a fresh snapshot and retains at most 256 strings and 64 KiB of unescaped text. Normal SQL statement size limits apply to searches and cursors.

Continuous tables reuse exact block dictionaries where available. Other blocks require only the selected column to be decompressed. Dictionary-encoded blocks supply their entries directly. Plain and run-length encodings contribute their values as a stream. The lookup also checks unflushed data visible to SELECT. No extra files or write-time indexes are required.

## SQL subset

| Construct | Behavior |
| --- | --- |
| CREATE TABLE | First column must be non-null `time`. Use TIMESTAMP (microseconds), TIMESTAMP_S, TIMESTAMP_MS, TIMESTAMP_US or TIMESTAMP_NS. Add 1–63 data columns. They default to nullable. Use NOT NULL to require a value. |
| Types | [Native types](datasets.md#field-types) plus SMALLINT, INT, INTEGER, BIGINT, REAL, FLOAT, DOUBLE PRECISION and BOOL. FLOAT maps to float64. |
| INSERT INTO name VALUES | One or more tuples in schema order or an explicit column list. Use numeric, single-quoted text, boolean or null literals. Double a single quote to escape it. |
| SELECT | One table or one time join. Use `*` alone for a single table or list columns and measures with optional AS aliases. Use unique result names. |
| Time | Integer Unix ticks in the declared unit, a quoted ISO date such as '2026-07-26' (midnight UTC), a quoted RFC 3339 timestamp such as '2026-07-26T14:30:00+02:00', NOW() or a [relative time](#query-a-rolling-time-window) such as `NOW() - 5 days`. Timestamps require Z or a UTC offset and must be exactly representable in the table's unit. NOW() is evaluated once per statement. Results use table ticks. |
| WHERE | Combine comparisons with NOT, AND, OR and parentheses, in decreasing precedence. Negating a comparison still excludes nulls. Prefer inclusive start and exclusive end. The default window is [0, 9223372036854775807). Use a nonempty window. |
| Predicates | Use =, !=, <>, <, <=, >, >=, [NOT] IN, [NOT] BETWEEN, IS [NOT] NULL and the [text patterns](#text-patterns) below. Up to 32 predicates and 256 non-null literals per IN list. Match literals to column types. Null tests work on all fields. Other comparisons support time, integers, floats, text and booleans. |
| Arithmetic | Use +, -, *, / and parentheses on numeric columns, measures or window results in SELECT. Arithmetic uses float64. Null propagates. Division by zero and non-finite results are errors. |
| Measures | COUNT(*), COUNT(field), AVG, SUM, MIN, MAX, FIRST, LAST, DELTA and RATE use [native semantics](datasets.md#aggregate-predicates-and-counter-ranges). FIRST and LAST skip nulls. FIRST_TIME(field) and LAST_TIME(field) return the timestamps of those same observations, including for text fields. MIN(time) and MAX(time) return the earliest and latest matching ticks. SUM(field * numeric_literal) scales each input as float64 before accumulation. Use one SUM per scaled field. Use an explicit time range or bucket for meaningful rates. |
| Statistics | [Variance, standard deviation, median and timestamps of extrema](#statistics-and-timestamps-of-extrema) on numeric columns. |
| GROUP BY | List every selected dimension by source name and the selected time bucket by alias (default `time`). Positions such as GROUP BY 1, 2 also work. TIME_BUCKET uses fixed positive intervals in ns, us, ms, s, m, h, d or w aligned to Unix epoch with an optional signed offset such as `TIME_BUCKET('1h', time, '-15m')`. |
| DISTINCT | Use SELECT DISTINCT on one or more grouping columns, or COUNT(DISTINCT column) as the sole expression. The count excludes nulls. The same group and memory limits apply. Use a single table without explicit GROUP BY. |
| HAVING | Compare a selected aggregate or its alias with one numeric literal after grouping, e.g. HAVING COUNT(*) > 100. |
| ORDER BY | Raw time, time bucket alias or an aggregate result name, ASC or DESC. A single-table raw query without windows can rank a selected numeric column with LIMIT. Only the best N rows are retained. Ties have no guaranteed order. |
| LIMIT | 1–100,000. LIMIT plus OFFSET cannot exceed 100,000. For grouped dimensions use SLIMIT and SOFFSET after row paging clauses to choose series by serialized group key. Row LIMIT and OFFSET apply globally to the chosen series. Simple raw reads retain at most N qualifying rows for LIMIT N, even across overlapping generations. A descending LIMIT with only unpartitioned LAG windows also retains the largest requested offset, within the 100,000-row cap. For single-table raw queries without windows on indexed continuous data, the reader uses block timestamps to skip ranges that cannot improve the earliest or latest N matches. Sparse matches or overlapping blocks can still require a full scan. Aggregate limits apply after grouping and do not bypass native bucket or cell limits. |
| EXPLAIN SELECT | Validate and show the translated native request and output mapping without scanning rows. Use the JSON aggregate endpoint with `"explain":true` for actual summary and raw block counts. |

Statements are limited to 16 KiB and 4,096 non-whitespace tokens. The JSON request limit is 64 KiB. The HTTP CLI caps a response at 64 MiB. Subqueries, arbitrary functions, non-time joins, UPDATE, DELETE and destructive schema alterations are outside this subset.

## Build and verify

The default build includes SQL and the CLI. For a minimal server use `--no-default-features --features server`. For embedded SQL without HTTP dependencies use `--no-default-features --features sql`. The minimal embedded build remains `--no-default-features`.

Run `cargo test --release --locked --test sql` for compatibility, persistence and access checks. To compare loopback latency and RSS snapshots, run `python3 tools/sql_bench.py target/release/breaktest-db --baseline /path/to/previous/breaktest-db`. Omit the baseline option to compare SQL and JSON on one binary. The script uses temporary stores, 100,000 rows, 100 output buckets, 20 warmups and 200 measured requests per interface. It checks every result. RSS snapshots are process readings, not peak memory measurements.

### Initial local comparison

On the development Mac, the median of three release runs gave these results. The baseline was built from the same working tree before the SQL changes. Each new server ran the JSON workload first, followed by SQL on the same data. The benchmark checks a fixed-interval average and count over flushed rows.

| Measurement | Previous JSON | Current JSON | Current SQL |
| --- | ---: | ---: | ---: |
| Median latency, µs | 303 | 286 | 310 |
| 95th percentile, µs | 366 | 373 | 411 |
| RSS after workload, MiB | 22.19 | 22.58 | 22.92 |

The default binary grew from 8.81 to 9.77 MiB. Idle server RSS rose from 2.66 to 2.73 MiB. Run-to-run variance was substantial. These short sequential measurements do not establish a general speedup or cover ingestion under load, peak RSS or constrained devices.

### Phase 5 performance check

We compared the default release just before the SQL expansion with the Phase 5 default release on one development Mac. We ran the same loopback benchmark 20 times per binary, alternating which ran first. Each run checked every JSON and SQL result. The table shows medians across the 20 runs.

| Measurement | Before Phase 5 | Phase 5 |
| --- | ---: | ---: |
| Idle server RSS | 2.75 MiB | 2.67 MiB |
| After JSON and SQL reads | 22.97 MiB | 22.95 MiB |
| JSON median | 289.05 µs | 291.00 µs |
| SQL median | 298.55 µs | 289.45 µs |
| JSON p95 | 383.50 µs | 408.75 µs |
| SQL p95 | 400.60 µs | 373.80 µs |

The binary grew by about 438 KiB, from 10.29 to 10.72 MiB. JSON median latency rose 0.7% and JSON p95 rose 6.6%. Individual JSON p95 measurements ranged from 307 to 490 µs before and 317 to 582 µs after. SQL median latency fell 3.0% and SQL p95 fell 6.7%. The variation makes a small regression or improvement difficult to isolate. These tests cover local reads and exclude concurrent ingest and peak memory.

Use `python3 tools/sql_bench.py target/release/breaktest-db --analytics` to check the extended operations separately. It adds two warmups and 20 measured reads per case. The filter, three percentiles and gap-fill examples cover 100,000 samples. The moving average and time join cover 10,000. Exact percentiles and joins require individual observations, so narrow the time range before comparing their cost with a rollup-backed query.

## Ordered functions

```sql
SELECT time, host, usage,
       DIFFERENCE(usage) OVER (PARTITION BY host ORDER BY time) AS change,
       DERIVATIVE(usage, '1m') OVER (PARTITION BY host ORDER BY time) AS per_minute
FROM cpu ORDER BY time;

SELECT TIME_BUCKET('1h', time, '15m') AS bucket, host, MEAN(usage)
FROM cpu WHERE time >= NOW() - 24 hours AND time < NOW()
GROUP BY bucket, host FILL(LINEAR) ORDER BY bucket LIMIT 100 OFFSET 0 SLIMIT 2;
```

Omit OVER to process all selected samples as one series. Each result keeps the input row and adds a float64 or null. Null input leaves state unchanged. Operations needing a previous point start with null. Integer differences are computed before conversion. These functions share state logic with [native JSON](datasets.md#ordered-transforms-and-interpolated-aggregates).

* DIFFERENCE subtracts the previous value. INCREASE treats a decrease as a counter reset and contributes the new value.
* DERIVATIVE divides the difference by elapsed units, defaulting to seconds. Duplicate timestamps yield null for the derivative. NON_NEGATIVE_DIFFERENCE and NON_NEGATIVE_DERIVATIVE return null for decreases.
* ELAPSED counts whole time units, defaulting to nanoseconds. RUNNING_INTEGRAL accumulates trapezoidal area, defaulting to seconds. Supply a positive duration such as '1ms' or '5m' as the second argument for time-based functions.
* CUMULATIVE_SUM accumulates values. MOVING_AVERAGE(field, n) needs n non-null samples. EXPONENTIAL_MOVING_AVERAGE(field, n) starts with the first value and uses a weight of 2/(n+1). Periods range from 1 to 100,000.

MEAN aliases AVG and SPREAD aliases DELTA. Linear fill interpolates missing buckets between numeric neighbors in each series and leaves unbounded ends null. Native SQL keeps its own null and paging rules. Use the [optional InfluxQL client](../tools/influxql/README.md) for InfluxQL syntax, nested aggregates, selectors, time zones and forecasting.
