# BreakTest DB Studio

Studio is an optional browser workspace for [SQL databases and generic datasets](sql.md) and [live and sealed performance runs](#inspect-performance-runs). It uses the BreakTest Studio logo and dark theme. The sun button switches to a light theme.

## Try the demo

Download the separate `btdb-studio-0.7.0-<os>-<arch>.tar.gz` archive for Linux or macOS and extract it. Run `./btdb-studio --demo` from the extracted directory. Studio embeds the local reader and needs no server executable for offline use. The standard database package and container omit Studio.

From the repository root, run

```sh
cargo run --release --locked --features studio --bin btdb-studio -- --demo
```

Open the private link printed in the terminal. The demo builds an isolated sample store in the OS temporary directory, runs a real query and plots the average request latency for three services. Hover over the peak, click a service in the legend to isolate it, then choose **Profile** to see how the engine answered the query. Press Ctrl-C in the terminal to stop Studio.

## Open your data

The examples use the source build. For an extracted archive, replace `./target/release/btdb-studio` with `./btdb-studio`. Choose one connection mode.

```sh
# Inspect a local store after closing its writer
./target/release/btdb-studio --local ./data/sql-demo -d monitoring

# Connect to a running SQL-enabled server using the CLI's environment
./target/release/btdb-studio --url http://127.0.0.1:8099 -d monitoring
```

- **Local** opens an existing store read-only by default. For live data, use the running server so it can include pending rows.
- **Server** uses `BT_DB_URL` or `http://127.0.0.1:8099` when you omit `--url`. As with the CLI, use a private connection or tunnel for plain HTTP. Set `BREAKTEST_DB_ADMIN_TOKEN` to browse the catalog. Studio routes user SQL through the read-only database endpoint even with this credential.
- **Scoped server access** uses `BREAKTEST_DB_DATASET_READ_TOKEN` when the admin variable is unset. Pass `-d` with the authorized database. Studio limits discovery to that database and uses only its SQL endpoint. Storage details and native phase timings require local or admin access.

Studio binds to `127.0.0.1` on an available port. Use `--port 8787` to choose a fixed port. Keep the printed URL private. Its random key authorizes this Studio session, and the page removes it from the address bar after opening. Environment credentials stay in the CLI process.

## Open database

Start `btdb-studio` without connection flags or database environment variables to open the chooser. From a project, local store or demo, choose **Explorer → Open database**. Each new connection opens read-only. Switching closes the current query tabs and clears their history. The original private link still opens the starting source. Replacing a connection from the dialog expires other tabs using that connection.

- **BreakTest project** — choose the project folder, its `results` directory or an individual published run. Selecting `results/<run-id>` opens that run and keeps the others available in Explorer. To start there directly, run `btdb-studio --project ~/jmeter/breaktest-rs/benchmart`.
- **Local database** — choose the store root containing `.datasets` or the published runs directory. **Browse** uses the Mac folder picker or Zenity on Linux. You can also type a path on the computer running Studio. Files stay on that computer.
- **Remote server** — enter an HTTP URL and an admin token, or a scoped read token and its database name. Use a private network or tunnel. Studio sends the token to the selected server and keeps it in memory. It never uses environment credentials for a URL entered in the dialog.

Treat the private link like access to your local stores. Sessions started directly with server credentials stay locked to that server and cannot browse local files.

Project runs appear newest first with their test name, local start time, duration and request count from `run.json`. Hover over the run details to see its ID. Without project metadata, Studio uses a numbered label and asks for a saved summary only when you select a sealed run. The sample span measures the time between the first and last recorded samples. It can be shorter than the full run. Missing statistics remain unavailable.

## Inspect performance runs

Build with `cargo build --release --locked --features studio --bin btdb-studio`. Point the local reader at the **parent directory** containing published runs. Both `<id>/bundle.json` and `<id>/data/bundle.json` are recognized. Use a completed store or offline copy. Leave active writers in control of their data directories.

```sh
./target/release/btdb-studio --local /path/to/results
```

For Platform, connect to the DB service using the admin connection above. The default server and CLI builds include `run-sql`. Custom builds need that feature for local run SQL or to serve the remote run SQL endpoint. Existing servers need an upgrade to support this endpoint. Scoped dataset tokens cannot discover or query runs.

If the store also has generic databases, click **Runs** in Explorer to load the list on demand. Pick a run under **Performance runs** in the database selector. Select **requests_raw** or **transactions**, then run the preview or try this query.

```sql
SELECT sampler_name, COUNT(*) AS requests,
       AVG(response_time) AS avg_ms, MAX(response_time) AS max_ms
FROM requests_raw
WHERE success = true
GROUP BY sampler_name
ORDER BY avg_ms DESC
LIMIT 20;
```

### Run catalog and error details

Choose a table or view to open a preview. The catalog describes supported streams even if a particular run recorded no samples. SQL discovery reads schema definitions without scanning the run. Use `SHOW TABLES` for all relations, `SHOW VIEWS` for derived results and `DESCRIBE requests_error` for column names, types and nullability.

For local CLI access pass the directory **above** the run and its directory name separately. For a live run replace `--local "$root"` with `--url http://127.0.0.1:8099` and set `BREAKTEST_DB_ADMIN_TOKEN`.

```sh
root="$HOME/jmeter/breaktest-rs/my-project/results"
id="replace-with-run-directory-name"
btdb-cli tables --local "$root" --run "$id"
btdb-cli describe requests_error --local "$root" --run "$id"
btdb-cli sql --local "$root" --run "$id" 'SHOW VIEWS'
btdb-cli shell --local "$root" --run "$id"
```

Open **requests_error** and choose **Details** beside a row. The preview omits headers and bodies. Studio requests the selected record using its exact time and ID. Screenshot previews use the same approach with the screenshot hash. Captured payloads may contain sensitive information.

```sql
SELECT time, sampler_name, response_code, response_message, id
FROM requests_error
ORDER BY time DESC
LIMIT 100;

SELECT response_code, COUNT(*) AS failures
FROM requests_raw
WHERE success = false
GROUP BY response_code
ORDER BY failures DESC;

SELECT sampler_name, total_count, total_errors, ROUND(p95, 2) AS p95_ms
FROM final_statistics
ORDER BY p95 DESC;
```

The last query sorts by the stored P95 before rounding it for display. In a raw projection, order by a source column. For a grouped aggregate you can also order by its selected alias.

A failed sample may have no corresponding error record. Count failures in `requests_raw` or use `total_errors` from `final_statistics`. The `requests_error` and `error_groups` counts cover only recorded error details. The writer may store the request body after a blank line in `request_headers`. Response headers and body are `response_headers` and `response_data`. Missing or cleared content cannot be reconstructed.

| Data | SQL relations |
|---|---|
| Request and transaction samples | `requests_raw`, `transactions`, `requests_error`, `request_metadata`, `browser_screenshots` |
| Telemetry | `virtual_users`, `runtime_metrics`, `jvm_samples`, `load_generator_metrics` |
| One-second views | `requests_aggregated_1s`, `requests_reduced`, `transaction_live`, `virtual_users_totals`, `error_groups`, `request_locations`, `transaction_charts`, `sampler_counts` |
| System charts | `jvm_chart`, `hardware_chart`, `runtime_chart_buckets`, `hardware_chart_buckets` |
| Tags | `tags`, `requests_by_tag` grouped by sampler, `transactions_by_tag` grouped by transaction |
| Current run state | `live_window` |
| Sealed summaries | `final_statistics`, `requests_run_aggregated`, `transactions_run_aggregated`, `tests_aggregated`, `pooled_timings`, `summary_bounds`, `run_peaks`, `generator_hardware`, `response_times_by_response_code`, `window_statistics`, `transaction_window_statistics` |

For chart views, `time` is the start of the one-second bucket. Filtering selects complete buckets. Sealed reads process up to 30 seconds per page. For live queries, use a time predicate. Synchronous chart views allow up to one minute and deferred ones up to one hour. The raw sample tables support wider scans subject to the snapshot budget.

For whole-run summaries, tags and current state, `time` is the run origin. A time filter selects the summary row and does not recompute its statistics for that period. Use the sample tables for custom intervals. Explicit native fields ending in `_us` retain the native epoch. Percentiles use separate `p50`, `p75`, `p90`, `p95` and `p99` columns in final statistics and pooled timings. Histograms and hardware statistics are JSON text. The [native API](runs.md) remains available for parameterized drill-downs, alternate tag dimensions, custom bucket widths and coverage information.

### Live snapshots and percentiles

Connect Studio to the **running writer service** with `btdb-studio --url http://127.0.0.1:8099`. **Live** labels identify active runs. Refresh the catalog after a run starts or seals. Each query captures its own snapshot including accepted pending rows. Rerun to see new data. Late samples can change a bucket on the next read. SQL does not poll the writer.

An embedded application can enable the optional `run-sql` feature and call `Embedded::admin` on its existing writable handle. A separate local Studio process can only discover published results. It cannot attach to the memory of an embedded writer. The minimal embedded build still excludes SQL.

For request counts and response-time statistics, use a whole-second range and bucket width to reuse the writer's summaries. This works for live and published runs.

```sql
SELECT time_bucket('5s', time) AS bucket, sampler_name,
       count(*), avg(response_time), max(response_time)
FROM requests_raw
WHERE transaction_name = 'visit'
GROUP BY bucket, sampler_name
ORDER BY bucket
```

The fast path supports `COUNT(*)`, plus `COUNT`, `SUM`, `AVG`, `MIN` and `MAX` of `response_time`. You can group by one sampler or transaction column and filter either label with equality or `IN`. Bounds and bucket offsets must also fall on whole seconds. Averages use total duration divided by the number of non-null durations. The SQL result plan reports `source: aggregate_state` when it consumed summaries. In that case `scanned_rows` counts accepted partials and `matched_rows` counts represented requests.

Subsecond windows, other predicates and percentiles use raw requests. The stored histogram only covers successful requests and cannot answer an all-request percentile. A query combining a percentile with scalar measures computes them together in one pass.

Choose **P50**, **P90**, **P95** or **P99** in Build query, or compare several percentiles in the same scan.

```sql
SELECT time_bucket('5s', time) AS bucket, sampler_name,
       COUNT(*) AS requests,
       PERCENTILE(response_time, 0.50) AS p50_ms,
       PERCENTILE(response_time, 0.95) AS p95_ms,
       PERCENTILE(response_time, 0.99) AS p99_ms
FROM requests_raw
WHERE success = true
GROUP BY bucket, sampler_name
ORDER BY bucket;
```

Buckets start at fixed intervals from the Unix epoch. Use the optional third argument for an offset, for example `time_bucket('1m', time, '15s')`. Group by the bucket alias or its select position. Empty buckets are omitted. Percentiles use linear interpolation over non-null integers, with fractions from 0 to 1. `PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY response_time)` is also supported. Each measured column has one exact histogram per group, shared across percentiles.

SQL returns Unix microseconds (`timestamp_us`) for Studio charts and time controls. The native JSON run API keeps microseconds since 2000. Durations remain milliseconds. Averages include every matching non-null duration. Add `WHERE success = true` for success-only timings.

Run SQL is always read-only. It supports projected columns, SQL predicates, a time bucket plus one grouping column, COUNT, SUM, MIN, MAX, AVG, ordering by one column or selected alias, LIMIT, EXPLAIN and text suggestions. Use **Profile** to see the physical projection, time bounds, pushed filters and row counts. Use LIMIT for raw previews. The maximum is 10,000 rows, 32 selected columns and 10,000 groups, subject to memory budgets. An ordered preview may still scan the full time range. Only retained raw rows are visible. Saved summaries can remain available after clearing raw data.

Raw SQL budgets up to 8 MiB for a live snapshot and 8 MiB for group state including histogram buffers. These are accounting limits, not process RSS limits. Narrow the time range or wait for a checkpoint if the snapshot exceeds its budget. Reduce the number of groups or widen buckets for a grouping error. If the **By sampler** preset returns `413 narrow run percentile range`, select a shorter interval within the recorded run or filter to one sampler. A smaller output `LIMIT` cannot shrink the histograms. For saved whole-run P95, use the [final statistics example](#run-catalog-and-error-details).

The administrator endpoint `POST /runs/active` lists resident unsealed runs. The existing `/runs/list` continues to return published runs. The optional administrator query route is `POST /runs/{id}/sql` with a body such as `{"sql":"SELECT COUNT(*) FROM requests_raw"}`. The [native API](runs.md) remains available for live runs, coverage, histograms and final statistics. No data migration is required.

## Create and import in Explorer

Start Studio with `--write` for an offline local store or an administrator connection. Demo sessions and scoped read tokens stay read-only. For a new store, create an empty directory first.

```sh
mkdir -p ./data/playground
./target/release/btdb-studio --local ./data/playground --write
```

- Choose **+ Database** and give it a name. Select it from the database list if you already have queries open. Names use 1–64 lowercase letters, digits or underscores.
- Choose **+ Table** in a SQL-created database. Set the required `time` column’s unit and add typed data columns. Clear **Nullable** to require a value. Existing generic dataset profiles have a fixed schema.
- Choose **Import CSV**. Check **Destination** before importing. Append to an existing table with matching headers or choose **New table** to infer data types from up to 512 records. Include a `time` column with integer ticks in the table’s unit or RFC 3339 timestamps with an offset. Try [temperatures.csv](../examples/temperatures.csv).
- Imports commit in batches of up to 4,096 rows. Earlier batches and any newly created table remain after a failure. Check the acknowledged count before retrying. Offline imports flush acknowledged data at the end so a read-only session can see it. See [CSV formats and limits](csv-python.md).
- **Export CSV** in Explorer downloads the entire selected table in storage order, even in read-only mode. The results toolbar downloads only the current query result. File transfers stream through Studio. Browsers without a file save picker buffer the download as a blob.

## Explore and query

1. Choose a database. Press `/` to filter tables. Select a table to preview its latest 100 rows and inspect the fields. Field names and types are informational. Selecting their text leaves the query unchanged.
2. Enter one [supported statement](sql.md#sql-subset) and press **Ctrl+Enter** or **⌘+Enter**. Try `SHOW TABLES`, `DESCRIBE cpu`, `SELECT` or `EXPLAIN SELECT`. The SQL editor always uses a read-only connection.
3. Switch between **Table** and **Chart**. Click a column heading to sort, or choose line or bar, axes and an optional grouping column. Charts show up to six series. Click a legend entry to show only that group.
4. Use **+** for another tab or the history button to reopen a query. Up to eight tabs and the last 30 distinct successful queries live in the page. Switching databases or reloading clears them.

With time on the X axis, drag horizontally across the plot to zoom into the highlighted range. Drag again to zoom further, or press Escape during a drag to cancel. **Double-click the plot to reset zoom and show all groups.** Choose **Zoom out** to undo one drag at a time. Use **Reset zoom** to return to the full range while keeping an isolated group, or **Show all** to keep the current time range. Zoom uses the loaded rows and leaves the SQL, table and CSV export unchanged.

Choose **Local**, **UTC** or **Raw** below a table or time chart. Local uses the browser's time zone by default. Chart tooltips include the UTC offset at the sample time. Raw shows the original ticks in the table's unit (s, ms, us or ns). Hover over a formatted table timestamp to see its raw value. The choice applies across query tabs, table timestamps, chart time axes and tooltips in this browser session. Switching formats keeps your current page, sort order and chart selection. CSV downloads always use the original ticks.

The latest 100 rows preview uses the time index on continuous datasets. Once it finds 100 rows, it skips blocks that cannot contain newer readings. Overlapping blocks and selective filters can still require a longer scan.

Use a time filter and `LIMIT` for exploratory reads. Studio sends at most 10,000 rows to the page, renders tables 100 rows at a time and rejects responses above 16 MiB. These display limits apply after query execution. CSV download includes the retained rows in query order. For all rows in a table, use **Export CSV** in Explorer or [CLI export](csv-python.md).

## Filter from the results table

Right-click a value and choose **Filter by measurement = 'Temperature'**, for example. Studio adds the condition to the current SQL and runs it in the same tab. Existing filters are grouped and combined with `AND`. Sorting, grouping and limits stay in place. Press Escape to cancel.

The menu uses the underlying column and value, including exact timestamp ticks. A null value adds `IS NULL`. This works for direct columns of a single table, including aliases. Computed values and joins are excluded. If your browser intercepts right-click, use **Option-click** on macOS or **Alt-click** elsewhere. With pending edits on the same table, **Add to edited SQL** inserts the filter and leaves execution to you.

## Edit a filter in SQL

Type a comparison in the `WHERE` clause of a single-table SELECT, or click inside an existing value.

- After `time >=`, choose a date, time and time zone. **Insert time** writes the quoted UTC timestamp at the cursor. The picker can also read existing ISO timestamps and raw ticks, keeping fractional seconds.
- After `name =` or `measurement !=`, type part of a value to narrow the suggestions. Select one with a click or use the arrow keys and Enter. Studio quotes the value and escapes apostrophes. Escape dismisses the helper.

Text suggestions cover **all distinct non-null values in the table**, independent of the current time range, filters and limit. Click an existing quoted value to browse alternatives or type to search by substring. **Next values** opens another page. Search covers every page. An empty string appears as **(empty string)** and inserts `''`.

Studio uses the read-only [SHOW VALUES](sql.md#catalog-values) command. The first lookup can take longer while the database builds block dictionaries. The editor and builder share a one-minute cache of up to 16 lookup pages. Refresh the catalog to see newly written values immediately. Neither helper executes your draft SQL. Remote connections need a server with SHOW VALUES support.

## Pick a time range

Open the calendar or **Build query**, then change **Custom dates** to a preset such as **Last 5 minutes**, **Last 1 hour**, **Last 24 hours** or **Last 7 days**. The SQL preview shows a [rolling window](sql.md#query-a-rolling-time-window) such as `time >= NOW() - INTERVAL '7 days' AND time <= NOW()`. Each run uses the database clock. Reopen the calendar to replace the preset or select **Clear** to remove it. Historical archives may need a longer window or custom dates.

To query the period you zoomed into, choose **Query range** beside **Reset zoom**. Review the dates and SQL, then select **Apply & run** to refresh the chart, table and CSV data. **Apply range** updates just the editor. The picker replaces its previous bounds and keeps other filters, sorting and limits. Run any pending SQL edits first so the chart matches the editor.

The chart includes both edges. The picker advances **Until** by one tick to keep the last selected instant, preserving up to nine fractional digits. Local charts use local dates unless a clock change makes a time ambiguous. In that case, and for Raw or UTC charts, the picker uses UTC. Double-clicking the refreshed chart resets its view within the new result. Clear the calendar bounds and rerun to remove the time filter.

Use the calendar button beside **Build query** to add time bounds to a single-table SELECT. Pick **Local** or **UTC**, then set **From**, **Until** or both. Use the calendar icon to browse months and years or choose **Today**. The clock icon opens hour, minute and second selectors. You can also type directly into either field. Times start at midnight. The preview shows the equivalent UTC timestamps. **Apply range** updates the editor without running the query. Existing conditions still apply. To change or clear the picker bounds, reopen the calendar before making other edits to the SQL.

The same controls are available in **Build query**. The start is included and the end is excluded. For a full local day, choose midnight on that date and midnight the following day. If a local time is skipped or occurs twice during a daylight-saving transition, choose UTC to specify the instant.

For manual SQL, use single quotes around ISO timestamps with a UTC offset or `Z`. A date alone means midnight UTC. For example, this query covers July 26 in Amsterdam during summer time.

```sql
SELECT time, value FROM readings
WHERE time >= '2026-07-26T00:00:00+02:00'
  AND time < '2026-07-27T00:00:00+02:00'
ORDER BY time;
```

## Build a query

Choose **Build query** to edit the active single-table SELECT. Studio reads the table, simple comparisons, ISO time bounds and limit from the editor. It keeps custom projections, grouping and complex conditions such as `IN` or `OR` in the SQL preview. Edit those parts directly in SQL. **Apply to editor** updates the current tab. **Open in new tab** keeps a separate copy. For statements the builder cannot import, such as joins or queries with comments, only the new-tab option is available.

To start fresh, open a blank tab and choose a table in Explorer. Keep **Rows** to inspect individual observations or choose a measure and an interval to group by time. **Add filter** lists columns and their supported operators. Multiple filters use AND. Enter text without quotes. Studio adds single quotes and escapes apostrophes in the SQL preview.

Focus a text filter or click **Distinct values** to browse the same table-wide suggestions as the editor. For numeric and timestamp filters, **Sample values** keeps the recent 1,000-row sample.

For example, to exclude a measurement, choose `measurement`, choose `!=`, and enter `Instant`. Set **Limit** to 1,000 and choose **Open in new tab**. Review the SQL and press **Run query**.

```sql
SELECT *
FROM "readings"
WHERE "measurement" != 'Instant'
ORDER BY time DESC
LIMIT 1000;
```

### Group and compare

Select **requests_raw** and choose **Build query → By sampler**. Studio selects request count, average and P95 for response time, grouped by sampler and ranked by P95 with two decimal places. Choose **By transaction** for a transaction breakdown. On datasets, shortcuts appear for common fields such as host or measurement.

Choose a primary measure under **Show** and toggle additional measures on the same numeric column. Count includes all matching rows. Use **Group by** for a dimension and **Time buckets** for a trend. Either can be omitted. Omitting both gives a single summary. Set **Sort by**, **Direction** and **Limit** to rank groups. Select **Full precision** to leave values unrounded. Inspect the preview before applying. For a custom SELECT, **Replace with aggregation** keeps compatible filters and replaces the projection, grouping and sort in the preview.

See the [shared function reference](sql-function-audit.md) for formulas, supported syntax and bounds. A remote server must support the generated SQL.

Reopening the builder restores its previous choices if the SQL is unchanged. After manual edits Studio reads the current SQL again. For subsecond boundaries, use a `time` filter with an ISO timestamp or integer ticks in the column's unit.

## Profile a SELECT

Press **Ctrl+Shift+Enter** or **⌘+Shift+Enter**. Studio asks for `EXPLAIN` and performs a separate measured read. Request time includes the connection to the database and excludes the initial explain step and browser rendering. With concurrent writes, the profile can observe newer data than an earlier result.

For aggregates with native access, Studio sends the explained request with profiling enabled. Compare raw and summary block counts, replayed buckets and engine phase timings. Summary timings overlap the read phase. SQL projection is outside this native measurement. Raw reads, scoped connections and SQL scans such as exact percentiles and joins show the translated plan and SQL request time. See [time-series SQL examples](sql.md#time-series-analysis).

When a native aggregate excludes blocks using a text condition, the profile
shows **Skipped by text filter** alongside **Raw blocks**. For example, run
`SELECT AVG(value) FROM readings WHERE name = 'PV-Sum'`, then profile it.
The first run can build [block dictionaries](datasets.md#block-encoding)
that later reads reuse.

## Resource use

The default build excludes the Studio command, assets and listener. Even with the feature enabled, `serve` never starts Studio. The separate process embeds plain HTML, CSS, JavaScript and SVG, with no frontend build, CDN or external fonts. It reads catalog metadata on opening and refresh, with no background polling. Only the demo runs a data query on page load. Closing the page stops browser activity. Ctrl-C stops the listener.

### Local performance check

We ran [the loopback benchmark](../tools/sql_bench.py) 20 times per release binary, alternating which build ran first in each pair. Each run checked JSON and SQL answers over 100,000 rows, with 20 warmups and 200 measured requests per interface. Values below are medians across the 20 runs on one development Mac.

| Server measurement | Before Phase 4 | Default build |
| --- | ---: | ---: |
| Idle resident memory | 2.72 MiB | 2.75 MiB |
| JSON median | 286.1 µs | 291.8 µs |
| SQL median | 291.4 µs | 296.0 µs |
| JSON p95 | 393.5 µs | 379.1 µs |
| SQL p95 | 387.0 µs | 411.8 µs |

The default binary grew by 80 bytes. Median latency rose about 2% for JSON and 1.6% for SQL. SQL p95 rose 6.4%, while JSON p95 fell 3.7%. Individual SQL p95 measurements ranged from 309 to 542 µs before and 306 to 567 µs after. The runs do not isolate the cause of these differences. This short test does not establish a performance guarantee or measure concurrent ingest, peak memory or the cost of active Studio queries. Run `python3 tools/sql_bench.py target/release/breaktest-db` to check a local build.
