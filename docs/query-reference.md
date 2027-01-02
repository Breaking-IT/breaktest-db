# Query reference for 0.7.0

[Native SQL functions and InfluxDB 1.8 differences](sql-function-audit.md)

## Choose an interface

| Task | Entry point | Details |
| --- | --- | --- |
| Explore interactively | `btdb-cli shell --url http://127.0.0.1:8099` or `btdb-studio --demo` | [Shell](sql.md), [Studio](studio.md) |
| Use an offline directory | `btdb-cli shell --local PATH` or `btdb-studio --local PATH` | Stop the writer first. Use HTTP while it owns the store. |
| Script SQL | `btdb-cli query -d lab 'SHOW TABLES' --json` | `sql` and `query` are aliases. [CLI options](sql.md#connect-to-a-server) |
| Execute SQL over HTTP | `POST /sql` with `{"database":"lab","sql":"SHOW TABLES"}` | Admin token. [Read-only scope](sql.md#http-and-embedded-access) uses `POST /datasets/lab/sql` without the database property. |
| Fetch typed samples and aggregates | `POST` to a table or dataset route below | [Native JSON](queries.md), [schema and rollups](datasets.md) |
| Inspect performance runs | `btdb-cli sql --run ID`, `POST /runs/{id}/query` or Studio **Runs** | [Run API](runs.md), [run tables and views](studio.md#run-catalog-and-error-details). For SQL use `POST /runs/{id}/sql` with admin access. Default builds include `run-sql`. |
| Read operational metrics | `/host-metrics/query` or `/monitoring/{customer}/records` | [Monitoring history](queries.md#monitoring-history), [API](api.md) |
| Embed in an application | [Rust](embedded.md), [Python](csv-python.md), [JavaScript](interop.md#javascript-over-http) | In-process Rust or HTTP clients |
| Connect a dashboard or driver | [Grafana](../grafana/breaktest-datasource/README.md), [PostgreSQL wire subset](interop.md#connect-a-postgresql-driver), [InfluxQL](../tools/influxql/README.md) | Check supported statements and authentication before switching clients. |
| Transfer data | [CSV](csv-python.md), [Parquet](interop.md#export-a-table-to-parquet), [InfluxDB 1.8 copy](influx-18-migration.md) | Parquet requires `parquet-export`. |

## One table, two ways to query it

Use the [installation example](install.md#verify-sql-and-json) with the three rows in `lab.cpu`. Numeric timestamps here are Unix milliseconds. The interval includes 0 and excludes 2000.

```sql
SELECT TIME_BUCKET('1s', time) AS bucket, AVG(usage), P95(usage)
FROM cpu WHERE time >= 0 AND time < 2000
GROUP BY bucket ORDER BY bucket;
```

| Bucket | Average | P95 |
| ---: | ---: | ---: |
| 0 | 56 | 65.9 |
| 1000 | 32 | 32 |

To get just the averages over HTTP, use the [admin helper](install.md#check-readiness).

```sh
admin datasets/lab/tables/cpu/aggregate '{
  "table":"cpu","start":0,"end":2000,"interval":1000,
  "aggregates":[["avg","usage"]]
}'
```

Expect `{"columns":["time","avg_usage"],"rows":[[0,56.0],[1000,32.0]]}`. SQL-created tables use `/datasets/{database}/tables/{table}/{operation}`. Existing JSON datasets keep `/datasets/{id}/{operation}`. Both include `table` in the body. See [catalog layout](sql.md#catalog-and-compatibility).

**Choose the matching percentile form.** SQL `P95(usage)` interpolates between 45 and 67 to give 65.9. For `lab.cpu` the JSON form is `["percentile","usage",0.95]` and also returns 65.9. The legacy JSON dataset route supports nearest rank using `["p95","usage"]` or `["percentile","usage",95]`, which would return 67 on those inputs. The SQL-created table route rejects the shorthand and integer percentage. Never average per-bucket percentiles to estimate a whole-run percentile.

## Dataset SQL functions

Use single quotes for text values and double quotes for identifiers. For example, `WHERE "measurement" != 'Instant'`. A value such as `"Instant"` names a column. Use `IS NULL` for missing values. Run SQL and InfluxQL have their own supported subsets.

| Need | Syntax and meaning |
| --- | --- |
| Discover | `SHOW DATABASES`, `USE lab`, `SHOW TABLES`, `DESCRIBE cpu`, `SHOW VALUES host FROM cpu`. [Value search and paging](sql.md#catalog-values) |
| Write or evolve a schema | `CREATE DATABASE`, `CREATE TABLE`, `INSERT INTO … VALUES`, [`ALTER TABLE … ADD COLUMN`](sql.md#add-a-nullable-column). Repeating an insert can duplicate rows. |
| Time | `NOW()` is fixed per statement. Use `time >= NOW() - 5 days AND time < NOW()` or [ISO timestamps](sql.md#query-a-rolling-time-window). Use matching table ticks for numeric bounds. |
| Filter | `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `IS NULL`, `NOT`, `AND`, `OR`. [Text patterns](sql.md#text-patterns) include `LIKE`, `ILIKE`, `REGEXP`, `~` and `REGEXP_LIKE(host, '^pi')`. |
| Count | `COUNT(*)` includes every row. `COUNT(x)` excludes nulls. Use `SELECT DISTINCT` or `COUNT(DISTINCT x)` for distinct values. |
| Reduce | `SUM`, `AVG` (alias `MEAN`), `MIN`, `MAX`. Use `MIN(time)` and `MAX(time)` for range bounds. Arithmetic supports `+ - * /` and parentheses. |
| Locate a value | `FIRST`, `LAST`, `FIRST_TIME`, `LAST_TIME` skip nulls. `MIN_TIME` and `MAX_TIME` give the earliest timestamp at the numeric extreme. |
| Distribution | `MEDIAN`, `P50`, `P90`, `P95`, `P99`, `PERCENTILE(x,f)`, `QUANTILE(x,f)`, `PERCENTILE_CONT(f) WITHIN GROUP (ORDER BY x)`. Use `0 <= f <= 1`. |
| Variation | `VARIANCE` / `VAR_SAMP` and `STDDEV` / `STDDEV_SAMP` use n−1. `VAR_POP` and `STDDEV_POP` use n. [Statistical details](sql.md#statistics-and-timestamps-of-extrema) |
| Range and rate | `DELTA` / `SPREAD` is max minus min. `RATE` scales the range by time. For a resetting counter use `INCREASE` or the native measures below. |
| Group time | `TIME_BUCKET('1h', time)` or `TIME_BUCKET_GAPFILL`. Group by bucket alias and dimensions. [Fill](sql.md#fill-missing-intervals) with `PREVIOUS`, `LINEAR`, `NULL` or a constant. |
| Compare rows | `ROW_NUMBER`, `LAG`, `LEAD`, rolling `AVG` and `SUM` with [OVER](sql.md#compare-consecutive-samples). Partition by the complete series key. |
| Ordered changes | `DIFFERENCE`, `NON_NEGATIVE_DIFFERENCE`, `DERIVATIVE`, `NON_NEGATIVE_DERIVATIVE`, `INCREASE`, `ELAPSED`, `RUNNING_INTEGRAL`. [Units and reset behavior](sql.md#ordered-functions) |
| Smooth or accumulate | `CUMULATIVE_SUM`, `MOVING_AVERAGE(x,n)`, `EXPONENTIAL_MOVING_AVERAGE(x,n)`. State follows sample time before output sorting. |
| Combine or rank | [INNER and LEFT time joins](sql.md#match-samples-by-time), `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT` / `OFFSET` and `SLIMIT` / `SOFFSET`. [Limits](sql.md#sql-subset) |
| Inspect execution | Prefix a query with `EXPLAIN SELECT` for a plan. [Studio Profile](studio.md#profile-a-select) executes the query. |

## Native JSON operations

The full legacy operation set below applies to datasets created via JSON. Existing requests use population `variance` and `stddev`, sample `variance_sample` and `stddev_sample` and nearest-rank `median`. SQL-created tables and extended analytical queries use SQL statistics conventions. To request an explicit population statistic there use `var_pop` or `stddev_pop`. To request a sample use `var_samp` or `stddev_samp`. See [catalog compatibility](sql.md#catalog-and-compatibility).

| Operation | When to use it |
| --- | --- |
| `query` | [Raw filters and paging](queries.md#filter-and-page-raw-rows), [latest row per key](queries.md#read-the-latest-row-per-key), [latest non-null value](queries.md#find-the-latest-non-null-observation) and stored intervals |
| `aggregate` | [Measures](queries.md#choose-measures) include `count`, `sum`, `avg`, `min`, `max`, `first`, `last`, `delta` and `rate`. Use `group_by` for dimensions and `interval` in table ticks. |
| Counters and statistics | [Percentiles, standard deviation and resets](queries.md#percentiles-and-reset-aware-counters). `counter_delta` is last minus first. `increase` accounts for resets and `counter_rate` expresses changes per second. |
| Derived series | [Calculate, fill and compare](queries.md#calculate-fill-and-compare), [conditional measures and chart budgets](queries.md#conditional-measurements-and-chart-budgets), [ordered transforms](datasets.md#ordered-transforms-and-interpolated-aggregates) |
| Planning | [Check the plan](queries.md#check-the-query-plan) and [rollup eligibility](datasets.md#automatic-rollup-selection) before assuming a query reads raw samples. |

For legacy JSON filters, `["host","in",["pi","pc"]]` tests membership and `not_in` excludes matching values. Use typed literals for numeric fields. The existing dataset API accepts 1–65,536 list entries. The SQL `IN` limit is 256. Avoid sending large repeated lists when a smaller predicate describes the same data.

For a performance test, use its [run time and coverage contract](runs.md). Run timestamps and units can differ from dataset Unix ticks. Use the dedicated run endpoints for final histograms, errors and comparisons.
