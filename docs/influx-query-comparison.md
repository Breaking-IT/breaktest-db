# Time-series query coverage

This compares documented capabilities with the [BreakTest dataset SQL dialect](sql.md#sql-subset).
The [reference test](../tools/influxql/README.md#repeat-the-comparison) compares result series. The scope is InfluxDB 1.8
[InfluxQL](https://docs.influxdata.com/influxdb/v1/query_language/explore-data/)
and [InfluxDB 3 Core SQL](https://docs.influxdata.com/influxdb3/core/reference/sql/).
InfluxDB 1.8 also packages [Flux](https://docs.influxdata.com/influxdb/v1/flux/installation/),
disabled by default. Flux scripts and Enterprise features are outside this comparison.
Platform and embedded run queries still have their own schema and API.

## What already works

Dataset SQL has relative and ISO time bounds, regex and membership tests,
arithmetic, grouped aggregates, HAVING, exact percentiles, time buckets,
gap filling, LAG and LEAD, rolling AVG and SUM, and a two-table time join.
It also supports [sample and population statistics, median and timestamps of extrema](sql.md#statistics-and-timestamps-of-extrema). [Exact percentiles](sql.md#find-the-busiest-hosts)
retain up to one million non-null samples across fields and groups.

## InfluxQL implementation status

| Area | Native Rust | [Optional InfluxQL client](../tools/influxql/README.md) |
| --- | --- | --- |
| Statistics and counters | Numeric statistics, timestamped extrema, [ordered transforms](sql.md#ordered-functions) and reset-aware increase | 1.8.10 selectors, mode, integral and transforms |
| Grouping | Signed offsets, linear interpolation, series paging in SQL, origin and fill in JSON | GROUP BY time and tags, fill, SLIMIT, SOFFSET, named zones |
| Expressions | Arithmetic, windows and a time join | InfluxQL math, subqueries, regular expressions and forecasting |
| Catalog | SHOW TABLES, DESCRIBE, SHOW VALUES | Measurement, field, series and tag discovery |
| Derived data | Configured rollups | Opt-in SELECT INTO and foreground fixed-interval continuous queries |

The client uses the [1.8.10 engine](https://github.com/influxdata/influxdb/tree/v1.8.10/query) with a BreakTest storage adapter. Its [limits](../tools/influxql/README.md#execution) apply even to valid InfluxQL. All 117 deterministic queries in the comparison matched a standalone InfluxDB 1.8.10 server. Full server compatibility remains open, including the rest of the HTTP protocol, retention policies, duplicate-point merging, persistent continuous queries and resampling.

See the [local Grafana replay and performance results](influxql-benchmark.md).

## Gaps against InfluxDB 3 Core SQL

* [SQL composition](https://docs.influxdata.com/influxdb3/core/reference/sql/)
  includes WITH, subqueries, UNION ALL, CASE and broader joins. BreakTest
  allows a single inner or left join with equal timestamps and optional
  additional equality keys. Native SQL cannot yet take a percentile of
  per-minute averages in one statement.
* [Time functions](https://docs.influxdata.com/influxdb3/core/reference/sql/functions/time-and-date/)
  and [gap filling](https://docs.influxdata.com/influxdb3/core/query-data/sql/fill-gaps/)
  provide local wall-clock bucketing. Changing
  Studio's display zone does not change the boundaries of a SQL day.
* [Selectors, windows and approximate aggregates](https://docs.influxdata.com/influxdb3/core/reference/sql/)
  support ranking within partitions and estimating percentiles. For a
  numeric maximum and its timestamp in BreakTest use MAX(value) and
  MAX_TIME(value).

## Remaining work

Extend native aggregate pushdown and streamed reads for large InfluxQL workloads. Extend differential tests to larger series sets and duplicate timestamps. Native SQL still needs derived tables, WITH and UNION ALL for broader SQL composition.
