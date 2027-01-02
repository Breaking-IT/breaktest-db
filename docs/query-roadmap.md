# Query and tooling roadmap

The shell, HTTP query path and optional Studio share the same SQL engine for generic datasets. See the [SQL guide](sql.md) for supported syntax, storage and limits. Additional monitoring integrations and Arrow IPC remain open for evaluation.

| Phase | Scope | Status |
| --- | --- | --- |
| 1. Catalog and CLI | Discover existing datasets, create databases and tables, inspect schemas, open local stores and connect over HTTP | First implementation |
| 2. SQL | Single-table queries, time windows, grouping, native rollups, INSERT, EXPLAIN and interactive shell | First implementation |
| 3. Onboarding | [CSV import and export, schema inference, Python client, shell completion and history, sample data](csv-python.md) | First implementation |
| 4. [BreakTest DB Studio](studio.md) | Optional browser application with read-only SQL, distinct text suggestions, charts, CSV export and query profiles. Opt in to database and table creation and CSV import with `--write` | First implementation |
| 5. [Query language](sql.md#time-series-analysis) | Typed predicates, arithmetic, exact percentiles, gap filling, window functions, time joins and nullable column additions | First implementation |
| 6. [Interoperability](interop.md) | Optional PostgreSQL v3 gateway, driver metadata and prepared statements, local and remote Parquet export, JavaScript and TypeScript client | First implementation |

Keep the JSON contract and minimal embedded build covered by tests. Compare native and SQL outputs over live and persisted data. Measure read latency, ingestion throughput, binary size and working memory on both desktop and constrained hardware before expanding the default build. Keep Studio optional and use the existing Grafana integration for dashboards.

See the [InfluxQL and InfluxDB 3 SQL comparison](influx-query-comparison.md) for the [native ordered functions](sql.md#ordered-functions), the [optional InfluxQL client](../tools/influxql/README.md), reference test results and remaining compatibility gaps.
