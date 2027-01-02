# BreakTest DB documentation

BreakTest DB stores performance test results and time series on disk. Run it as an HTTP service for several clients or open a directory from Rust. Both use the same storage engine.

[Group requests and transactions by tag](run-tags.md) or [use tags on continuous datasets](dataset-tags.md).

## Get started

1. [Install BreakTest DB](install.md) from a [release package](releases.md), [Docker Hub](docker.md#run-directly-from-docker-hub) or Cargo and check that it accepts requests.
2. [Create your first dataset](first-dataset.md) and read back four checkout timings.
3. [Query the dataset](queries.md) to find which route slowed down, count failures and check whether a chart uses stored summaries.

- [Find slow requests](queries.md#filter-and-page-raw-rows) with filters, sorting and pagination.
- [Calculate percentiles and counter rates](queries.md#percentiles-and-reset-aware-counters) and [compare time windows](queries.md#calculate-fill-and-compare).
- [Connect Grafana](../grafana/breaktest-datasource/README.md) to chart dataset metrics or explore individual samples.
- [Choose a query method and look up functions](query-reference.md).
- [Migrate InfluxDB 1.8 and validate Grafana](influx-18-migration.md).
- [Read the 0.7.0 release and rollback notes](release-notes/0.7.0.md).
- [Compare historical queries, CPU, memory, ingestion and storage](benchmarks/release-070-results.md).
- [Review the 0.6.1 changes](releases.md#changes-in-061) before upgrading.

For a standalone server, [configure global defaults and per-database overrides](configuration.md).

For a Rust application, [embed the database](embedded.md) and run the same queries without a server.

## Work with BreakTest results

A **run** collects requests, errors, transactions and virtual users from one test. BreakTest supplies the schema. You can chart results while the test runs and calculate final percentiles once the controller seals it.

- [Read a run](runs.md) to inspect slow requests, chart throughput and calculate P95 using a sample with 100 requests.
- [Compare two runs](runs.md#compare-two-runs) after excluding warm-up and cooldown.
- [Benchmark a 24-hour endurance run](endurance.md) and see how live checkpoints and chart summaries work.
- [Connect a load generator](api.md#performance-runs) to a standalone service and finalize a run.

## Choose where to store data

| I want to… | Use |
| --- | --- |
| Keep a portable performance test result | A [native run](runs.md) |
| Define my own columns for a finite import | A [bounded dataset](datasets.md#generic-datasets) and seal it after the last append |
| Keep collecting sensor readings or application events | A [continuous dataset](continuous-storage.md) |
| Monitor generators or containers | [Host metrics](queries.md#monitoring-history) |
| Track queue depth by queue name | A [custom gauge](api.md#runtime-monitoring-schemas) |
| Compare scheduled checks for a customer | [Synthetic monitoring](queries.md#monitoring-history) |

## Reference

- [HTTP and embedded API](api.md) · [Field types](datasets.md#field-types) · [Rollup selection](datasets.md#automatic-rollup-selection)
- [InfluxDB routing and credentials](influx-routes.md) · [Home Assistant writes](home-assistant.md) · [Query sensors and migration](ha-influx.md) · [UniFi Poller](unifi-influx.md)
- [Export InfluxDB 1.x history](influx-export.md) · [Inspect and import line protocol](influx-import.md)
- [Docker Compose and InfluxDB writes](docker.md#choose-an-image) · [Delete selected data and repair rollups](selective-delete.md)
- [Operations, backups and compatibility](operations.md) · [Continuous storage](continuous-storage.md)
- [Architecture and proposed changes](architecture.md) · [Schema benchmarks](schema-benchmark.md) · [Optional BreakTest workload performance](optional-breaktest-performance.md) · [Error storage study](error-storage-study.md)
