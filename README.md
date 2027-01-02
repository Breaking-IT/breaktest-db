# BreakTest DB

BreakTest DB is an embedded and standalone time-series database for application-defined data. The optional BreakTest workload adds performance tests and monitoring. The HTTP service and in-process Rust library share a storage engine. No external database is required.

Use `btdb` for the server, `btdb-cli` for SQL and administration, and `btdb-studio` for the optional browser UI.

Version 0.7.0 adds [SQL and the CLI](docs/sql.md), [CSV and Python](docs/csv-python.md), [driver integrations](docs/interop.md) and [DB Studio](docs/studio.md). Run `cargo run --locked --features studio --bin btdb-studio -- --demo` for an isolated demo. See the [0.7.0 release notes](docs/release-notes/0.7.0.md), [InfluxDB 1.8 migration guide](docs/influx-18-migration.md), [query and function reference](docs/query-reference.md) and [benchmark results](docs/benchmarks/release-070-results.md).

**[Documentation](docs/README.md)** · [Install](docs/install.md) · [Server configuration](docs/configuration.md) · [Your first dataset](docs/first-dataset.md) · [Query methods](docs/queries.md) · [Grafana](grafana/breaktest-datasource/README.md) · [BreakTest runs](docs/runs.md) · [Embed in Rust](docs/embedded.md)

## Choose a workload

| Workload | What the database stores and reads |
| --- | --- |
| [Generic datasets](docs/datasets.md#field-types) | Bounded and continuous time series with typed fields, including IoT states, UUIDv7 events and JSON. Each column block uses the smallest of several compressed encodings. [Server-side aggregation](docs/datasets.md#ad-hoc-server-side-aggregation) supports arbitrary fixed intervals across multiple fields. |
| Performance tests | Raw request timings, errors, transactions, virtual users, runtime metrics and screenshots. One-second aggregates, success histograms, live queries and portable sealed results. |
| Host monitoring | Generator and container metrics partitioned by UTC day. Hourly summaries accelerate longer queries, with raw samples for partial hours. |
| Synthetic monitoring | Per-customer executions, requests, errors, custom metrics and screenshots. Immutable segments, hourly rollups, trends and retention operations. |

## Run with datasets only

With the standard binary, add `--generic` to serve application-defined datasets without starting the BreakTest workload. Set `BREAKTEST_DB_ADMIN_TOKEN` as in the quick start.

```sh
btdb serve ./data/tutorial 127.0.0.1:8099 --generic
```

[Copy and verify InfluxDB 1.x or 2.x data](docs/influx-compatibility.md) and connect clients using line protocol, InfluxQL or Flux. See the [supported query subset](docs/influx-compatibility.md#query-coverage), [Home Assistant cutover](docs/ha-influx.md), [writer routes](docs/influx-routes.md) and [UniFi Poller](docs/unifi-influx.md). The [offline export](docs/influx-export.md) and [import tools](docs/influx-import.md) remain available.

For a [configured server](docs/configuration.md), use `btdb serve --config FILE --generic`. This mode keeps dataset queries, tags, rollups, configured Influx writes and operational endpoints. It skips run recovery, checkpoint workers, sealed readers and run-directory cleanup. Run, profile creation, host and synthetic monitoring routes are unavailable. Existing dataset files work in either mode. Stop the previous writer before switching.

To compile a dataset-only server, use `cargo build --locked --release --no-default-features --features server,generic`. Its ordinary `serve` command starts in generic mode. This build omits the BreakTest catalog, run engine and monitoring commands, including the monitoring backup command. The standard build keeps those features for existing installations. To back up generic datasets, stop the writer and use the standard binary with `backup ROOT --offline-include-host-metrics`.

For an embedded application, use [Database::open](docs/embedded.md#choose-an-embedded-api).

## Quick start

These commands target 0.7.0. Before publication, [build the checked-out revision](docs/install.md#build-with-cargo) or [build a development image](docs/install.md#build-a-development-image).

The BreakTest CLI uses embedded storage by default. Start a standalone server if you want to share a database or query it over HTTP. Choose one of the following options.

### Docker Hub

Run the [standalone image](https://hub.docker.com/r/breakingit/breaktest-db-standalone) on Linux AMD64 or ARM64 without a source checkout. Save the admin token and keep this shell open.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
docker pull breakingit/breaktest-db-standalone:0.7.0
docker run -d --name bt-db-tutorial --user 1000:1000 \
  -p 127.0.0.1:8099:8099 -e BREAKTEST_DB_ADMIN_TOKEN \
  -v bt-db-tutorial:/data breakingit/breaktest-db-standalone:0.7.0 \
  serve /data 0.0.0.0:8099
docker exec bt-db-tutorial breaktest-db --version
```

Check for `BreakTest DB 0.7.0`. Try `docker exec bt-db-tutorial btdb-cli databases` to list databases.

The named volume persists across restarts. Stop with `docker stop -t 60 bt-db-tutorial` and resume with `docker start bt-db-tutorial`. See [Docker](docs/docker.md) for version tags and a Compose example with a scoped writer token.

### Linux or macOS

[Install a package or archive](docs/releases.md) for 0.7.0. With a fresh store and no preset admin token, run the following.

```sh
btdb start
btdb status
export BREAKTEST_DB_ADMIN_TOKEN="$(cat "$HOME/.local/share/btdb/.btdb/admin.token")"
```

Use `btdb restart` or `btdb stop` to manage the daemon. The original `breaktest-db` command still works. See [installation](docs/install.md) for Cargo, source builds and custom data directories.

### Send data to the server

[Create a table and verify SQL and JSON](docs/install.md#verify-sql-and-json) or [copy an InfluxDB 1.8 database](docs/influx-18-migration.md).

Both options listen on `127.0.0.1:8099`. The admin token controls the entire store. Keep it private and use TLS termination for remote access.

- **BreakTest users** can run `bt run my-test --db-url http://127.0.0.1:8099` with the exported token. Leave `BT_DB_URL` unset for embedded runs.
- **HTTP users** can [check readiness](docs/install.md#check-readiness), [write four checkout requests](docs/first-dataset.md), [find slow requests](docs/queries.md#filter-and-page-raw-rows) and [compare P95 and error rates](docs/queries.md#calculate-fill-and-compare).

## Try a complete run

After [building from source](docs/install.md#build-with-cargo), run the [round-trip example](tools/roundtrip.py). It starts its own temporary server, writes 100 requests, retries the batch, checks live rows, seals the run and verifies P95. It also writes host metrics and a synthetic sample, then restarts and restores a backup. It needs Python 3.12+ and the zstd command.

```sh
python3 tools/roundtrip.py target/release/breaktest-db
```

For an already provisioned run, the administrator supplies `BT_DB_URL`, `BT_DB_RUN_ID` and `BT_DB_TOKEN` to the producer and [finalizes the run](docs/api.md#performance-runs) after the final barrier. See [run queries](docs/runs.md) for live charts and [comparing two runs](docs/runs.md#compare-two-runs) for baseline analysis.

## Embed the run store

Follow the [runnable Rust example](docs/embedded.md) to create and reopen a dataset. Use the crates.io dependency below and commit your application lockfile. Disabling default features keeps generic datasets and performance runs available while excluding the HTTP service, dedicated monitoring APIs and backup command.

```toml
[dependencies]
breaktest-db = { version = "0.4", default-features = false }
serde_json = "1"
```

```rust
use breaktest_db::Embedded;
use serde_json::json;
use std::path::Path;

fn read_completed(root: &Path, admin: String, run: &str) -> Result<(), String> {
    let store = Embedded::open(root, admin, true)?;
    let (requests, transactions) = store.pooled_timings(run)?;
    let bounds = store.admin(&format!("/runs/{run}/query"), &json!({"table":"summary_bounds"}))?;
    println!("{bounds} {requests} {transactions}");
    Ok(())
}
```

See the [embedded integration test](tests/embedded.rs) for write, finish, seal and reopen. Keep a single writable owner per data directory. Sealed data can be read without resuming ingestion.

## Explore a BreakTest run

Start `btdb-studio` and choose **Open database → BreakTest project**. Select a project, its `results` folder or a published run. Use **Build query → By sampler** to rank requests by P95. The [run catalog](docs/studio.md#run-catalog-and-error-details) covers errors, telemetry and summaries. The [CLI](docs/sql.md#query-a-performance-run) reads the same data without Studio.

## Operations and development

See the [architecture review and proposed design](docs/architecture.md) for Engine and Enterprise integration, result interchange and the third-party query roadmap.

- [Metric tags, filters and rollups](docs/run-tags.md)
- [Dataset write modes and columnar batches](docs/dataset-wal.md) and [v0.4.0 performance comparison](docs/optimization-audit.md)
- [Run TSBS CPU-only via native queries or InfluxQL](tools/tsbs/README.md)
- [Dynamic tag benchmarks](docs/tag-scale.md) and [UniFi stress replay](docs/real-unifi-stress.md)
- [Continuous storage, timestamp units and five-year replay](docs/continuous-storage.md)
- [Backups, recovery and compatibility](docs/operations.md)
- [Run wire schema](src/engine/live/wire-schema.json) and [monitoring schema](src/engine/monitor_schema.json)
- [Historical experiments](src/experiments/README.md) are disabled by default.

```sh
cargo test --locked --release -- --test-threads=1
cargo test --locked --no-default-features -- --test-threads=1
```

Some integration tests reserve hundreds of sockets. Use an isolated test host with adequate file descriptors. The manual memory and admission benchmarks are excluded from normal test runs.

## License

[Apache License 2.0](LICENSE)
