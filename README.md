# BreakTest DB

BreakTest DB is an embedded and standalone time-series database for performance tests, monitoring and application-defined data. The HTTP service and in-process Rust library share a storage engine. No external database is required.

**[Documentation](docs/README.md)** · [SQL and CLI](docs/sql.md) · [CSV and Python](docs/csv-python.md) · [DB Studio](docs/studio.md) · [PostgreSQL drivers, InfluxQL, Parquet and JavaScript](docs/interop.md) · [Install](docs/install.md) · [Your first dataset](docs/first-dataset.md) · [Query methods](docs/queries.md) · [BreakTest runs](docs/runs.md) · [Embed in Rust](docs/embedded.md)

## Try SQL locally

Build with `cargo build --release --locked` and run `./target/release/breaktest-db shell --local ./data/sql-demo`. Use a fresh directory for this example.

```sql
CREATE DATABASE monitoring;
USE monitoring;
CREATE TABLE cpu (time TIMESTAMP, host TEXT, usage FLOAT);
INSERT INTO cpu VALUES (now(), 'pi', 45), (now(), 'pi', 67);
SELECT host, AVG(usage) FROM cpu GROUP BY host;
```

Enter `\q` to exit. See [SQL and CLI](docs/sql.md) for server connections, queries over existing JSON datasets and the supported subset. Try [time-series SQL](docs/sql.md#time-series-analysis) for percentiles, rolling averages, gap filling and time joins. The [tooling roadmap](docs/query-roadmap.md) tracks upcoming work.

## Try the optional browser UI

Run `cargo run --release --locked --features studio -- studio --demo` and open the printed link. [BreakTest DB Studio](docs/studio.md) lets you explore schemas, run read-only SQL, chart results, export CSV and profile queries. Add `--write` on a local store or admin connection to create databases and tables or import CSV in Explorer. It runs separately and is excluded from default builds.

## Choose a workload

| Workload | What the database stores and reads |
| --- | --- |
| [Generic datasets](docs/datasets.md#field-types) | Bounded and continuous time series with typed fields, including IoT states, UUIDv7 events and JSON. Each column block uses the smallest of several compressed encodings. [Server-side aggregation](docs/datasets.md#ad-hoc-server-side-aggregation) supports arbitrary fixed intervals across multiple fields. |
| Performance tests | Raw request timings, errors, transactions, virtual users, runtime metrics and screenshots. One-second aggregates, success histograms, live queries and portable sealed results. |
| Host monitoring | Generator and container metrics partitioned by UTC day. Hourly summaries accelerate longer queries, with raw samples for partial hours. |
| Synthetic monitoring | Per-customer executions, requests, errors, custom metrics and screenshots. Immutable segments, hourly rollups, trends and retention operations. |

## Quick start

For prebuilt Linux and macOS binaries, installers and Docker images, see the [release guide](docs/releases.md).

From the repository root on Linux or macOS, use stable Rust, a C compiler, OpenSSL and curl. For Docker, see [Installation](docs/install.md#run-with-docker).

```sh
cargo build --release --locked
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
./target/release/breaktest-db serve ./data/tutorial 127.0.0.1:8099 &
db_pid=$!
```

In the same shell, [check readiness](docs/install.md#check-readiness) and [write four checkout requests](docs/first-dataset.md). Then [compare latency and failures by route](docs/queries.md#compare-routes-by-second). Stop the local process with `kill -TERM "$db_pid"`.

The admin token controls the entire store. Keep it for restarts. The service speaks plain HTTP. Use a private network and TLS termination for remote access.

## Try a complete run

The [round-trip example](tools/roundtrip.py) starts its own temporary server, writes 100 requests, retries the batch, checks live rows, seals the run and verifies P95. It also writes host metrics and a synthetic sample, then restarts and restores a backup. It needs Python 3.12+ and the zstd command.

```sh
python3 tools/roundtrip.py target/release/breaktest-db
```

To use an existing BreakTest CLI, provision a run and supply BT_DB_URL, BT_DB_RUN_ID and BT_DB_TOKEN. The writer sends its final barrier when it finishes. The administrative client must still finalize the run. See the [API guide](docs/api.md) for payloads, clock units and statistics.

See [run queries](docs/runs.md) for live charts, error details and final percentiles. See [runtime monitoring schemas](docs/api.md#runtime-monitoring-schemas) to register and query custom continuous gauges.

## Embed the run store

Follow the [runnable Rust example](docs/embedded.md) to create and reopen a dataset. Use a path dependency during development. For releases, pin an immutable revision of this repository and commit the consumer lockfile. Disabling default features keeps generic datasets and performance runs available while excluding the HTTP service, dedicated monitoring APIs and backup command.

```toml
[dependencies]
breaktest-db = { path = "../breaktest-db", default-features = false }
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

## Operations and development

See the [architecture review and proposed design](docs/architecture.md) for Engine and Enterprise integration, result interchange and the third-party query roadmap.

- [Run the TSBS CPU-only benchmark](tools/tsbs/README.md) and [compare raw and rollup results](docs/benchmarks/tsbs.md)
- [Continuous storage, timestamp units and five-year replay](docs/continuous-storage.md)
- [Backups, recovery and compatibility](docs/operations.md)
- [Run wire schema](src/engine/live/wire-schema.json) and [monitoring schema](src/engine/monitor_schema.json)
- [Historical experiments](src/experiments/README.md) are disabled by default.

```sh
cargo test --locked --release -- --test-threads=1
cargo test --locked --no-default-features -- --test-threads=1
```

Some integration tests reserve hundreds of sockets. Use an isolated test host with adequate file descriptors. The manual memory and admission benchmarks are excluded from normal test runs.
