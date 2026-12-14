# BreakTest DB

BreakTest DB stores performance test runs, host telemetry and synthetic monitoring history. It runs as a standalone HTTP service or as an in-process Rust library for local test results. Both modes use the same run storage engine. No external database is required.

| Workload | What the database stores and reads |
| --- | --- |
| Performance tests | Raw request timings, errors, transactions, virtual users, runtime metrics and screenshots. One-second aggregates, success histograms, live queries and portable sealed results. |
| Host monitoring | Generator and container metrics partitioned by UTC day. Hourly summaries accelerate longer queries, with raw samples for partial hours. |
| Synthetic monitoring | Per-customer executions, requests, errors, custom metrics and screenshots. Immutable segments, hourly rollups, trends and retention operations. |

## Run the service

Use a current stable Rust toolchain with a C compiler, or Docker. The service runs on Linux and macOS. Bind to loopback for local development. Keep the generated token in a secret store for subsequent starts.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
cargo build --release --locked
./target/release/breaktest-db serve ./data 127.0.0.1:8099
```

For Docker, set the same environment variable and use a named volume.

```sh
docker build -t breaktest-db:dev .
docker run --rm --name bt-db -p 127.0.0.1:8099:8099 \
  -e BREAKTEST_DB_ADMIN_TOKEN -v bt-db-data:/data \
  breaktest-db:dev serve /data 0.0.0.0:8099
```

From another shell with the token set, check admission readiness.

```sh
curl -fsS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
  --data '{}' http://127.0.0.1:8099/ready
```

The service speaks plain HTTP. Use a private network and TLS termination for remote access. The admin token controls the entire store. Give writers only the credentials for their assigned run. A controller or client supplies workloads and schedules.

## Try a complete run

The [round-trip example](tools/roundtrip.py) starts its own temporary server, writes 100 requests, retries the batch, checks live rows, seals the run and verifies P95. It also writes host metrics and a synthetic sample, then restarts and restores a backup. It needs Python 3.12+ and the zstd command.

```sh
python3 tools/roundtrip.py target/release/breaktest-db
```

To use an existing BreakTest CLI, provision a run and supply BT_DB_URL, BT_DB_RUN_ID and BT_DB_TOKEN. The writer sends its final barrier when it finishes. The administrative client must still finalize the run. See the [API guide](docs/api.md) for payloads, clock units and statistics.

## Embed the run store

Use a path dependency during development. For releases, pin an immutable revision of this repository and commit the consumer lockfile. Disabling default features excludes the HTTP service, monitoring datasets and backup command.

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

- [Backups, recovery and compatibility](docs/operations.md)
- [Run wire schema](src/engine/live/wire-schema.json) and [monitoring schema](src/engine/monitor_schema.json)
- [Historical experiments](src/experiments/README.md) are disabled by default.

```sh
cargo test --locked --release -- --test-threads=1
cargo test --locked --no-default-features -- --test-threads=1
```

Some integration tests reserve hundreds of sockets. Use an isolated test host with adequate file descriptors. The manual memory and admission benchmarks are excluded from normal test runs.
