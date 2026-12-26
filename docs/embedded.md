# Embed in Rust

## Choose an embedded API

Use `breaktest_db::Database::open(root, admin, readonly)` for application-defined datasets. It supports `admin`, `dispatch`, `append_f64_us` and `committed_f64_us`. It never starts a run worker, even when the binary also contains BreakTest. The dataset example below works with `use breaktest_db::Database as Embedded;`.

When developing against this checkout, to omit the workload at compile time, set `default-features = false, features = ["generic"]` on the dependency. In that build `Embedded` aliases `Database` and `schema::builtins()` is empty. The catalog describes compiled workloads, independent of which handle is open.

Use `Embedded` with the standard features to store datasets and performance runs in a Rust process. The application owns the data directory and can call the same JSON routes as an HTTP controller. No listener is required.

Use `Embedded::ingest_typed` to submit a borrowed `bt_ingest::Batch` directly for a performance run. See the [batch format and limits](../ingest/README.md).

## Add the library

With stable Rust and a C compiler installed, create a new project.

```sh
cargo new --bin shop-reader
cd shop-reader
```

Replace the empty `[dependencies]` section in `Cargo.toml` with the following.

```toml
[dependencies]
breaktest-db = { version = "0.4", default-features = false }
serde_json = "1"
```

Disabling default features alone leaves the dataset and run APIs available for compatibility. If Cargo unifies `generic` and `breaktest`, `breaktest` takes precedence. The HTTP server, dedicated host and synthetic monitoring APIs and backup command require the `server` feature. Commit your application lockfile. To develop against a local checkout, replace `version = "0.4"` with `path = "../breaktest-db"`.

## Write and reopen a dataset

Put this in `src/main.rs`. It creates a bounded dataset once, seals it and opens the store read-only. Subsequent runs reuse the sealed data.

```rust
use breaktest_db::Embedded;
use serde_json::json;
use std::{env, path::Path};

fn main() -> Result<(), String> {
    let root = Path::new("shop-data");
    let token = env::var("BREAKTEST_DB_ADMIN_TOKEN").map_err(|e| e.to_string())?;
    if !root.exists() {
        let db = Embedded::open(root, token.clone(), false)?;
        db.admin("/datasets/shop/create", &json!({
            "version": 1, "lifecycle": "bounded",
            "tables": {"checkout": [
                ["time", "timestamp_ms", false], ["duration_ms", "int32", false]
            ]},
            "settings": {"flush_ms": 60000, "flush_rows": 500, "flush_bytes": 65536}
        }))?;
        db.admin("/datasets/shop/append", &json!({
            "table": "checkout", "rows": [[100, 40], [400, 120]]
        }))?;
        db.admin("/datasets/shop/seal", &json!({}))?;
    }

    let db = Embedded::open(root, token, true)?;
    let result = db.admin("/datasets/shop/aggregate", &json!({
        "table": "checkout", "start": 0, "end": 1000, "interval": 1000,
        "aggregates": [["avg", "duration_ms"]]
    }))?;
    println!("{}", result["rows"]);
    Ok(())
}
```

Start in the fresh project directory. Reuse the token if you already set one during installation.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="${BREAKTEST_DB_ADMIN_TOKEN:-$(openssl rand -hex 32)}"
cargo run
cargo run
```

Both invocations should print `[[0,80.0]]`. The final argument to `open` is `readonly`. The writable handle goes out of scope before the reader opens. Use one writable owner per root and reserve `admin` for trusted calls. For incoming requests with separate credentials, use `dispatch` with lowercase header names.

## Run methods

| Method | When to use it |
| --- | --- |
| `admin` | Send a JSON query such as [live_window](runs.md#inspect-a-live-run) and receive a JSON value |
| `pooled_timings` | Get a pair of request and transaction statistics for a sealed run |
| `window_histograms` | Read counts and successful timing histograms for a selected interval |
| `visit_request_seconds` | Iterate persisted one-second aggregates for a sealed native bundle |
| `visit_raw_timings` | Visit individual timings, outcomes and byte counts in a window |
| `visit_series_timings` | Select request series by sampler, transaction and response code |
| `visit_transaction_timings` | Read samples for a named transaction |
| `error_pairs` | Get error counts for a sealed run |

See the [method signatures](../src/engine/live/service/embedded.rs), the [schema registry](api.md#built-in-schema-registry-rust) and the [embedded integration test](../tests/embedded.rs).
