# HTTP and embedded API

Start with [installation](install.md), [dataset queries](queries.md) or [reading a performance run](runs.md).

See [calendar dataset maintenance](schema-bulk.md) for administrator schema additions, gzip appends, offline bulk import and monthly compaction.

See [selective dataset deletion](selective-delete.md) for admin discovery, preview, confirmation, compaction and recovery.

See [application schemas and storage settings](datasets.md) and [continuous storage](continuous-storage.md) for native run profiles, timestamp units, sealing, recovery and retention ownership. For multi-field charts, see [POST /datasets/{id}/aggregate](datasets.md#ad-hoc-server-side-aggregation).

See [InfluxDB-compatible writes](influx-write.md) for line protocol, gzip, scoped tokens and durable writes.

JSON API requests use POST with an Authorization header containing Bearer followed by the token. Use JSON bodies except for binary ingestion. Check the HTTP status before accepting an answer. The embedded dispatch method expects lowercase header names. The embedded admin method builds those headers for trusted local callers.

## Operations

With an administrator Bearer token use [POST /admin/reload](configuration.md#changing-settings) or `GET /metrics` (also accepts POST). Metrics return JSON with `memory`, process `counters`, `influx_routes` and `datasets` keyed by ID. Route counters include `ignored_points` and `dropped_keys`.

Each dataset reports visible `rows`, `committed_rows`, `pending_rows` (including `flushing_rows`), `bytes` for current containers and generation files, `container_bytes`, cumulative `generations`, `waiting_writers`, `flush_failed` and `http_429_total` for append backlog rejections. Row counts exclude deletion masks and include pending writes known to this process. A cold read observes committed files only. The first collection reads block headers and index pages. Subsequent requests reuse counts for unmasked immutable subtrees. An inaccessible dataset reports `unavailable`. Concurrent collections may return 429. Use a trusted collector to keep administrator credentials out of dashboards.

## Query endpoints

Use the same paths and JSON bodies with HTTP POST or `Embedded::admin`. Ranges include the start and exclude the end.

| Path | Request and result |
| --- | --- |
| `/datasets/{id}/query` | [Select, filter, sort and page raw rows](queries.md#filter-and-page-raw-rows) or request a configured rollup interval. |
| `/datasets/{id}/aggregate` | [Group measurements](queries.md#compare-routes-by-second), [compute percentiles and counter rates](queries.md#percentiles-and-reset-aware-counters) or [compare windows](queries.md#calculate-fill-and-compare) in one dataset. |
| `/datasets/{id}/distinct` | [Discover values](selective-delete.md#inspect-and-preview) with counts and first and last timestamps. |
| `/runs/{id}/query` | [Inspect native requests](runs.md#find-slow-requests) or read summaries for a single run. Native filters use an object, while dataset filters use an array of conditions. |
| `/runs/{id}/compare` | [Compare two runs](runs.md#compare-two-runs) by elapsed time, sampler and transaction. |

Check [time units and origins](queries.md#use-the-right-clock) before reusing a range across endpoints.

## Performance runs

New runs use canonical BTC3 columns. The optional deprecated field
`compact_request_columns` must be a boolean on `/runs/create`,
`/profiles/create` and `/runs/{id}/trim`. Both values produce canonical
columns. A trim with this field must specify a different `target_run_id`.
See [request column formats](operations.md#changing-request-column-formats)
for recovery and migration of v0.5.0 runs.

For optional recovery of acknowledged batches after a database crash, see [producer checkpoint replay](producer-replay.md).

For a local BreakTest project, [connect with `--db-url`](install.md#connect-the-breaktest-cli). The steps below describe how a controller provisions a run for separate producers.

1. An administrator creates the run with POST /runs/create. Use an ID of 1–64 ASCII letters, digits, underscores or hyphens. Generate distinct random tokens of at least 32 bytes per source. Set origin_us to the test start in microseconds since **2000-01-01 UTC**. Subtract 946684800000000 from Unix microseconds.
2. Each producer calls /runs/{id}/hello. Keep the incarnation and check the accepted sequence before resuming. Use the same token throughout that source's lifetime.
3. POST /runs/{id}/ingest/batch with X-Incarnation and X-Sequence starting at 1. For producers using [native binary ingestion](../ingest/README.md), follow the negotiated format. For COPY, the body is a zstd-compressed multipart/mixed envelope. Each part carries X-Table and X-Format binary with a PostgreSQL COPY stream matching the [wire schema](../src/engine/live/wire-schema.json). Keep the compressed body within 8 MiB, decoded body within 32 MiB and zstd window at most 2^18 bytes. Retry an uncertain delivery with the same sequence and identical body.
4. X-Watermark-Us marks an exclusive completeness boundary. An idle producer can post before_us to /runs/{id}/watermark at the accepted sequence. Do not advance beyond data that may still arrive late. Open data can be visible before it is complete.
5. POST /runs/{id}/finish with the last acknowledged sequence and incarnation per source. The controller checks /runs/{id}/prepare-finalize and then calls /runs/{id}/finalize with admin credentials. Wait for producers and pending data on a conflict. Explicit incomplete finalization preserves unknown coverage. Omit generator_hardware when unavailable. An empty object is invalid.
6. Read /runs/{id}/snapshot for source state and gaps. POST /runs/{id}/query for measurements. A run token does not authorize administrative queries.

The [executable Python example](../tools/roundtrip.py) implements the entire flow, including a duplicate delivery. The following shell fragment provisions a fresh run for a compatible CLI. Set BREAKTEST_DB_ADMIN_TOKEN in the controller shell only.

```sh
export BT_DB_URL=http://127.0.0.1:8099
export BT_DB_RUN_ID="demo-$(openssl rand -hex 8)"
export BT_DB_TOKEN="$(openssl rand -hex 32)"
origin_us=$(python3 -c 'import time; print(time.time_ns()//1000-946684800000000)')
admin() {
  curl --fail-with-body -sS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data "$2" "$BT_DB_URL/$1"
}
admin runs/create "{\"run_id\":\"$BT_DB_RUN_ID\",\"source_tokens\":[\"$BT_DB_TOKEN\"],\"origin_us\":$origin_us,\"block_seconds\":10}"
```

Pass only the three `BT_DB_*` variables above to the runner. For example, with `bt` installed and a project that defines a smoke test, run the following in a subshell. Replace the project path and test name as needed.

```sh
(unset BREAKTEST_DB_ADMIN_TOKEN && bt run ./my-test --test smoke)
```

After the runner finishes successfully, use the controller shell to seal and read the result.

```sh
admin "runs/$BT_DB_RUN_ID/prepare-finalize" '{}' &&
admin "runs/$BT_DB_RUN_ID/finalize" '{}' &&
admin "runs/$BT_DB_RUN_ID/query" '{"table":"pooled_timings"}'
```

For live data use requests_aggregated_1s, transaction_live or virtual_users_totals with start_us, end_us and bucket_us. Time windows include the start and exclude the end. Use requests_raw for raw samples.

The optional pooled_timings query takes a **sealed, entire run**. It returns policy pooled-success-v1, unit ms and separate requests and transactions objects. Each contains avg and percentiles in P50, P75, P90, P95, P99 order. Successful timings are pooled across series. A missing distribution yields null rather than a fabricated percentile. Retained aggregate-only bundles return null groups. Existing queries keep their previous semantics.

## Long-running data

Host and synthetic history are server features. They do not require a long-running performance test.

- POST /host-metrics/append with system_metrics or containers arrays in [stream column order](../src/engine/host_metrics.rs). Use **Unix microseconds** here. Query /host-metrics/query with stream, start_us, end_us and bucket_us. Use whole hours for longer intervals. The response includes column names. A positive retention_days on append schedules removal of expired whole UTC days.
- POST /monitoring/{customer}/initialize for a 24-hex-character customer ID. Use start and complete for a synthetic execution. The controller supplies a signed run token, as shown in the Python example. Ingest multipart data through /ingest/batch. The [monitoring schema](../src/engine/monitor_schema.json) defines the streams. Use streams, records, aggregate, dimensions, trend or scenario-trend under the customer path for reads.
- The controller schedules retention explicitly. Test raw_days and errors_days on an isolated copy before pruning. Keep an independent backup of required history. Hourly rollups cannot reconstruct individual requests.

## Built-in schema registry (Rust)

Use `breaktest_db::schema::builtins()` for trusted in-process discovery. The registry loads once and returns immutable descriptors in name order. Each layout preserves source column order, type names and declared nullability. An unknown nullability is represented by `None`. Host grouping keys are zero-based column positions.

```rust
use breaktest_db::schema::{builtins, Kind};

let registry = builtins();
let requests = registry.get("requests_raw").unwrap();
assert_eq!(requests.kind, Kind::RunInput);
assert_eq!(requests.columns[11].name, "response_time");
for dataset in registry.datasets() {
    println!("{} {:?}", dataset.name, dataset.kind);
}
```

Embedded builds include the seven COPY inputs, run-scoped generator telemetry and the default one-second request view. Only `RunInput` is accepted by the run COPY decoder. With `server`, two host streams and eleven public synthetic definitions are also present. The catalog excludes internal rollup state and query-specific projections. It does not expose a network endpoint, authorize reads or accept user-defined layouts.

## Runtime monitoring schemas

These server-only POST routes require the installation admin token. Registration and append require a writable service. This namespace shares the host store's installation scope. Keep it behind a trusted controller. The static Rust catalog above remains independent of each installation's definitions.

Register a stream with `POST /host-metrics/register`. Column order determines the positional row format.

```json
{
  "name": "custom.queue",
  "columns": [
    {"name":"time", "type":"timestamp_us", "role":"time", "nullable":false},
    {"name":"queue", "type":"text", "role":"dimension", "nullable":false},
    {"name":"depth", "type":"int64", "role":"gauge", "nullable":true}
  ]
}
```

The response contains the definition plus `version` (1) and `digest` (SHA-256). Repeating the same definition returns the same handle. Changing a registered definition returns HTTP 409. Use a new name for a new layout. List definitions with `POST /host-metrics/schemas` and an empty JSON object.

Use the `admin` shell function above and jq to append and query the registered stream.

```sh
handle=$(admin host-metrics/schemas '{}' | jq -ce '.schemas[] | select(.name=="custom.queue") | {name,version,digest}')
admin host-metrics/custom/append "$(echo "$handle" | jq -c '. + {
  import:"page-1", rows:[[0,"jobs",2],[1,"jobs",null],[2,"jobs",6]]
}')"
admin host-metrics/custom/query "$(echo "$handle" | jq -c '. + {
  start_us:0, end_us:1000000, bucket_us:1000000
}')"
```

The result has columns `time, queue, depth` and one row `[0,"jobs",4.0]`. Timestamps use nonnegative Unix microseconds. The window includes the start and excludes the end. Buckets align to the Unix epoch. Each series groups by all dimensions. The result is a floating-point mean of non-null samples per gauge. No values yields null. A missing stream returns 404 and a stale version or digest returns 409.

- Names use `custom.` plus an identifier. Identifiers start with a lowercase ASCII letter and contain up to 63 lowercase ASCII letters, digits or underscores. Column names must be distinct.
- Declare time first, then 1–8 required text dimensions, then one or more numeric gauges (`int32`, `int64`, `float64`). Each dimension value allows 1,024 UTF-8 bytes. The hourly layout must fit 64 columns including time, dimensions and two columns per gauge. Avoid dimension names that collide with generated `sum_<gauge>` or `n_<gauge>` fields.
- An installation accepts up to 256 definitions. Registration bodies are limited to 32 KiB. A batch contains 1–65,536 ordered rows across at most 32 UTC days. Validation precedes publication. Atomicity is per day. For retries, supply a unique stable `import` key per batch (up to 96 lowercase letters, digits or hyphens). Reusing a key for different data skips already stored days. Without a key, a retry can duplicate samples.
- Definitions live alongside samples in `.host-metrics/custom.<name>/schema.json`. Use the [offline backup including host metrics](operations.md). Standard backups omit both definitions and data. Built-in host retention never prunes custom streams. Version 1 has no custom retention or deletion API, so plan for disk growth.

### Dataset HTTP compression

For POST requests to `/datasets/{id}/query` and `/datasets/{id}/aggregate`,
send `Accept-Encoding: gzip` to opt in to compressed responses. Successful
JSON bodies of at least 1,024 bytes use gzip when it reduces size. Always
check `Content-Encoding`. Omit the header or send `identity` for plain JSON.
Content-Length measures the transmitted body. The query profiler reports
JSON bytes before HTTP compression and before inclusion of the profile.
Request bodies remain uncompressed.
