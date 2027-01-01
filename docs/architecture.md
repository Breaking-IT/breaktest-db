# BreakTest DB architecture review and design

See [application schemas and storage settings](datasets.md) and [continuous storage](continuous-storage.md) for native run profiles, timestamp units, sealing, recovery and retention ownership.

Updated 16 December 2026 · Proposed design · Source review of local Git snapshots

**Keep the sealed run as the unit of exchange.** Engine and Enterprise should read the same bytes and apply the same statistical rules. Keep project metadata, customer ownership and scheduling in the products. Give third-party tools a bounded, read-only view over the same calculations.

The first release gate is bidirectional result compatibility. The first new feature is a dashboard showing request latency and generator CPU on one clock. Neither requires a new storage format.

## 1. Product baselines

| Component and revision | Observed responsibility | Source locations within that repository |
| --- | --- | --- |
| BreakTest DB `9d02014` | One Rust library provides embedded run storage and the service implementation. The default `server` feature adds HTTP, monitoring and backup. | [Features](../Cargo.toml), [embedded API](../src/engine/live/service/embedded.rs), [service dispatch](../src/engine/live/service.rs) |
| Engine (`breaktest-rs`) `e9c2aae1` | CLI and Studio embed the DB crate pinned to `383f38e` with default features disabled. Both use the same local result catalog and writer. | `crates/bt-local-db/{Cargo.toml,src/lib.rs}`, `crates/bt-results/src/run.rs`, `tools/check_result_compatibility.py` |
| Enterprise 26.12.7 (`breaktest`) `58ab64f0` | Builds the service from `5b1051a`. The controller selects storage, provisions producers, finalizes runs and serves product queries. | `breaktest-db/{revision,source.py}`, `backend/src/{lifecycle_start.rs,lifecycle_finalize.rs,charts/comparison.rs}` |

The revisions identify the reviewed source. The coordinated update pins the
same DB revision in both products and passes product-owned definitions to
`/profiles/create`. The native adapter checks the ordered wire contract once
during provisioning. See [application schemas](datasets.md) for rollout
and fallback behavior.

### How a run moves through the system

```text
Standalone CLI / Studio                   Enterprise controller
  bt-results owns project catalog           owns customer, test and storage selection
         |                                        | create / finalize / query
  bt-writer-db via LocalEndpoint           remote producers via HTTP
         |                                        |
  Embedded::dispatch                       DB service
         +-------------------+--------------------+
                             |
                run state and query handlers
                             |
           live blocks -> checkpoints -> sealed bundle
```

- **Standalone.** In Engine, `crates/bt-results/src/run.rs` connects the writer to the embedded dispatcher. `dashboard.rs` also uses direct readers for request seconds, histograms and raw timings. This avoids starting a server. It also leaves some statistical and display choices in the client.
- **Managed.** Engine's `crates/bt-writer-db/src/lib.rs` sends numbered, compressed batches using the [wire schema](../src/engine/live/wire-schema.json). The controller assigns run and source credentials. A writer finishes its own lane. The controller checks readiness and finalizes the run, preserving explicit incomplete telemetry. Enterprise also supports other producers and historical TimescaleDB results.
- **Visibility and durability.** Live queries can include an open tail. A watermark indicates completeness. An acknowledged batch can still be lost before a durable checkpoint. After recovery, expose gaps even if the run is subsequently sealed. See the [API](api.md) and [recovery contract](operations.md).
- **Historical analysis.** Enterprise requests reductions such as [window statistics](../src/engine/live/window_statistics.rs) and performs further calculations in the backend. The [pooled timings implementation](../src/engine/live/pooled.rs) demonstrates how to share a calculation across both interfaces. Audit equivalent product calculations against fixtures before moving them into DB.

### Continuous workloads

| Dataset | Current storage and query behavior | Ownership boundary |
| --- | --- | --- |
| Performance run | Live blocks, one-second aggregates, success distributions and raw detail. Finalization publishes a [sealed inventory](../src/engine/live/bundle.rs). | One run, potentially many producers |
| [Host metrics](../src/engine/host_metrics.rs) | Fixed system and container schemas. Immutable append segments by UTC day, merging, hourly sums and counts, whole-day expiration. | Installation-wide, independent of customer |
| [Synthetic monitoring](../src/engine/monitor_segments.rs) | Immutable segments reuse the run codec and block index. A customer catalog publishes changes. [Hourly rollups](../src/engine/monitor_hourly.rs) support longer windows. | Customer-specific, with its own Enterprise storage selection in `backend/src/sm_store.rs` |

Continuous streams already seal smaller units. Keep this distinction. A day can receive a late segment and invalidate its summary. A sealed run should remain reproducible. Neither host history nor synthetic history should require a permanent open test. Keep monitoring optional for embedded builds.

## 2. Result interchange contract

There are three separate artifacts.

1. **DB bundle.** The sealed directory with `bundle.json` and inventoried files is the canonical exchange unit. Preserve the storage ID, time origin, coverage, retained detail and file bytes. The current reader recognizes v1, v2, retained v3, compact v4 and retained compact v5. A supported version alone does not guarantee every optional block can be read by older binaries.
2. **Studio archive.** Engine's `crates/bt-results/src/archive.rs` packages results and metadata into a ZIP envelope. A project can keep `run.json` beside `data/`. An Enterprise bundle can be opened with a fallback name. A DB backup cannot recreate Studio metadata.
3. **Enterprise record.** Publishing files makes the run readable by DB. The controller still needs a customer-authorized test record, storage binding and display metadata for it to appear in the product.

### Proposed import and release rules

- **Engine to Enterprise.** Extract the selected inventory from a validated archive or use the sealed `results/<id>/data/` directory. Stage on the destination filesystem, check paths, expanded sizes, hashes, supported features and readability. Reject conflicting IDs. Atomically publish and then register the test under the authenticated destination customer. Retry registration idempotently after interruption. Never grant access based on metadata supplied by the archive.
- **Enterprise to Engine.** Export only authorized sealed inventory files. Validate and publish under the original storage ID. Rebuild local catalog metadata from the bundle if necessary. Keep optional names and annotations in a sidecar. Omit source credentials and unrelated customer data.
- **Consolidate verification.** Enterprise's `breaktest-db/tools/publish_run.py` currently imports bundle helpers from a frozen Python backend via its test oracle. Move common verification and publication into DB using the existing embedded import helpers. Keep ZIP handling in Engine and registration in Enterprise.
- **Version independently.** Track producer protocol, on-disk bundle, Studio envelope and public query API separately. Record the DB commit in both release manifests. Test the previous supported reader before enabling new writes. Block incompatible upgrades until there is a migration or a retained reader and rollback procedure.

### Compatibility gates

| Exercise | Required evidence |
| --- | --- |
| CLI writes → service reads, then service writes → CLI reads | Same counts, errors, bounds, distributions, units and coverage. Hashes unchanged after reading. |
| Previous ↔ candidate releases | Native bundles and Studio archives reopen where supported. Unsupported data fails explicitly before publication. |
| Partial and retained data | Interrupted producers, raw-cleared runs and aggregate-only results preserve their distinct capabilities. Missing latency distributions never become zero. |
| Product import | A published run appears only for its intended owner. Duplicate ID, corrupt inventory and interrupted registration leave existing results intact. |

Start with [embedded tests](../tests/embedded.rs), the [service round trip](../tools/roundtrip.py) and Engine's `tools/check_result_compatibility.py --server` and `--previous` modes on the integration branch. The latter already cross-reads generated results and checks selected statistics. Extend these tests with historical fixtures and Enterprise registration. Run them on every DB pin change. A service-only test cannot prove product import.

### Checks run during this review

| Local check | Result |
| --- | --- |
| DB `5b1051a` with `cargo test --locked --no-default-features --test embedded` | Passed write, seal and reopen |
| Release service with `python3 tools/roundtrip.py target/release/breaktest-db` | Passed same-version reopen and restore, including monitoring samples |
| Engine `65c1f634` with `python3 tools/check_result_compatibility.py target/release/bt --server` | Passed both directions using generated sealed runs and the pinned DB server |

These checks establish file-level interoperability for this revision pair. Previous-release rollback, customer registration and the deployed Cloud path remain unverified.

## 3. Dynamic schemas with built-in BreakTest datasets

**Resolve the schema once per batch or query. Keep the existing specialized writers and readers for built-ins.** A shared registry describes what each dataset means and which operations it supports. It can select different implementations for different datasets. This lets a new measurement use the existing column codec without making every HTTP request pay for runtime field lookups.

**Implemented so far.** The [read-only Rust registry](api.md#built-in-schema-registry-rust) supplies run COPY validation rules and query layouts. It also describes the existing server streams. [Benchmark instructions](schema-benchmark.md) cover the initial run workload. The [runtime monitoring registry](api.md#runtime-monitoring-schemas) supports immutable version 1 continuous gauge streams. Admins can register, list, append and query them. The example below describes the longer-term design. Stable field IDs, schema evolution, selectable rollups and tenant-scoped discovery remain proposals.

### What can be generalized safely?

| Existing implementation | Design consequence |
| --- | --- |
| [Run ingestion](../src/engine/live/full.rs) reads the [wire schema](../src/engine/live/wire-schema.json), interns labels and series, and computes one-second statistics. [PackedRaw](../src/engine/storage/live.rs) extracts five numeric fields by position. JVM samples expand into runtime metrics. | Making the JSON file editable alone could silently change the meaning of stored data. Bind each optimized implementation to an exact, tested definition. |
| [Host streams](../src/engine/host_metrics.rs) specify columns and series keys in Rust. [Synthetic streams](../src/engine/monitor_schema.json) have separate definitions. | Expose both through the same catalog while preserving their different ownership, clocks and retention rules. |
| The [monitoring segment writer](../src/engine/monitor_segments.rs) already accepts ordered name/type pairs, records columns in the manifest and supports projected reads. | Reuse its block and index machinery for a generic writer. Keep customer catalog logic and JSON input conversion outside the shared codec. |

Avoid storing each sample as JSON or as one row per field. Both would discard the predictable layout that makes typed column scans useful. Generating Rust for every custom schema would retain static dispatch but require rebuilding each deployment. Instead, compile a small immutable description in memory when a schema is registered or reopened.

### One catalog, two execution paths

1. **Built-ins.** Adapt the current definitions into read-only catalog entries. Include all seven performance input tables, the two host streams and synthetic datasets. Keep derived views such as `requests_aggregated_1s` explicitly read-only. Generate or verify descriptors from existing sources in CI so there is no second hand-maintained column list. Match ordered names, types, nullability and semantic version before enabling positional code. Fail a mismatch in CI and refuse to open an unsupported layout at runtime.
2. **Custom datasets.** An authorized owner registers a versioned definition in a separate namespace. Validate it, assign a dataset ID, persist it atomically and return the version and a digest of the canonical definition. Reserve built-in names. Only DB code may select privileged handlers. A custom schema that resembles `requests_raw` uses the generic path.
3. **Shared planning.** Resolve names to column offsets, validation rules, series keys, codec types and supported reductions once. Cache immutable plans by owner, dataset ID, version and digest. Check authorization on every operation. Bind a writer to one plan and dispatch once per batch. For reads, resolve the projected columns once per layout and skip blocks outside the time range.

The first custom dataset could be a continuous queue measurement. This is a proposed registration payload.

```json
{
  "name": "custom.queue",
  "lifecycle": "continuous",
  "columns": [
    {"id": 1, "name": "time", "type": "timestamp_us", "role": "time", "epoch": "unix", "nullable": false},
    {"id": 2, "name": "queue", "type": "text", "role": "dimension", "nullable": false},
    {"id": 3, "name": "depth", "type": "int64", "role": "gauge", "unit": "items", "nullable": false}
  ],
  "rollups": [{"interval": "1h", "field": "depth", "state": ["sum", "count", "max"]}]
}
```

Require one leading timestamp and explicit dimension keys. Initially accept bounded text, integers, finite doubles and booleans. Start with the segment writer's 64-column limit. Bound field lengths, schema versions, active series, pending bytes and rollup groups per owner. Validate aggregate/type combinations and reject unknown fields or stale versions before appending. Keep registration separate from ingestion so a typo in a Telegraf tag cannot create a new schema.

For this example the batch carries the dataset ID and version once, followed by ordered typed values. The writer groups by queue and hour for summaries. A two-hour average merges sums and non-null counts. An exact maximum uses the stored maxima. A percentile needs raw values or a compatible distribution. Discovery should advertise only operations the retained data can answer.

### Evolution and portable storage

The [storage compatibility matrix](operations.md#compatibility-matrix) lists
the supported on-disk layouts. Schema revisions and storage formats evolve
independently. Review the [release checklist](operations.md#release-checklist)
when changing a reader or writer.

- Publish immutable versions. Initially allow only appending nullable value columns with new stable IDs. Seal the old write buffer at cutover and keep each block on one layout. Pin in-flight batches to their accepted version. Never reinterpret an old ordinal. For older blocks, project an absent value as null and exclude it from field counts. A type, unit, epoch or series-key change requires a new dataset or explicit migration.
- Store the canonical definition and digest once in each independently portable custom segment manifest. Verify the digest and supported encoding on open. Rebuild read plans from the artifact without consulting a live registry. Include definitions in backup and restore, and test recovery after an interrupted catalog publication. Keep deployment-specific access grants outside portable data.
- Start with custom continuous segments on the server. Keep the descriptor and plan types usable by the embedded crate. In a later phase, pin custom run datasets at run creation and include their definitions and files in the sealed inventory. Gate that extension on a version understood by both products. Until then, reject custom run attachments. Existing built-in-only bundles keep their current format and checksums.

### Compression and performance gates

The [BTC3 codec](../src/engine/codec.rs) delta-encodes timestamps, stores integer offsets from a block minimum and dictionary-encodes other byte values before Zstd compression. Map custom types to existing physical types first. Keep metadata out of rows and avoid creating tiny blocks per series. Bound buffering by time and bytes. Measure high-cardinality strings and nearly unique floating-point values separately because their dictionaries can cost more than they save. Trial alternative lossless encodings only behind a versioned reader capability.

| Comparison | Release criterion |
| --- | --- |
| Existing DB versus registry-enabled DB on identical built-in input | Preserve logical results, coverage and existing reader compatibility. Compare deterministic block bytes and total sealed size including indexes. Investigate any size increase. |
| Existing host writer versus a custom dataset with equivalent columns, keys, timestamps and rollups | Compare stored bytes per sample, ingest rows per CPU second, peak memory and projected query P95/P99. Include registry and manifest costs. |
| Built-in traffic alone versus the same traffic alongside custom ingestion | Verify admission limits protect live visibility, checkpoint latency and memory. Exercise many short series, null-heavy data, late samples and concurrent queries. |

Run repeated, interleaved release builds on the same hardware with fixed inputs and compression settings. Measure cold registration separately from steady-state writes. Establish baseline variation before setting thresholds. Block rollout on a reproducible built-in regression in throughput, latency, memory or compression. Validate decoded values and aggregate parity before comparing speed. Performance parity remains a hypothesis until measured.

## 4. Proposed read API

**Implemented subset.** Generic datasets support [fixed-width aggregation](datasets.md#ad-hoc-server-side-aggregation) through HTTP and embedded admin calls. The request names a table, range, bucket interval, optional anchor and ordered measures. The reader [selects compatible materialized levels](datasets.md#automatic-rollup-selection), projects only required fields, combines published and pending samples from one snapshot, and limits occupied output buckets. A raw scan remains available on every dataset. Native performance runs retain their specialized read paths. The broader scoped API below remains a proposal.

Add a typed Rust query model and a versioned JSON adapter. Preserve existing producer and administrative endpoints. Both embedded calls and HTTP should invoke the same validation, planning and reduction functions. Embedded builds register only run datasets.

```text
JSON or Rust request
  -> resolve authorized scope and dataset capabilities
  -> validate fields, units, range and cost
  -> select existing reader and compatible resolution
  -> reduce into typed series with coverage
  -> serialize bounded output
```

Start with two datasets and one dataset per request. Grafana can overlay the results. Avoid a cross-dataset join or general expression language for this milestone.

- `GET /api/v1/datasets` lists permitted datasets, dimensions, fields, units, supported aggregates and time resolution.
- `POST /api/v1/query` accepts a half-open UTC range, fixed interval, allowlisted fields and equality filters. Require a run ID for run data. Use bounded, authorized dimension lookup for dashboard variables later.

Example requests for two panels sharing a time range follow. These endpoints are proposals.

```json
{
  "dataset": "requests",
  "run_id": "demo",
  "from": "2026-12-01T10:00:00Z",
  "to": "2026-12-01T10:15:00Z",
  "interval": "10s",
  "select": [{"field": "duration_ms", "aggregate": "p95"}],
  "filter": {"success": true}
}
```

```json
{
  "dataset": "system_metrics",
  "from": "2026-12-01T10:00:00Z",
  "to": "2026-12-01T10:15:00Z",
  "interval": "10s",
  "select": [{"field": "cpu_percent", "aggregate": "avg"}],
  "filter": {"instance_id": "generator-01"},
  "group_by": ["instance_id"]
}
```

Illustrative response excerpt for the request panel

```json
{
  "interval": "10s",
  "unit": "ms",
  "metric": "duration_ms.p95",
  "rows": [
    {"time": "2026-12-01T10:00:00Z", "value": 19.5, "coverage": "complete"},
    {"time": "2026-12-01T10:00:10Z", "value": null, "coverage": "unknown"}
  ]
}
```

### Semantics that must match across clients

- Convert RFC 3339 UTC to each reader's clock exactly once. Run ingestion uses microseconds since 2000, host metrics use Unix microseconds. The difference is `946684800000000` µs. Use UTC epoch-aligned buckets, label by start and exclude the upper bound. Initially require aligned, whole-second ranges and intervals. Reject unsupported precision.
- Use the finest necessary data. Merge successful whole-millisecond histogram counts before applying [linear interpolation](../src/engine/stats.rs) at rank `p × (n − 1)`. The current pooled endpoint covers an entire sealed run. A bucketed P95 requires compatible per-window distributions or a raw scan. Do not average percentiles or silently substitute all requests for successful ones.
- Compute CPU averages from sums and non-null sample counts. Use hourly summaries only for fully covered hours with valid summaries. Read samples for uncovered edges. A maximum cannot be recovered from sum and count.
- Distinguish an empty complete interval from unknown coverage and a provisional live tail. Return null for undefined statistics. Report unsupported retained detail explicitly. Never infer host completeness from the presence of a sample.
- Use stable errors for invalid fields, unavailable detail, excessive cost and temporary overload. Reject expensive requests before large allocations. Limit series, buckets, scanned bytes, elapsed time and response size. Cancel abandoned work and prioritize ingestion. A bucket cap alone leaves cardinality unbounded.

### Access control

Current administrative queries use the store-wide secret. Keep this secret out of dashboards. For the first Enterprise deployment, let the controller resolve the authenticated customer's permitted run IDs and pass a restricted read scope to the query layer. Direct service integrations need separately provisioned read-only credentials. Apply the same restrictions to discovery, results and caches.

Host samples are installation-wide. Start the combined dashboard with an installation operator. For customer dashboards require an authoritative time-bounded generator assignment and an explicit policy for shared hosts. Default to denying host access when attribution is uncertain. Filtering by a caller-supplied instance ID is insufficient. Exclude raw request bodies, error details and screenshots from the initial API.

## 5. Delivery sequence and decision points

1. **Prove portability.** Confirm the Engine release pin and run the compatibility gates above. Publish a tested reader/writer matrix. Keep one writable owner per data root.
2. **Describe the built-ins.** Expose read-only descriptors over existing implementations. Check positional layouts, compatibility and baseline performance before routing discovery through the catalog.
3. **Deliver one external dashboard.** Start with a sealed run and matching host samples. Validate the two example queries against known fixtures through Rust and HTTP where available. Use Grafana Infinity with a read-only identity. Check clock alignment, empty buckets, denied access and query limits under concurrent ingestion. Add live coverage tests before enabling live panels.
4. **Prototype one custom stream.** Register and reopen `custom.queue`, append a nullable field, query across both versions and restore without the original registry. Run the compression and performance comparisons before expanding supported types.
5. **Extend only proven semantics.** Add synthetic trends with customer-scoped discovery. Build a native Grafana data source if query editing, variable discovery or alerting needs justify maintaining it. Keep the public model independent of Grafana.
6. **Evaluate Telegraf separately.** Replay a representative CPU, memory, disk and network workload through an HTTP line-protocol adapter into an isolated store. Define measurement names, typed fields, tags, precision, retry behavior, late arrivals and cardinality quotas before accepting arbitrary schemas. Preserve the current fixed host streams during the experiment.

### TimescaleDB replacement criteria

Run identical timestamped input and dashboard queries against both stores on equal hardware. Match retention, rollup accuracy and acknowledged-write durability. The current checkpoint contract can lose acknowledged samples. Measure that loss after forced restarts and decide whether monitoring needs a durable ingestion log before comparing throughput.

Record CPU time, peak and idle resident memory, physical bytes per sample including indexes and temporary merge space, ingest lag and query P50/P95/P99 over one hour, one day and 30 days. Include high-cardinality churn, retention, concurrent load tests, recovery and restore. Verify raw counts, missing values and weighted averages against the input. The [standard backup](operations.md) currently excludes host data, so include offline host backup and restore in the pilot.

Agree on acceptable data loss, resource budgets and dashboard latency from the existing deployment before declaring success. Keep TimescaleDB available during shadow writes. Move one workload at a time only after correctness, resource use and rollback have been demonstrated. SQL compatibility and a general-purpose database are outside the first milestone.

## Generic analytical execution (unreleased)

The [aggregate API](queries.md#conditional-measurements-and-chart-budgets)
uses one compiler and one snapshot. Base plan previews pin only the
published index. They validate dimensions, predicates and measures and
call the existing rollup selector without scanning payloads. Normal
execution still makes the final coverage and replay decisions.

For a fully selected integer block in one bucket, nullable count, sum
and average can share a widened reduction. Other spans retain their
row selection. Ungrouped sample scans remember the last bucket bounds
within a block, rechecking timestamps before reuse. Conditional measures
reuse the filter parser. A projected block needs at most one 64-bit
predicate mask per row, allocated only for conditional queries. Pending
rows use the same predicates directly. The compiler interns typed conditions by physical column and normalized
test. Each conditional measure references a single bit, so the row loop
does no hashing or expression comparison. Ranks on the same target and
predicate share one exact vector and one ordered selection pass. Different
targets can share the condition without sharing null handling. All sample
vectors are charged to the same 32 MiB payload budget. Ordinary percentiles continue sharing one vector per
field. Variance and standard deviation share an integer-centered Welford
state per field and bucket.

Window formulas run after aggregation and gap filling. The existing
100,000 row and 500,000 cell limits bound the series. One formula at a
time holds a numeric column for one group. Trailing sums and averages
combine a prefix with a suffix from the preceding window-sized block,
so work is linear and old spikes are never subtracted from a running sum.
The reader processes the two sides of a comparison separately on the
same snapshot. No new writer state, file version, background task or
runtime dependency is required.
