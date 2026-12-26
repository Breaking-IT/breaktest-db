# Metric tags in BreakTest DB

Use tags for dimensions shared by many requests, such as service, build,
device or payment method. Use sparse metadata for order IDs and trace
identifiers. The [native v2 producer](../ingest/README.md#tagged-binary-ingress-v2)
supports HTTP requests, custom samples and scripted transactions.
Existing COPY and v1 clients keep their wire layout and can query built-in
dimensions and run defaults. Use matching tagged builds for writers,
servers, offline readers, backups and tools that rewrite runs.

For UniFi and other continuous time series see [dataset tags](dataset-tags.md).
For dashboard setup see the [Grafana guide](../grafana/breaktest-datasource/README.md).

## Configure a run

The following example shows optional fields on the normal admin
`POST /runs/create` request. Supply a real source token in place of the placeholder.

```json
{
  "run_id": "shop",
  "origin_us": 0,
  "source_tokens": ["<random secret of at least 32 characters>"],
  "run_tags": {"environment": "staging"},
  "tag_rollups": true,
  "tag_rollup_by": ["service", "device"],
  "tag_rollup_us": 1000000
}
```

The same four optional fields are available at the top level of
`/profiles/create`. Run defaults are stored once. A matching series tag overrides
a run default. The BreakTest producer resolves its own project, test,
flow, transaction and sample labels before sending them. Server defaults do
not change client-side threshold evaluation.

For native request series the built-ins are `sampler`, `transaction`, `success`,
`status`, `location`, `source` and `run_id`. Source is the decimal producer
index. All tag values are strings, including `"true"` and `"false"`.
Missing dimensions group as null, distinct from an empty string. A missing
tag never matches an equality filter. See the [wire limits](../ingest/README.md)
for reserved names and lengths.

## Dynamic tags and storage

Send one dictionary per batch as usual. The server can reuse previously admitted
series IDs from the same source within the same run even when dictionary order changes.
It checks both the exact series bytes and tag bytes and still validates
request references, frame integrity, sequence and watermark. Changed values
take the full admission path. The server backs off after repeated misses.

This optimization covers request-only native v2 wire batches with one
location, up to 256 sampler/transaction pairs, up to 8,192 series and at
most 512 KiB of dictionary and header data per frame. Four slots per run
hold accepted dictionaries. Each catalog can combine up to 8,192 entries
and 2 MiB of key bytes. Sources sharing a slot can evict each other.
After repeated misses the decoder skips the next five probes. Embedded
typed batches, metadata, transactions and mixed locations use the ordinary
decoder. No client option is required.

New runs use compact request columns by default. Fully populated sent-byte,
received-byte and latency columns omit presence flags. A column with any
missing cells keeps the normal encoding. On a mixed-version installation
set `"compact_request_columns": false` on `/runs/create` or
`/profiles/create` until all readers, backup tools and editors are upgraded.
Existing runs retain their settings. See [migration and rollback](operations.md#changing-request-column-formats).

## Query a run

Send JSON to `POST /runs/shop/query` with a bearer credential. Discover
request keys, sorted distinct values, total series, unique custom sets and
their canonical byte count with `{"table":"tags"}`. Discovery describes
the whole request dictionary, including custom samples.

```json
{
  "table": "requests_by_tag",
  "start_us": 0,
  "end_us": 60000000,
  "bucket_us": 5000000,
  "tag_filters": {"service": "payment", "success": "true"},
  "group_by": ["device"]
}
```

Run times count microseconds since 2000-01-01 UTC. The start is inclusive,
the end exclusive. Buckets start at the supplied start time. Omit
`bucket_us` to aggregate the entire range. Omit `group_by` for one group.
All filters must match. Response columns are time, grouping keys in request
order, count, errors, avg_ms, p95_ms and p99_ms. Errors count failed
samples. Timings use all matching non-null values, including failures unless
filtered out. Exact histograms are merged before percentile interpolation.
Only occupied buckets are returned. Check the coverage object for gaps.

### Filters, discovery and ranking

`tag_filters` supports the following forms for each key. Keys combine with
AND. The same predicates work for discovery and both grouped queries.

| JSON value | Match |
| --- | --- |
| `"api"` | Exact string |
| `["api","store"]` or `{"in":["api","store"]}` | Any listed value |
| `{"not_in":["debug"]}` | Present value outside the list |
| `{"regex":"^api-[0-9]+$"}` | Present value matching the regex |
| `{"exists":true}` or `{"exists":false}` | Present or missing, after applying defaults |

Only one operator per key is allowed. Lists are nonempty with at most
4,096 entries across the query. Patterns use regex-lite and are limited to
4,096 bytes and 256 KiB of compiled state. Invalid expressions return HTTP 400.

Use `{"table":"tags","tag_filters":{"stage":"test"}}` to populate a
dependent dropdown. The response includes `matching_series`, filtered
distinct values, a per-key `cardinality` map and a proposed
`recommended_tag_rollup_by`. The latter suggests up to three custom keys
with 2–64 values each and at most 256 combinations allowing for missing
keys. Inspect the proposal before using it on a future run. The server
does not change existing rollups. `series`, `tag_sets` and `tag_bytes`
remain whole-run counts.

To find the five slowest services per minute, send the following query.

```json
{
  "table": "requests_by_tag", "start_us": 0, "end_us": 600000000,
  "bucket_us": 60000000, "group_by": ["service"],
  "tag_filters": {"stage": ["test","dev"], "device": {"exists": true}},
  "top_n": 5, "rank_by": "p95_ms"
}
```

Choose one of `top_n` and `bottom_n` from 1 to 100,000. Each bucket ranks
independently by count (default), errors, avg_ms, p95_ms or p99_ms.
Ties use ascending grouping keys. Missing statistics sort last. Limits
apply before ranking. Projections with incompatible predicates fall back
to the raw stream so the filter remains exact.

Use `transactions_by_tag` for **explicitly tagged transaction samples**.
The available built-ins are transaction, location, success and run_id.
This query reads its own stream. Legacy transactions remain available in
the standard transaction views. Filtering requests by the transaction name
answers a different question about requests inside that transaction.

For trace context use an admin credential and
`{"table":"request_metadata","start_us":0,"end_us":60000000,"limit":100}`.
The stream contains only annotated samples and includes the original source,
sequence and batch offset. The default limit is 100, maximum 1,000. Narrow
the window for large traces. Avoid credentials and sensitive payloads in
tags or metadata.

To allow only tag discovery and tagged aggregates, set
`BREAKTEST_DB_RUN_TAGS_READ_TOKEN` to an independent secret of 32 or more
characters and `BREAKTEST_DB_RUN_TAGS_READ_IDS` to comma-separated run IDs.
This permission exposes all tag values in those runs. It grants no raw,
metadata, management or dataset access.

## Performance controls

The producer interns tag sets within a batch. The first stored series owns
the set and subsequent series can refer to it by ID. Packed requests keep
the same seven columns. Queries build a lazy index on an immutable
series snapshot, resolve predicates and grouping IDs outside the writer
lock and prune raw blocks before decoding. Sparse metadata is independent.

Rollups default to off. When enabled the server stores an exact histogram
and count per occupied projected group per batch and time bucket. It
keeps success separate to preserve error counts. Choose only frequently
queried keys. Omitting `tag_rollup_by` retains full series granularity,
which can be expensive. A run has one configured level, from one second
to an hour in whole seconds. A query uses that level only when all
filters and grouping keys are covered and start, end and width align.
Otherwise the query reads raw timings. Check `rollup` in the response.

The following run creation limits apply to the request dictionary.
Excessive batches receive HTTP 413 before commit. Retry an unchanged
accepted batch with the same sequence. Changing tags changes its identity.

| Option | Default |
| --- | ---: |
| max_tag_keys | 64 |
| max_tag_values per key | 10,000 |
| max_tag_sets | 100,000 |
| max_tagged_series | 250,000 |
| max_tag_bytes | 16 MiB |

A query supports at most 16 grouping dimensions, 64 predicates, 100,000
occupied groups across buckets and two million distinct histogram bins.
Use shorter windows or fewer keys if a query exceeds a budget.

Use `BT_MEMORY_LIMIT_BYTES` for a process memory budget. The server uses
HTTP 429 to slow producers under memory or decode pressure. Retry an
unacknowledged batch with the same sequence and body using bounded backoff.
A 413 cardinality rejection requires reducing dimensions or choosing
appropriate limits for a new run.

See [high-cardinality and concurrent measurements](tag-scale.md),
the [dynamic tag benchmarks](dynamic-tags-performance.md) and [original comparison](run-tags-benchmark.md).
