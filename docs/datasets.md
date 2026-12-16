# Application schemas and storage settings

## Performance runs

Engine owns `crates/bt-writer-db/src/run-profile.json`. Enterprise owns `backend/src/run-profile.json`. The process creating the run sends its compiled-in definition once to `POST /profiles/create` alongside `run_id`, `source_tokens` and `origin_us`. Load generators keep sending their existing compressed binary batches.

The bounded `breaktest-db-v1` adapter checks all seven ordered input layouts against the native reader and writer contract before creating any files. Each column declares its name, storage type and nullability. An incompatible declaration fails with HTTP 400. The DB retains the specialized codecs, derived tables, summaries and queries. A new native column needs a compatible adapter and producer change. A new independent table can use a generic dataset today. Generic datasets are separate from portable run bundles.

Both products start with 10-second blocks, 10-second checkpoints, a 512 MiB checkpoint exposure threshold, a 512 MiB block buffer setting and 2 seconds of grace. Settings resolve into the existing run configuration. There is no profile lookup per sample, extra journal, synchronous acknowledgement requirement or schema copy in the sealed bundle.

**Enterprise owns retention.** Neither profile sets a TTL. Unknown fields such as raw and error retention are rejected. The Enterprise cleanup job still decides which customer, which data and which tests are eligible, including exclusions. Flushing, summarizing and sealing never authorize pruning.

Roll out the DB first, then update the application dependency pins once a DB revision is published. Legacy clients can still call `/runs/create`. The new clients permit that fallback only for the original profile and the old DB's specific missing-route response. A changed profile requires a compatible service.

## Generic datasets

Use an admin token over HTTP or the embedded admin method. The example uses a new ID under the storage root. IDs and table and column names accept 1–64 lowercase ASCII letters, digits or underscores. The application must enforce tenant access and choose distinct IDs. Each dataset has one writable owner and an immutable version 1 profile.

```sh
post_dataset() {
  curl --fail-with-body -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data "$2" "$DB_URL/datasets/home/$1"
}
post_dataset create '{
  "version":1, "lifecycle":"continuous",
  "tables":{"power":[["time","timestamp_us",false],["meter","text",false],["watts","int64",true]]},
  "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
  "rollups":{"power":{"dimension":"meter","field":"watts","intervals_us":[3600000000,86400000000]}}
}'
post_dataset append '{"table":"power","rows":[[0,"p1",400],[1000000,"p1",600]]}'
post_dataset query '{"table":"power","start_us":0,"end_us":86400000000,"interval_us":3600000000}'
post_dataset status '{}'
post_dataset flush '{}'
```

The first column must be non-null `time` in the declared integer ticks since the Unix epoch. The third tuple element allows nulls. A request can append up to 65,536 rows and 8 MiB. Retrying an accepted batch can duplicate data.

### Field types

| Declaration | JSON value and behavior |
| --- | --- |
| `timestamp_s`, `timestamp_ms`, `timestamp_us`, `timestamp_ns` | Required first column, named `time`. Nonnegative signed 64-bit seconds, milliseconds, microseconds or nanoseconds. |
| `int16`, `int32`, `int64` | Signed integer within the declared range. |
| `uint32`, `uint64` | Unsigned integer within the declared range. Use a client with lossless integer handling above 2⁵³. |
| `float32`, `float64` | Finite number. Single precision rounds on append so live and stored reads agree. |
| `decimal` | Exact fixed-point string such as `"-123.4500"` with optional minus and fractional part. Preserves scale. No exponent or numeric JSON literal. |
| `boolean` | JSON `true` or `false`. |
| `text` | UTF-8 string. |
| `uuid` | Any UUID in 8-4-4-4-12 hexadecimal form, including v7. Returned in lowercase. |
| `uuid_v7` | Same 16-byte representation, restricted to version 7 with the [RFC 9562 variant](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.7). The caller supplies both UUID and time. |
| `binary` | Standard base64 string with padding when needed. |
| `json` | JSON value including objects and arrays. A top-level null is a missing cell. Nested nulls are retained. |

Text, decimal, decoded binary and serialized JSON each have a 64 KiB limit per cell. Integer and floating-point fields support rollups. Per-dimension `rollups` use double precision and can round large integers. Multi-field `aggregate_rollups` store integer sums and extrema exactly. Exact decimals are available in raw queries only.

### Block encoding

At flush time the generic writer tries plain values, dictionaries, runs of values and runs of dictionary IDs for every column. It also tries the existing timestamp delta and signed 32/64-bit frame-of-reference codecs where applicable. Each candidate is compressed with Zstandard level 3. The smallest compressed frame wins, with ties favoring the original codec. The comparison includes dictionary and run headers. This uses additional flush CPU and temporary memory. No extra encoding trials run on native performance-test or host telemetry writes.

New continuous datasets use [calendar containers](continuous-storage.md) with additional time and numeric encodings. Bounded and legacy datasets write `breaktest-dataset-segment-v2` segments with BTC4 blocks. The reader also supports previous BTC3 dataset segments in the same history. Upgrade all readers before writing new segments. Older readers cannot read BTC4. Native run bundles keep their existing format.

### Ingestion and queries

**An accepted append is in memory.** The worker schedules a flush when the oldest row reaches the configured age or a row or byte threshold is crossed. These are triggers, not hard memory or persistence bounds. A crash can lose pending data, especially if storage stalls. Backlog or write failure can return HTTP 429. Inspect status and retry the flush after correcting the cause. A bounded dataset also supports `post_dataset seal '{}'` to flush and close it to further appends.

Queries include pending rows. Use `start` inclusive and `end` exclusive for bounds in the declared table ticks, with `interval` for a configured rollup. The aliases `start_us`, `end_us` and `interval_us` always mean microseconds. Conversion must be exact and fit the target unit. Use one pair of bounds. Omit the interval for raw rows. Returned times are always in table ticks. For nanoseconds and other large integers use a lossless JSON client. Each table may summarize one numeric field per required text dimension at up to eight intervals. Each larger interval must be a multiple of the previous one. Buckets align to zero. The query combines count, sum, min and max across flushes, including late arrivals, and computes the average from sum and count. Sums use double precision. Partial buckets read raw data.

Each flush of a new continuous dataset appends immutable blocks and publishes the committed file lengths and index roots in `catalog.bt`. Older generic datasets continue using generations until an administrator explicitly upgrades them. Bounded datasets keep generation storage. There is no automatic expiration. Include `--offline-include-host-metrics` for generic datasets in offline backups. A run bundle alone does not include them.

See [performance verification](schema-benchmark.md) for the comparison with the two application pins.

### Ad hoc server-side aggregation

Use `POST /datasets/{id}/aggregate` with the same admin credentials as `query`. Embedded applications can call the same path through `Embedded::admin`. Any bounded or continuous dataset supports this read, including read-only opens. No profile change, storage migration or precomputed rollup is required.

For example, after appending the two power readings above, request a single five-second bucket with five measures.

```sh
post_dataset aggregate '{
  "table":"power", "start":0, "end":5000000, "interval":5000000,
  "aggregates":[["avg","watts"],["min","watts"],["max","watts"],
                ["last","meter"],["count","*"]]
}'
```

```json
{
  "columns":["time","avg_watts","min_watts","max_watts","last_meter","count_all"],
  "rows":[[0,500.0,400,600,"p1",2]]
}
```

- Supply a positive fixed `interval` and a half-open range `[start,end)`. The optional integer `origin` defaults to zero. Set it to the chart's anchor to align intervals such as 47 seconds. All four values are in table ticks. The corresponding `_us` options require exact conversion. Use the same unit for both range bounds and specify each option once.
- A sample at time `t` belongs to `origin + floor((t - origin) / interval) * interval`. The output contains occupied buckets in time order. Only samples inside the range contribute to partial edge buckets. The first bucket can start before the requested range or before the epoch.
- `avg`, `sum`, `min` and `max` accept integer and floating-point fields. Integer sums and extrema preserve exact integer values. Averages and floating sums use double precision. An integer result outside the JSON integer range from signed 64-bit minimum to unsigned 64-bit maximum or a nonfinite floating sum returns HTTP 400.
- `count`, `first` and `last` work with every field, including decimal strings, JSON and timestamps. All operations ignore nulls. A bucket containing only nulls for that field returns zero for its count and null for the other measures. `["count","*"]` counts all rows. First and last use sample time, with insertion order breaking ties.
- Measures appear in request order. Each label is the operation followed by an underscore and field name. The row count uses `count_all`. Duplicate labels and unknown options are errors.
- Each request can select 1–64 measures and return up to 100,000 occupied buckets and 500,000 measure values. The selected variable-length first/last values have a 32 MiB JSON budget. Exceeding these bounds returns HTTP 400. Increase the interval or narrow the request. The raw read limit does not cap the number of input rows.

Aggregation combines all rows of the selected table into one series. It reads a snapshot including pending rows, skips unrelated blocks by time, and only decompresses time and selected fields. Calendar containers validate the full compressed block against the index. Generation segments validate each selected column. Regular ascending timestamps allow direct calculation of row offsets. Neither operation creates a cache or writes additional data. For a recurring dimension breakdown at a configured resolution, use `query` with the rollup declared in the profile. It can read precomputed summaries and avoid scanning raw samples.

### Automatic rollup selection

`aggregate` picks the largest compatible configured interval on each request. By default the response still contains only `columns` and `rows`. The selection uses the query interval, bucket origin, measures, field types and the range that can be covered exactly. One plan covers all requested measures. Pending data always comes from the same snapshot as the stored data.

Existing `rollups` summaries can serve compatible reads, even across generations and calendar files. The aggregate combines all dimensions. The older layout stores non-null counts and double precision statistics. The planner uses raw rows for a nullable field with `count(*)`, for 64-bit integer statistics other than counts, and whenever it cannot prove an exact merge. Use `query` to keep the groups separate.

For a new continuous dataset with several measurements, specify the resolutions you want to maintain. For example, this profile adds per-minute and hourly rollups to one-second readings.

```sh
post_dataset create '{
  "version":1,"lifecycle":"continuous",
  "tables":{"power":[["time","timestamp_s",false],["watts","int64",false],["volts","float64",true]]},
  "settings":{"flush_ms":60000,"flush_rows":5000,"flush_bytes":1048576},
  "aggregate_rollups":{"power":{"fields":["watts","volts"],"intervals":[60,3600],"origin":0}}
}'
post_dataset aggregate '{
  "table":"power","start":10,"end":86410,"interval":3600,
  "aggregates":[["avg","watts"],["avg","volts"],["count","*"]],
  "explain":true
}'
```

Use a fresh dataset ID for the example. `aggregate_rollups` is optional and can coexist with per-dimension `rollups`. It accepts 1–62 distinct numeric fields and 1–8 strictly increasing positive intervals per table. Choose `intervals` in table ticks or `intervals_us` in exactly representable microseconds. The optional profile `origin` is in table ticks and defaults to zero. Levels are independent. They do not have to divide one another.

- For counts, integer arithmetic and extrema, a stored interval must divide the requested interval and have compatible boundaries. For example, a 15-minute average of integer watts can use one-minute summaries. Averages use total sum and non-null count.
- For floating sums and averages, use a level matching the chart interval and alignment. The planner preserves the order of addition of a raw scan of the same snapshot. Flushing late samples into different calendar partitions can change the raw scan order and hence rounding. A 15-minute average of floating volts in the example reads raw data. An hourly average uses hourly summaries.
- The example reads raw samples from the partial first and last hours. Complete hours can use summaries. Late writes or interruptions may require a raw replay of individual buckets. First/last, uncovered fields, incompatible intervals and queries without any complete compatible buckets use raw data.
- `"explain":true` executes the query and adds `plan`. Its `interval` is the chosen level in table ticks or null for a raw scan. `summary_blocks` and `raw_blocks` count persisted blocks read. `replayed_buckets` counts buckets that needed exact recomputation. `full_raw_fallback` indicates a switch to an entire raw scan after examining summaries. For differential checks use `"use_rollups":false` on an unchanged snapshot.

Materialization adds work at flush and stores extra streams. The database never creates new levels during reads. Use a small set of recurring resolutions. See [storage compatibility and conversion](operations.md#compatibility-matrix) before enabling this profile.
