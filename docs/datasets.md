# Application schemas and storage settings

For a walkthrough, start with [Your first dataset](first-dataset.md) and [Query methods](queries.md).

## Performance runs

Engine owns `crates/bt-writer-db/src/run-profile.json`. Enterprise owns `backend/src/run-profile.json`. The process creating the run sends its compiled-in definition once to `POST /profiles/create` alongside `run_id`, `source_tokens` and `origin_us`. Load generators keep sending their existing compressed binary batches.

The bounded `breaktest-db-v1` adapter checks all seven ordered input layouts against the native reader and writer contract before creating any files. Each column declares its name, storage type and nullability. An incompatible declaration fails with HTTP 400. The DB retains the specialized codecs, derived tables, summaries and queries. A new native column needs a compatible adapter and producer change. A new independent table can use a generic dataset today. Generic datasets are separate from portable run bundles.

Both products start with 10-second blocks, 10-second checkpoints, a 512 MiB checkpoint exposure threshold, a 512 MiB block buffer setting and 2 seconds of grace. Settings resolve into the existing run configuration. There is no profile lookup per sample, extra journal, synchronous acknowledgement requirement or schema copy in the sealed bundle.

**Enterprise owns retention.** Neither profile sets a TTL. Unknown fields such as raw and error retention are rejected. The Enterprise cleanup job still decides which customer, which data and which tests are eligible, including exclusions. Flushing, summarizing and sealing never authorize pruning.

Roll out the DB first, then update the application dependency pins once a DB revision is published. Legacy clients can still call `/runs/create`. The new clients permit that fallback only for the original profile and the old DB's specific missing-route response. A changed profile requires a compatible service.

## Generic datasets

Use the [installation environment](install.md#check-readiness) over HTTP or the embedded admin method. The example uses a new ID under the storage root. IDs and table and column names accept 1–64 lowercase ASCII letters, digits or underscores. The application must enforce tenant access and choose distinct IDs. Each dataset has one writable owner and an immutable version 1 profile. The standalone server supports [runtime overrides](configuration.md) for durability and flush thresholds.

```sh
post_dataset() {
  curl --fail-with-body -sS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data "$2" "$BT_DB_URL/datasets/home/$1"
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

For existing calendar datasets, see [additive schema changes, bulk import and monthly compaction](schema-bulk.md). The [synthetic benchmark](benchmarks/schema-bulk.md) compares publication counts, throughput and active bytes.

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

For calendar containers, a block with at least 512 rows can encode
fully populated timestamp, signed 64-bit integer and text columns
using a single lossless transform per column. Timestamps can use a
regular stride or second differences. Integer values with a narrow
range can use packed offsets. Text can use dictionary IDs or plain
values when most labels are unique. One compression context serves
these columns across the block. This reduces flush CPU and can
increase final size slightly.

Other columns use adaptive selection, comparing compressed candidates
such as plain values, dictionaries, runs, timestamp deltas and packed
integers. Both paths write existing BTC4 encodings.

New continuous datasets use [calendar containers](continuous-storage.md) with additional time and numeric encodings. Bounded and legacy datasets write `breaktest-dataset-segment-v2` segments with BTC4 blocks. The reader also supports previous BTC3 dataset segments in the same history. Upgrade all readers before writing new segments. Older readers cannot read BTC4. Native run bundles keep their existing format.

### Parallel compression

For calendar-based continuous storage, the writer can compress independent raw blocks in parallel when a flush contains at least 8,192 rows in multiple blocks for the same table and consecutive calendar partition. Smaller sections use the flush thread alone. The writer appends blocks in input order and publishes the index and rollups together. A failed write leaves the previous catalog visible.

Set the process environment variable `BREAKTEST_DB_CONTINUOUS_WORKERS` to control the number of compression threads per active flush, including the flush thread. The default uses up to three threads and leaves one CPU available for ingestion when possible. Set it to `1` for serial compression. The maximum is eight or the number of CPUs available to the process, whichever is smaller. Extra workers use additional CPU and temporary memory for one block each. Concurrent flushes share the host CPU budget.

Changing this setting leaves the storage profile and format version unchanged. The same blocks produce the same encoded bytes. Automatic flush boundaries can move under load as the writer drains faster. Performance runs and legacy generation storage use their existing writers.

### Ingestion and queries

Calendar datasets also accept [binary columns](dataset-wal.md#optional-columnar-http-append)
in schema order, either uncompressed or in one Zstandard frame.
JSON clients can keep sending their existing payloads.

For retry protection on durable JSON appends, see [request IDs and the 128-key window](dataset-wal.md#retrying-json-appends).

**By default, an accepted append is in memory.** Calendar datasets can opt into a [durable write-ahead log or direct publication](dataset-wal.md) with `settings.durable_writes`. The worker schedules a flush when the oldest row reaches the configured age or a row or byte threshold is crossed. These are triggers, not hard memory or persistence bounds. A crash can lose pending data, especially if storage stalls. Backlog or write failure can return HTTP 429. Inspect status and retry the flush after correcting the cause. A bounded dataset also supports `post_dataset seal '{}'` to flush and close it to further appends.

Queries include pending rows. Use `start` inclusive and `end` exclusive for bounds in the declared table ticks, with `interval` for a configured rollup. The aliases `start_us`, `end_us` and `interval_us` always mean microseconds. Conversion must be exact and fit the target unit. Use one pair of bounds. Omit the interval for raw rows. Returned times are always in table ticks. For nanoseconds and other large integers use a lossless JSON client. Each table may summarize one numeric field per required text dimension at up to eight intervals. Each larger interval must be a multiple of the previous one. Buckets align to zero. The query combines count, sum, min and max across flushes, including late arrivals, and computes the average from sum and count. Sums use double precision. Partial buckets read raw data.

Each flush of a new continuous dataset appends immutable blocks and publishes the committed file lengths and index roots in `catalog.bt`. Older generic datasets continue using generations until an administrator explicitly upgrades them. Bounded datasets keep generation storage. There is no automatic expiration. Include `--offline-include-host-metrics` for generic datasets in offline backups. A run bundle alone does not include them.

See [performance verification](schema-benchmark.md) for the comparison with the two application pins.

For raw rows, [select columns, filter, sort and page](queries.md#filter-and-page-raw-rows). For filtered summaries, use `aggregate` with the same filter conditions.

### Ad hoc server-side aggregation

Use `POST /datasets/{id}/aggregate` with the same admin credentials as `query`. Embedded applications can call the same path through `Embedded::admin`. Any bounded or continuous dataset supports this read, including read-only opens. No profile change, storage migration or precomputed rollup is required.

Set `"profile": true` to include internal timings in microseconds. The HTTP response also reports serialization time and the response size before adding the profile. Use `"explain": true` alongside it to identify summary scans and raw replays. See [profiling fields and timing boundaries](telegraf-replay.md#timing-boundaries-and-profiling).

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
- A sample at time `t` belongs to `origin + floor((t - origin) / interval) * interval`. By default the output contains occupied buckets in time order. Only samples inside the range contribute to partial edge buckets. The first bucket can start before the requested range or before the epoch.
- [Percentiles, standard deviation and reset-aware counter measures](queries.md#percentiles-and-reset-aware-counters) read raw samples. Use [calculated fields, gap filling and comparison windows](queries.md#calculate-fill-and-compare) to turn aggregate results into a chart.
- `avg`, `sum`, `min` and `max` accept integer and floating-point fields. Integer sums and extrema preserve exact integer values. Averages and floating sums use double precision. An integer result outside the JSON integer range from signed 64-bit minimum to unsigned 64-bit maximum or a nonfinite floating sum returns HTTP 400.
- `count`, `first` and `last` work with every field, including decimal strings, JSON and timestamps. All operations ignore nulls. A bucket containing only nulls for that field returns zero for its count and null for the other measures. `["count","*"]` counts all rows. First and last use sample time, with insertion order breaking ties.
- Measures appear in request order. Each label is the operation followed by an underscore and field name. The row count uses `count_all`. Duplicate labels and unknown options are errors.
- Each request can select 1–64 measures and return up to 100,000 occupied buckets and 500,000 measure values. The selected variable-length first/last values have a 32 MiB JSON budget. Exceeding these bounds returns HTTP 400. Increase the interval or narrow the request. The raw read limit does not cap the number of input rows.

By default, aggregation combines all rows of the selected table into one series. Add [group_by](#multidimensional-rollups) for a separate result per dimension tuple. It reads a snapshot including pending rows, skips unrelated blocks by time, and only decompresses time and selected fields. Calendar containers validate the full compressed block against the index. Generation segments validate each selected column. Regular ascending timestamps allow direct calculation of row offsets. Neither operation creates a cache or writes additional data. For a recurring dimension breakdown at a configured resolution, use `query` with the rollup declared in the profile. It can read precomputed summaries and avoid scanning raw samples.

### Integer scan statistics

The SQL and native aggregate readers can reuse exact integer counts and sums from complete spans of immutable blocks. For example, a chart grouped by a text column can serve later equality, membership and prefix filters on that column. A frequency table can serve new numeric ranges. A combined filter can reuse counts for the same text conditions when the numeric threshold changes. A different bucket width can reuse subtotals only if it preserves each stored interval intact.

Pending rows and clipped edge blocks are evaluated separately. A deletion mask, schema change or file modification changes the span identity. Index pages are read and checked against their digest on every traversal, including when a parsed page is available. The process shares a disposable cache for these pages and statistics. Its accounting limit is the smaller of 12 MiB and 1/256 of the process memory limit. It is populated by reads, cleared on memory pressure and never persisted. This budget excludes active reader scratch and results. The first request may need to read every relevant block.

For a single bucket over one int32 or int64 measure, compatible plans can use exact bins for persisted values between 0 and 65,535 inclusive. The same bins serve count, sum, min, max, average and interpolated percentiles. Nulls only contribute to `COUNT(*)`. Pending outliers use the sample budget. Wider or negative persisted values, multiple measures and unsupported filter shapes can require the general reader. Use a floating-point fraction such as `["percentile","duration_ms",0.95]` for interpolation. The existing integer-percentage request `["percentile","duration_ms",95]` retains its [nearest-rank semantics](queries.md#percentiles-and-reset-aware-counters).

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
- The example reads raw samples from the partial first and last hours. Complete hours can use summaries. Late writes or interruptions may require a raw replay of individual buckets. Uncovered fields, incompatible intervals and queries without any complete compatible buckets use raw data.
- New aggregate and grouped summaries store the earliest and latest non-null sample per configured numeric field. Each sample keeps its original timestamp and numeric bits, including unsigned integers and signed zero. Only queries requesting `first` or `last` read the compressed sample data. Ties follow raw order, taking the earliest occurrence for `first` and the latest for `last`.
- Older summaries remain readable. For `first` and `last`, the engine replays affected buckets from raw data when samples are missing or a tie across grouped keys cannot be resolved. If retention removed required raw rows, the query returns HTTP 409. Use `consolidate_grouped` on eligible historical periods while raw data is available to accelerate existing grouped history. See the [Home Assistant measurements](benchmarks/first-last.md).
- `"explain":true` executes the query and adds `plan`. Its `interval` is the chosen level in table ticks or null when no rollup level is selected. `summary_blocks` and `raw_blocks` count persisted blocks read. `stats_blocks` counts blocks answered from [exact metadata](continuous-storage.md#raw-block-metadata). `replayed_buckets` counts buckets that needed exact recomputation. `full_raw_fallback` indicates a switch to an entire raw scan after examining summaries. For a forced raw scan use both `"use_rollups":false` and `"use_block_stats":false` on an unchanged snapshot.

Materialization adds work at flush and stores extra streams. The database never creates new levels during reads. Use a small set of recurring resolutions. See [storage compatibility and conversion](operations.md#compatibility-matrix) before enabling this profile.

### Multidimensional rollups

Use `group_by` on the aggregate endpoint for one row per occupied time bucket and dimension tuple. This works on existing datasets. For recurring queries, add `grouped_rollups` when creating a continuous dataset. The writer publishes grouped summaries atomically with the corresponding raw rows. The example uses a fresh dataset ID and timestamps in milliseconds.

```sh
post_dataset create '{
  "version":1,"lifecycle":"continuous",
  "tables":{"requests":[["time","timestamp_ms",false],
    ["scenario","text",false],["transaction","text",true],["sampler","text",false],
    ["duration_ms","int32",true],["failure","int32",false]]},
  "settings":{"flush_ms":60000,"flush_rows":100000,"flush_bytes":67108864},
  "grouped_rollups":{"requests":{
    "dimensions":["scenario","transaction","sampler"],
    "fields":["duration_ms","failure"],"intervals":[3600000,86400000]}}
}'
post_dataset append '{
  "table":"requests","rows":[
    [1000,"cart","pay","submit",100,0],
    [2000,"cart","pay","submit",300,1],
    [3000,"cart",null,"submit",200,0]]}'
post_dataset flush '{}'
post_dataset aggregate '{
  "table":"requests","start":0,"end":3600000,"interval":3600000,
  "group_by":["scenario","sampler"],
  "aggregates":[["count","*"],["sum","failure"],["avg","duration_ms"]],
  "explain":true
}'
```

The example combines both transactions. The result columns are `time`, `scenario`, `sampler`, `count_all`, `sum_failure` and `avg_duration_ms`. The only row is `[0,"cart","submit",3,1,200.0]`. To see separate transactions, add `transaction` to `group_by`. A null key and an empty string identify different groups.

- Each table can declare one dimension list and one or more numeric fields. The combined width must be at most 62. The same interval and origin rules apply as for `aggregate_rollups`. Global levels can coexist with grouped levels and use different intervals or measurements.
- Dimensions can be text, booleans, signed or unsigned integers, UUIDs or UUIDv7 values. Each dimension must occur once. The result lists dimensions in request order before the aggregate values. Rows are ordered by bucket and then by encoded tuple.
- A query can select a subset of the configured dimensions in any order. The planner chooses the largest compatible level for complete buckets. It merges sums and non-null counts for weighted averages. Pending rows and incomplete edges are read directly. Unconfigured dimensions or measures, and incompatible intervals fall back to raw data. When merging floating-point fragments would risk changing rounding or the sign of zero, the engine can replay the raw window. Use `explain` and `use_rollups` to check the plan.
- A query can return at most 100,000 occupied bucket/tuple pairs and 500,000 dimension and measure cells. Keys and variable-length first/last selections share a 32 MiB budget. Split large dashboards by time or use fewer dimensions. A dimension such as a unique request ID can produce nearly one summary per sample.
- A nonempty grouped profile selects [dataset storage version 4](operations.md#compatibility-matrix). Adding a materialized level to existing data requires a new dataset and replay. Reading with `group_by` leaves storage unchanged.

### Reading fragmented grouped rollups

With `explain` enabled, `replayed_buckets` counts output buckets needing raw input for exact aggregation. For grouped calendar queries on supported integer and float64 measures, the reader selects blocks intersecting those buckets and any incomplete edges in one traversal per worker. A block can span gaps, so the reader also checks each selected timestamp. The 64-range fallback remains for paths that require separate seeks. If every bucket needs replay, `full_raw_fallback` can still be true.

Workers split eligible scans at output bucket boundaries and preserve storage order within each bucket. A dimension fixed by equality stays in the output at its requested position. Its value is known after filtering, so the key reader can omit that column. The plan reports `scan_workers`, `raw_blocks` and `pruned_blocks`. Parallel workers can visit the same physical block at a partition boundary.

Grouped writes can reduce multiple physical blocks together within the existing 4 MiB grouping budget. On reads, a short constant-valued fragment of a fully identified series can continue the running sum by adding its original value repeatedly. Mixed fragments still require replay when the exact prior sum cannot be established. This optimization does not rewrite existing files.

### Consolidating a historical grouped level

After a fragmented backfill, inspect `explain` for repeated raw replay on otherwise aligned sums and averages. An administrator can rebuild a single configured grouped interval from the published raw samples in one calendar period. This example uses hourly buckets on a microsecond table for November 2026.

```http
POST /datasets/homeassistant/compact
Content-Type: application/json
Authorization: Bearer <admin-token>

{"confirm":true,"consolidate_grouped":{"table":"states","period":202611,"interval":3600000000}}
```

- Specify `YYYYMM` for a month or `YYYY00` for a year as an integer. The interval is in table ticks, must divide one UTC day and must align with midnight. The grouped level must already exist.
- Flush the backfill first. Schedule a quiet period and allow space for a second copy of the entire partition. The operation holds the flush lock, so ingestion can experience backpressure. Readers keep using their pinned snapshots. Each request rewrites that period, even when repeated.
- The server refuses unresolved deferred summaries, shards with deletion masks, and incomplete raw coverage. Each UTC day is reduced separately with a 128 MiB group budget. A budget or coverage failure aborts publication.
- The reducer processes samples in storage order, preserving floating-point addition order and null counts. Other streams, including other grouped intervals, retain their original compressed payloads. The response includes `raw_rows`, `summary_rows`, `bytes_published` and `bytes_retired`.
- Check results against `use_rollups:false` on an unchanged window. For best coverage, group by all dimensions or fix omitted dimensions with equality filters. Late writes may fragment a bucket again. Reclaim old files only through the [offline purge procedure](selective-delete.md) after stopping readers.

The same summaries support `sum`, `avg`, `min`, `max`, `count` of a field, `count` of `*`, `delta` and `rate`. A field count excludes nulls. A row count includes them. See the [benchmark and correctness checks](benchmarks/grouped-replay.md).

### Aggregate predicates and counter ranges

An aggregate may supply 1–32 ANDed `filters` with or without `group_by`.
For example, to group by host while filtering a separate interface dimension, use
`"group_by":["host"],"filters":[["interface","ne","lo"],["interface","not_starts_with","veth"]]`.
Use `eq`, `ne`, `in` and `not_in` for typed values and lists. Text also supports
`starts_with`, `not_starts_with`, `ends_with` and `regex`. Numeric comparisons
use `gt`, `gte`, `lt` and `lte`. See [filter limits and retention](selective-delete.md).
These predicates exclude nulls. Use `["column","is_null"]` or `["column","is_not_null"]`
for presence checks on any non-time column. Use start and end for time bounds.
Grouped summaries must include all predicate columns as dimensions. Otherwise the engine reads raw rows.

For a numeric counter, `["delta","bytes_recv"]` computes max minus min within
each bucket, subtracting integer extrema before floating-point conversion.
`["rate","bytes_recv"]` divides that range by the full requested interval
in seconds, including at clipped edges. Both return null without a non-null
sample and zero for one sample. A reset inside a bucket can overstate traffic.
For reset-aware totals use ordered samples with a preceding sample and sum positive changes.

### Dictionary responses for raw queries

The server accepts `"format":"dictionary"` for raw `query` requests. This option is useful for repeated tags and integer values. It preserves the same rows as the ordinary projection, including nulls, time ordering and hidden filter columns. Filter-only values are excluded from the response.

```json
{"columns":["time","state"],"data":[[1,2,3,4],["a",null]],"codes":[null,"AAEBAA=="]}
```

For each column `i`, if `codes[i]` is null, use `data[i]` directly. Otherwise decode standard Base64 into unsigned bytes. Each byte gives the zero-based index into that column's `data[i]`. Here the codes are 0, 1, 1, 0, giving `["a",null,null,"a"]`. Dictionary IDs only apply within one response. A column can switch between plain and dictionary encoding from one response to the next. Preserve integer precision when decoding both forms.

### Columnar responses

Both `query` and `aggregate` accept `"format":"columnar"`. Omitting the option
or using `"format":"rows"` keeps the original response. Column names, aggregate
order, timestamp units, nulls and numeric types are unchanged. Use a parser
that preserves 64-bit integers. For `query`, `data[i]` contains the complete
column named by `columns[i]`, including for legacy interval queries.

For `aggregate`, the result uses a sparse time and group index. For example,
the following represents three observations across two times and two hosts.

```json
{
  "columns":["time","host","avg_load"],
  "times":[0,60],
  "offsets":[0,2,3],
  "groups":[["a"],["b"]],
  "group_ids":[0,1,1],
  "values":[[12.5,null,14.0]]
}
```

For time index `i`, iterate `j` from `offsets[i]` up to but excluding
`offsets[i+1]`. Each row contains `times[i]`, the dimension tuple
`groups[group_ids[j]]` and entry `j` from each array in `values`.
IDs are local to the response. A null value occupies a cell. An absent group
has no cell. Ungrouped results use the empty tuple. An empty result has
`offsets:[0]` and one empty values array per aggregate. See
[the expansion and parity benchmark](../tools/bench_columns.py).

### Aligning background flushes to rollups

Set `"align_rollups":true` inside `settings` when creating a continuous
dataset with automatic aggregate or grouped rollups. It defaults to false.
Readers must support the new profile option before opening an opted-in dataset.
The on-disk block layout is unchanged.

At a row or byte trigger, the writer keeps the last bucket of each table in
memory and publishes the earlier rows and their summaries together. It uses
the widest grouped interval and its origin, or the widest global interval
when no grouped levels exist. Smaller intervals benefit when boundaries coincide.
Rows stay visible to queries. A retained request keeps its original age and
its full byte charge until the last row is persisted.

This works best with ordered samples and a threshold large enough for multiple
buckets. If no complete prefix is available, the writer flushes to make progress.
Interleaved late data can force a normal flush. Calendar splits, block limits,
age triggers, shutdown and explicit flushes may still fragment a bucket.
Inspect `plan.replayed_buckets` and `plan.raw_blocks` with `"explain":true`.

Rollup alignment requires `durable_writes` to be disabled. A batch that crosses the boundary can be
published in parts. A crash before a successful explicit flush can leave only
the earlier part persisted. There is no write-ahead log or automatic retry
deduplication. Use an explicit flush for a durability barrier.

## Materialize completed windows

Create the target tables in the profile. Place a file named `windows.json` in the dataset directory before the writer opens it. The example uses a sample Unix timestamp in microseconds. Choose the first aligned window that still needs to be produced.

```json
{
  "start_us": 1800000000000000,
  "width_us": 300000000,
  "delay_us": 180000000,
  "rules": [
    {
      "source": "cpu",
      "target": "cpu_5m",
      "dimensions": ["host"],
      "present": "usage_idle",
      "metrics": [["avg", "usage_idle"], ["min", "usage_idle"]]
    }
  ]
}
```

Source and target tables use microsecond timestamps. Output columns are the start of the half-open window, text dimensions in order, then one column per metric. Rules can filter by exact text `matches` or require a non-null `present` field. Aggregates ignore nulls and support `avg`, `min`, `max` and `delta` (maximum minus minimum). The writer checks column types when opening the dataset. Use numeric inputs and outputs. Averages require a float32, float64 or decimal target, even when the input is integral. For min, max and delta, use integer targets only when every result is integral and fits the target range. Keep each source window within raw query limits and each output within one append batch. Each rule needs a distinct target that is never a window source.

After the configured delay the maintenance worker flushes the dataset and advances `windows-through.json`. This can shorten the buffered write interval. Status exposes `windows.through_us` and `windows.error`. Recovery checks previously written results and stops at a conflicting window. A `windows.paused` file in the same directory holds processing during migrations. Remove it once raw data has been verified. Data arriving after finalization stays available in raw tables and requires separate reconciliation for closed windows.

For monitoring servers where floating-point approximation is acceptable, `BREAKTEST_DB_APPROXIMATE_DECIMAL=1` enables decimal arithmetic in ad hoc aggregate queries via float64. This applies to the whole process and can lose precision for large counters. Stored decimal values and decimal window calculations retain their own precision.

## Local calendar days and counter endpoints

For day boundaries in an IANA zone send the following aggregate request on a seconds table. This Amsterdam spring day spans 23 hours. Timestamps remain UTC ticks and ranges are half-open.

```json
{"table":"states","start":1743289200,"end":1743372000,
 "calendar":"day","timezone":"Europe/Amsterdam",
 "aggregates":[["counter_delta","kwh"],["count","*"]]}
```

The two fields replace the fixed interval, origin and point budget. Rates use the actual length of each civil day, including 23- and 25-hour days. The result labels each occupied day by its local midnight in epoch ticks. Clipped days include only requested samples. Existing weighted aggregates keep their within-bucket sampling rules. Compatible aligned summaries can serve complete intervals. Calendar mode supports groups, filters and panels. Omit fill, calculations, comparisons and distribution. A range can cover at most 100,000 days. Repeated midnights use the earliest occurrence. A nonexistent midnight returns an error.

`counter_delta` subtracts the first non-null numeric sample from the last by timestamp. An empty field returns null and a single value returns zero. Decreases remain negative. Integer subtraction precedes conversion to JSON and out-of-range results are rejected. Existing `delta` computes maximum minus minimum. Use `increase` for reset-aware counters.

## Ordered transforms and interpolated aggregates

On a table with numeric `usage` and text `host`, send the following body to the table's `query` route. The response includes `difference_usage`. The first observation for each host has no predecessor and returns null.

```json
{"table":"cpu","start":0,"end":2000,
 "transforms":[{"field":"usage","op":"difference","partition_by":"host"}]}
```

Use `difference`, `non_negative_difference`, `derivative`, `non_negative_derivative`, `elapsed`, `increase`, `running_integral`, `cumulative_sum`, `moving_average` or `exponential_moving_average`. Set `period` for a moving average and `unit` for a time-based operation. See the [SQL equivalents](sql.md#ordered-functions).

For an interpolated percentile use a floating-point fraction such as `["percentile","usage",0.95]` on the analytical aggregate route. Write `0.0` or `1.0` for the endpoints. Existing dataset requests with integer percentages such as `["percentile","usage",95]` retain nearest-rank behavior. The [query reference](query-reference.md) distinguishes SQL-created tables from existing JSON datasets.
