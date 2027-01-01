# Application schemas and storage settings

For a walkthrough, start with [Your first dataset](first-dataset.md) and [Query methods](queries.md).

## Performance runs

Engine owns `crates/bt-writer-db/src/run-profile.json`. Enterprise owns `backend/src/run-profile.json`. The process creating the run sends its compiled-in definition once to `POST /profiles/create` alongside `run_id`, `source_tokens` and `origin_us`. Load generators keep sending their existing compressed binary batches.

The bounded `breaktest-db-v1` adapter checks all seven ordered input layouts against the native reader and writer contract before creating any files. Each column declares its name, storage type and nullability. An incompatible declaration fails with HTTP 400. The DB retains the specialized codecs, derived tables, summaries and queries. A new native column needs a compatible adapter and producer change. A new independent table can use a generic dataset today. Generic datasets are separate from portable run bundles.

Both products start with 10-second blocks, 10-second checkpoints, a 512 MiB checkpoint exposure threshold, a 512 MiB block buffer setting and 2 seconds of grace. Settings resolve into the existing run configuration. There is no profile lookup per sample, extra journal, synchronous acknowledgement requirement or schema copy in the sealed bundle.

**Enterprise owns retention.** Neither profile sets a TTL. Unknown fields such as raw and error retention are rejected. The Enterprise cleanup job still decides which customer, which data and which tests are eligible, including exclusions. Flushing, summarizing and sealing never authorize pruning.

Roll out the DB first, then update the application dependency pins once a DB revision is published. Legacy clients can still call `/runs/create`. The new clients permit that fallback only for the original profile and the old DB's specific missing-route response. A changed profile requires a compatible service.

## Generic datasets

Use the [installation environment](install.md#check-readiness) over HTTP or the embedded admin method. The example uses a new ID under the storage root. IDs and table and column names accept 1–64 lowercase ASCII letters, digits or underscores. The application must enforce tenant access and choose distinct IDs. Each dataset has one writable owner and an immutable version 1 profile.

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

### Parallel compression

For calendar-based continuous storage, the writer can compress independent raw blocks in parallel when a flush contains at least 8,192 rows in multiple blocks for the same table and consecutive calendar partition. Smaller sections use the flush thread alone. The writer appends blocks in input order and publishes the index and rollups together. A failed write leaves the previous catalog visible.

Set the process environment variable `BREAKTEST_DB_CONTINUOUS_WORKERS` to control the number of compression threads per active flush, including the flush thread. The default uses up to three threads and leaves one CPU available for ingestion when possible. Set it to `1` for serial compression. The maximum is eight or the number of CPUs available to the process, whichever is smaller. Extra workers use additional CPU and temporary memory for one block each. Concurrent flushes share the host CPU budget.

Changing this setting leaves the storage profile and format version unchanged. The same blocks produce the same encoded bytes. Automatic flush boundaries can move under load as the writer drains faster. Performance runs and legacy generation storage use their existing writers.

### Ingestion and queries

**By default, an accepted append is in memory.** Calendar datasets can opt into a [durable write-ahead log](telegraf-live.md) with `settings.durable_writes`. The worker schedules a flush when the oldest row reaches the configured age or a row or byte threshold is crossed. These are triggers, not hard memory or persistence bounds. A crash can lose pending data, especially if storage stalls. Backlog or write failure can return HTTP 429. Inspect status and retry the flush after correcting the cause. A bounded dataset also supports `post_dataset seal '{}'` to flush and close it to further appends.

Queries include pending rows. Use `start` inclusive and `end` exclusive for bounds in the declared table ticks, with `interval` for a configured rollup. The aliases `start_us`, `end_us` and `interval_us` always mean microseconds. Conversion must be exact and fit the target unit. Use one pair of bounds. Omit the interval for raw rows. Returned times are always in table ticks. For nanoseconds and other large integers use a lossless JSON client. Each table may summarize one numeric field per required text dimension at up to eight intervals. Each larger interval must be a multiple of the previous one. Buckets align to zero. The query combines count, sum, min and max across flushes, including late arrivals, and computes the average from sum and count. Sums use double precision. Partial buckets read raw data.

Each flush of a new continuous dataset appends immutable blocks and publishes the committed file lengths and index roots in `catalog.bt`. Older generic datasets continue using generations until an administrator explicitly upgrades them. Bounded datasets keep generation storage. There is no automatic expiration. Include `--offline-include-host-metrics` for generic datasets in offline backups. A run bundle alone does not include them.

See [performance verification](schema-benchmark.md) for the comparison with the two application pins.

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
- A sample at time `t` belongs to `origin + floor((t - origin) / interval) * interval`. The output contains occupied buckets in time order. Only samples inside the range contribute to partial edge buckets. The first bucket can start before the requested range or before the epoch.
- `avg`, `sum`, `min` and `max` accept integer and floating-point fields. Integer sums and extrema preserve exact integer values. Averages and floating sums use double precision. An integer result outside the JSON integer range from signed 64-bit minimum to unsigned 64-bit maximum or a nonfinite floating sum returns HTTP 400.
- `count`, `first` and `last` work with every field, including decimal strings, JSON and timestamps. All operations ignore nulls. A bucket containing only nulls for that field returns zero for its count and null for the other measures. `["count","*"]` counts all rows. First and last use sample time, with insertion order breaking ties.
- Measures appear in request order. Each label is the operation followed by an underscore and field name. The row count uses `count_all`. Duplicate labels and unknown options are errors.
- Each request can select 1–64 measures and return up to 100,000 occupied buckets and 500,000 measure values. The selected variable-length first/last values have a 32 MiB JSON budget. Exceeding these bounds returns HTTP 400. Increase the interval or narrow the request. The raw read limit does not cap the number of input rows.

By default, aggregation combines all rows of the selected table into one series. Add [group_by](#multidimensional-rollups) for a separate result per dimension tuple. It reads a snapshot including pending rows, skips unrelated blocks by time, and only decompresses time and selected fields. Calendar containers validate the full compressed block against the index. Generation segments validate each selected column. Regular ascending timestamps allow direct calculation of row offsets. Neither operation creates a cache or writes additional data. For a recurring dimension breakdown at a configured resolution, use `query` with the rollup declared in the profile. It can read precomputed summaries and avoid scanning raw samples.

### Numeric statistics

Use the existing dataset `aggregate` endpoint with ordinary operation and field pairs.

```json
{
  "table": "readings",
  "start": 0,
  "end": 86400000000000,
  "interval": 3600000000000,
  "group_by": ["measurement"],
  "aggregates": [["variance", "value"], ["stddev", "value"], ["median", "value"],
                 ["min", "value"], ["min_time", "value"], ["max", "value"], ["max_time", "value"]]
}
```

The example uses nanoseconds. All seven measures skip nulls and return null
for a group with no numeric samples. `variance` and `stddev` are sample
statistics (aliases `var_samp` and `stddev_samp`), returning null for a single
sample. `var_pop` and `stddev_pop` use population statistics and return zero
for a singleton. `min_time` and `max_time` return the earliest sample time
tied at the corresponding extreme. Integer comparisons preserve all 64 bits.

Use `["percentile","value",0.95]` for an exact, linearly interpolated P95. The result column is `p95_value`. Fractions must be JSON numbers in [0, 1]. Each column shares one sample buffer per group across requested ranks, including median. The percentile limit is one million non-null samples across fields and groups. Percentiles use the same projected reader as SQL.

`["first_time","field"]` and `["last_time","field"]` return table ticks for the first and last non-null observation. They pair with `first` and `last` and reuse the winning sample even when fields have different null patterns. Null-only groups return null.

Moments and extrema use constant space per group. Exact `median` retains
non-null float64 values and selects the middle rank or averages the two
middle ranks. Allocated sample capacity shares the 32 MiB aggregate budget
with variable-length selectors and group keys. Narrow the time range if a
query exceeds this limit. These measures require raw observations and bypass
existing rollups, including when mixed with ordinary measures.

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

### Exact block totals

New indexed raw blocks with at least 512 rows can store an exact row count and sums for integer columns without nulls whose block sums fit in a signed 64-bit integer. Unfiltered counts, sums and averages without grouping dimensions can use those totals when an entire block lies inside one requested time bucket. Large parallel scans decide separately for each block. They decode blocks that cross bucket boundaries, cover partial ranges or lack a required total. Small or serial scans can use totals for a single bucket when all intersecting blocks qualify. Both paths merge pending rows. Existing data needs no conversion.

With `"explain":true`, `plan.stats_blocks` appears when the reader uses block totals. These statistics are independent of time rollups. To compare with a decoded scan on the same snapshot, pass both `"use_rollups":false` and `"use_block_stats":false` to the JSON aggregate endpoint.

Set `BREAKTEST_DB_BLOCK_STATS=0` to omit totals from newly written blocks. Independently, `BREAKTEST_DB_COLUMN_INTEGRITY=0` omits the optional header digest. With a header digest, parallel projected scans verify the block layout and each decoded column. Without it they verify the full block. Queries that use only totals read the index and do not verify the raw payload.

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
- A query can select a subset of the configured dimensions in any order. The planner chooses the largest compatible level for complete buckets. It merges sums and non-null counts for weighted averages. Pending rows and incomplete edges are read directly. First/last, unconfigured dimensions or measures, and incompatible intervals fall back to raw data. When merging floating-point fragments would risk changing rounding or the sign of zero, the engine can replay the raw window. Use `explain` and `use_rollups` to check the plan.
- A query can return at most 100,000 occupied bucket/tuple pairs and 500,000 dimension and measure cells. Keys and variable-length first/last selections share a 32 MiB budget. Split large dashboards by time or use fewer dimensions. A dimension such as a unique request ID can produce nearly one summary per sample.
- A nonempty grouped profile selects [dataset storage version 4](operations.md#compatibility-matrix). Adding a materialized level to existing data requires a new dataset and replay. Reading with `group_by` leaves storage unchanged.

### Aggregate predicates and counter ranges

An aggregate may supply 1–32 ANDed `filters` with or without `group_by`.
For example, to group by host while filtering a separate interface dimension, use
`"group_by":["host"],"filters":[["interface","ne","lo"],["interface","not_starts_with","veth"]]`.
Text supports case-sensitive `eq`, `ne`, `starts_with`, `not_starts_with`, `in` and `not_in`. Membership takes 1–1,024 strings, for example
`["hostname","in",["host_1","host_3"]]`. Aggregate filters also accept `in` and `not_in` on signed and unsigned integer fields with 1–1,024 integer literals, such as `["metric_id","not_in",[107,179,183,300]]`. Values outside the field's range never match. Both membership operators exclude nulls. Use `["column","is_null"]` or `["column","is_not_null"]`
for presence checks on any non-time column. Use start and end for time bounds.

Raw `query` and `aggregate` both accept `lt`, `le`, `gt`, `ge`, `between` and `not_between` on signed integers, unsigned integers, float32 and float64. Supply integer bounds for integer fields. Both range operators exclude nulls. `between` includes both endpoints and `not_between` selects values strictly below the lower bound or above the upper bound. Bounds stay in the supplied order.

For example, to count and average readings outside the range 10 through 20, use the following aggregate request. Change `not_between` to `between` to include only that range.

```json
{
  "table": "readings",
  "start": 0,
  "end": 86400000000000,
  "interval": 86400000000000,
  "filters": [["value", "not_between", [10, 20]]],
  "aggregates": [["count", "*"], ["avg", "value"]]
}
```

For a half-open range, use `"filters":[["metric_id","ge",100],["metric_id","lt",200]]`. On indexed data the aggregate profile reports `numeric_skipped_blocks` when cached bounds exclude blocks before reading them.

Builds with the `patterns` feature (included by `sql`) also accept `like`, `ilike`, `regexp` and the corresponding `not_like`, `not_ilike` and `not_regexp` for text on both endpoints. For example, `["name","regexp","^PV-"]` finds names starting with PV-. The [SQL pattern rules](sql.md#text-patterns) apply.
Grouped summaries must include all predicate columns as dimensions. Otherwise the engine reads raw rows.

For a numeric counter, `["delta","bytes_recv"]` computes max minus min within
each bucket, subtracting integer extrema before floating-point conversion.
`["rate","bytes_recv"]` divides that range by the full requested interval
in seconds, including at clipped edges. Both return null without a non-null
sample and zero for one sample. A reset inside a bucket can overstate traffic.
For reset-aware totals use ordered samples with a preceding sample and sum positive changes.

### Selecting rows and time buckets

On the raw `query` endpoint, omit the interval and use up to 32 ANDed
`filters` with the same text comparisons, text membership tests and numeric ranges as aggregates. For example,
`"filters":[["hostname","eq","host_1"],["usage_user","gt",90]]` excludes nulls
and values equal to 90. Add `"latest_by":["hostname"]` to return the complete
latest matching observation for each value of one text column. Null keys form
one group. The last encountered row wins timestamp ties. Both options apply
before the raw output cap.

On indexed datasets, SQL and native JSON reads can evaluate filters against
individual columns before constructing complete rows. Numeric predicate reads learn bounded per-block minima and maxima for later queries. Full blocks in time aggregations can reuse a compact list of bucket transitions. These in-memory caches require no changes to stored data or ingestion. For `latest_by`, the
engine tracks the winning row per key and then fetches the blocks containing
those rows. A narrow time range still saves work, especially for absent values.
See the [Domoticz query benchmark](benchmarks/domoticz-queries.md) for
equivalent SQL and JSON examples.

On `aggregate` without `group_by` or `filters`, use `"order":"desc","limit":5`
for the last five occupied time buckets. The default order is `asc`. The limit
accepts 1–100,000 and controls output after aggregation. The normal scan and
bucket budgets still apply.

### Text block skipping

SQL, raw JSON `query` and JSON `aggregate` share a small in-memory index for
text conditions on raw container blocks. The first filtered read verifies the
block and examines its text column. It can skip decoding the other columns.
Later queries can skip reading the entire leaf, even when the filter value
changes. A restart, eviction or memory pressure can cause a fresh lookup.
Existing databases need no migration or extra files.

Each entry represents one column of one block, keyed by the full block
checksum and column position. The engine retains at most four distinct values
and 96 bytes of text per entry. Null and the empty string are distinct.
The process shares up to 24,576 entries, scaled down under smaller memory
limits. Incomplete dictionaries fall back to ordinary filtering. A mixed
SQL `OR` can only exclude a block if every branch rules it out. Pending rows
and older segment formats still use the existing read path.

Set `"explain":true` on an aggregate to see `plan.text_skipped_blocks` when
blocks were excluded. This counts blocks eliminated from aggregation,
including those whose text column was checked on the first read.
`raw_blocks` counts those passed to the raw aggregate reader. See the
[timings and resource measurements](benchmarks/domoticz-text-skipping.md).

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
[the expansion and parity benchmark](../tools/grafana/bench_columns.py).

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

## Ordered transforms and interpolated aggregates

Use `transforms` on a raw `query` to append columns after filtering and time ordering. The existing row shape is unchanged when omitted. Each transform reads an original numeric column. Optional `partition_by` names a single column. Optional `as` replaces the default operation_field label.

```json
{"table":"power","start_us":0,"end_us":90000000,"transforms":[
  {"op":"derivative","field":"watts","partition_by":"meter","unit":"1s","as":"change_per_second"},
  {"op":"moving_average","field":"watts","partition_by":"meter","period":3}
]}
```

See [ordered functions](sql.md#ordered-functions) for operations, units and null handling. Use up to 16 transforms and 500,000 transform cells. Raw transforms cannot read rollup intervals.

The row-oriented `aggregate` endpoint accepts `fill` with `"linear"`, `"previous"`, a number or JSON null. Omit it for sparse output. Supply a finite time range and omit order and limit. Buckets align to the existing signed origin. Interpolation only bridges numeric observations within a series. Dense output is limited to 100,000 rows and 500,000 cells.

```json
{"table":"power","start_us":0,"end_us":90000000,"interval_us":10000000,"origin_us":5000000,"group_by":["meter"],"aggregates":[["avg","watts"]],"fill":"linear"}
```
