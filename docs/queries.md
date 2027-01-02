# Query methods

[Find an interface, route or function](query-reference.md) · [Migrate InfluxDB 1.8](influx-18-migration.md)

See [Discrete and irregular telemetry](telemetry.md) for historical frequencies, time-weighted queries, shared dashboards and storage inspection.

Use the [checkout dataset](first-dataset.md) for the examples below. In a new shell, restore the [admin helper](install.md#check-readiness), set `dataset_id` to your saved ID and define `dataset() { admin "datasets/$dataset_id/$1" "$2"; }`.

The filtered pages, new measures and comparisons below require 0.4.0 or later. Check your [container version](docker.md#run-directly-from-docker-hub) if a request reports an unknown option.

## Pick a method

| Question | POST path | Body |
| --- | --- | --- |
| What did the application write? | `/datasets/{id}/query` | Table and time range |
| [Which successful requests were slowest?](#filter-and-page-raw-rows) | `/datasets/{id}/query` | `filters`, `columns`, `order_by`, `limit` and `offset` |
| [What is P95?](#percentiles-and-reset-aware-counters) | `/datasets/{id}/aggregate` | One interval and a percentile measure |
| [Did the error rate change?](#calculate-fill-and-compare) | `/datasets/{id}/aggregate` | `calculate`, `fill` and `compare` |
| [How do two runs differ?](runs.md#compare-two-runs) | `/runs/{id}/compare` | Baseline run ID, two windows and a bucket width |
| What is the average per route? | `/datasets/{id}/aggregate` | Add an interval, measures and optional `group_by` |
| What are the stored statistics per meter? | `/datasets/{id}/query` | Add an interval declared in `rollups` |
| What is the P95 of a BreakTest run? | `/runs/{id}/query` | [Use pooled_timings](runs.md#read-the-final-p95) after sealing |
| How busy was a generator? | `/host-metrics/query` | Stream, window and bucket width |
| Which synthetic checks ran? | `/monitoring/{customer}/records` | Stream, columns and limit |

## Read individual rows

```sh
dataset query '{"table":"checkout","start":1000,"end":2000}'
```

```json
{
  "columns":["time","route","duration_ms","failed"],
  "rows":[[1000,"/pay",300,0],[1500,"/pay",null,1]]
}
```

Match each value to the column at the same position. Use adjacent windows such as [0, 1000) and [1000, 2000) to avoid counting the boundary twice.

## Filter and page raw rows

Find the slowest successful checkout samples and return just the route and duration.

```sh
dataset query '{
  "table":"checkout","start":0,"end":2000,
  "columns":["route","duration_ms"],
  "filters":[["failed","eq",0],["duration_ms","gte",100]],
  "order_by":["duration_ms","desc"],"limit":20,"offset":0
}'
```

The response contains `"rows":[["/pay",300],["/pay",120]]`. Change `limit` to 1 to return only the 300 ms request. Keep that limit and set `offset` to 1 for the 120 ms request. The first filter excludes the failed request.

The [same typed filters](selective-delete.md) apply to raw rows, aggregate inputs, distinct discovery and selective deletes. Conditions are ANDed. Omit filters to include every row. Use start and end for time bounds. The raw read includes pending rows and skips deleted rows.

- Output follows the requested column order. Filters and sorting can reference hidden columns. Omit columns to return all fields. Both rows and columnar formats work.
- Sort by one column, ascending (`asc`) or descending (`desc`). The default is ascending time. Nulls come last and ties preserve scan order. JSON and binary sort keys are unsupported.
- Offset skips matching rows after sorting. Use a positive limit with offset plus limit at most 100,000. Without an explicit limit the existing 100,000 matching row guard applies. For a limited time sort the reader skips blocks whose time bounds cannot improve the page. Overlapping ranges and equal timestamps remain eligible. Sorting by another field can still require a full scan. Each page takes a new snapshot, so page through a stationary range for consistent results.
- These options cannot be combined with a stored rollup interval on query. Use aggregate for filtered buckets.

### Read the latest row per key

The 0.5.3 candidate adds `latest_by` to raw dataset queries. For example, return the whole most recent observation per route in a half-open range.

```sh
dataset query '{
  "table":"checkout","start":1000,"end":2000,
  "columns":["route","time","duration_ms"],
  "latest_by":["route"]
}'
```

Specify one text column or declared text tag (for example `tag.route`). Filters run before selection. The result contains one physical row per distinct matching key, including a null key if present. A null field on the winning row stays null. For equal timestamps the last row in forward scan order wins. Output is sorted by key, null first. The key and time may be omitted from `columns`.

Omit `interval`, `order`, `order_by`, `limit` and `offset`. Narrow the query if it exceeds 100,000 keys or the 32 MiB retained-row budget. The persisted index scan also bounds key bytes at 8 MiB. Older servers may ignore `latest_by`. Use a matching server before relying on this option.

### Find the latest non-null observation

On builds with the Influx routing update, `"order":"desc"` is shorthand for `"order_by":["time","desc"]`. For example, find the most recent recorded payment duration at or before tick 1500.

```sh
dataset query '{
  "table":"checkout","start":0,"end":1501,
  "columns":["time","duration_ms"],
  "filters":[["route","eq","/pay"],["duration_ms","is_not_null"]],
  "order":"desc","limit":1
}'
```

This returns `"rows":[[1000,300]]`. The duration at tick 1500 is null. A range without a match returns an empty row list. For a strict cutoff at tick 1500 use `"end":1500`. To include a cutoff, add one **table tick** to it when representable. For example, add one microsecond for a `timestamp_us` column. Use the table's native units in `start` and `end`.

Use either `order` or `order_by`, never both. Time order defaults to `asc`. For a bounded descending query the database reads pending data first, then scans stored blocks in reverse. Once enough matching observations are found it skips blocks whose maximum timestamp is strictly older than the page boundary. Late data and timestamp ties can require reading more blocks. Use the longer `order_by` form with 0.5.0, which ignores the shorthand.

## Compare routes by second

```sh
dataset aggregate '{
  "table":"checkout","start":0,"end":2000,"interval":1000,
  "group_by":["route"],
  "aggregates":[["count","*"],["sum","failed"],["avg","duration_ms"]],
  "explain":true
}'
```

Read the result by column name. The time column gives the start of each bucket.

| time | route | count_all | sum_failed | avg_duration_ms |
| ---: | --- | ---: | ---: | ---: |
| 0 | /cart | 1 | 0 | 40 |
| 0 | /pay | 1 | 0 | 120 |
| 1000 | /pay | 2 | 1 | 300 |

The recorded duration for `/pay` rose from 120 to 300 ms. One of the two requests in the second bucket failed. There is no second row for `/cart` because no sample arrived.

Omit `group_by` to combine routes. Increase `interval` to 2000 for one bucket spanning both seconds. To calculate an overall average, aggregate the original samples or divide their total by the number of recorded durations. Averaging bucket averages gives small buckets too much weight when counts differ.

## Choose measures

```sh
dataset aggregate '{
  "table":"checkout","start":0,"end":2000,"interval":2000,
  "aggregates":[["min","duration_ms"],["max","duration_ms"],
                ["first","route"],["last","duration_ms"]]
}'
```

The row is `[0,40,300,"/cart",300]`. The last duration is 300 because the final request has a missing duration.

| Measure | Meaning |
| --- | --- |
| `["count","*"]` | Every row, including rows with missing values |
| `["count","field"]` | Rows with a value in that field |
| `avg`, `sum`, `min`, `max` | Numeric values only, skipping nulls |
| `first`, `last` | Earliest or latest non-null value by sample time, with insertion order breaking ties |

## Percentiles and reset-aware counters

For one latency distribution across the two seconds, request a single bucket. This example includes only successful requests.

```sh
dataset aggregate '{
  "table":"checkout","start":0,"end":2000,"interval":2000,
  "filters":[["failed","eq",0]],
  "aggregates":[["count","*"],["p50","duration_ms"],
                ["p95","duration_ms"],["stddev","duration_ms"]]
}'
```

The three recorded durations are 40, 120 and 300 ms. The median is 120 ms and P95 is 300 ms. Use a single bucket for the full range when you need an overall percentile. Averaging the per-second percentiles gives a different result.

On aggregate, use `["percentile","duration_ms",95]` or `["p95","duration_ms"]` for the nearest-rank P95 per occupied bucket and group. Integer percentiles 0–100 are supported, including p50, p90, p95 and p99 shortcuts. Median uses p50. Use `["stddev","duration_ms"]` for population standard deviation. Null samples are skipped.

For cumulative counters use `["increase","bytes_recv"]` or `["counter_rate","bytes_recv"]`. Group by the complete series identity, such as host and interface. Each group starts at its first non-null sample in the requested window. The first sample contributes zero. Each subsequent change belongs to the later sample's bucket, including across gaps. A drop counts as a reset to zero followed by the new reading. Negative counters are rejected. Counter rate divides by the full bucket width in seconds, without extrapolation. Existing delta and rate keep their range-based behavior.

These measures require raw integer or floating-point samples. The 32 MiB aggregation payload budget is shared across measures. All percentiles on one field share eight bytes per non-null sample. A single field without other payload can cover 4,194,304 samples, even when requesting P95 and P99 together. Increase and counter rate share 16 bytes per non-null sample per field. Standard deviation uses running statistics. Narrow the window if the payload exceeds the budget. An expired raw range returns 409 by default. Ordinary summary-compatible measures can still use rollups when requested separately.

## Calculate, fill and compare

Compare checkout traffic in [1000, 2000) ms with [0, 1000) ms. Keep failed requests in the denominator. The percentile ignores missing durations.

```sh
dataset aggregate '{
  "table":"checkout","start":1000,"end":2000,"interval":1000,
  "group_by":["route"],
  "aggregates":[["count","*"],["sum","failed"],["p95","duration_ms"]],
  "calculate":[["error_pct","sum_failed","%","count_all"]],
  "fill":"null","compare":{"shift":"-1s"}
}'
```

Read the `/pay` row by matching values to `columns`.

| Measure | Baseline | Current | Difference |
| --- | ---: | ---: | ---: |
| `count_all` | 1 | 2 | +1 |
| `p95_duration_ms` | 120 ms | 300 ms | +180 ms |
| `error_pct` | 0% | 50% | +50 percentage points |

The P95 rose by 150%. The relative change in error rate is null because the baseline was zero. The `/cart` row has baseline values and null current values because there was no second request.

### How the comparison works

1. The engine reads both windows from one snapshot. Shift accepts signed table ticks or a whole number with s, m, h, d or w suffix. Days are fixed 24-hour periods. Alternatively supply `"compare":{"start":0,"end":1000}` in table ticks with the same duration. The bucket origin shifts along with the window.
2. Fill creates missing buckets per observed group. The default `none` keeps sparse rows. Choose `null`, `zero`, `previous` or `linear`. Previous has no value before the first bucket. Linear requires numeric values on both sides. Existing null cells remain untouched. The result is limited to 100,000 rows and 500,000 dimension and measure cells.
3. Calculations run in order on each side. Each entry supplies a unique alias, left operand, operator and right operand. Use aggregate labels, earlier calculated labels or numeric constants. Operators are +, -, *, / and % (percentage of the right operand). Integer differences and counter totals are computed before conversion to floating point. Results of calculations, standard deviations, increases and rates use floating point and can round large values. Missing or nonnumeric operands and division by zero return null.
4. Comparison matches time and all group dimensions, keeping groups present on either side. Each measure gains baseline_, difference_ and percent_change_ columns. Difference is current minus baseline. A zero baseline yields null percentage change. Use `explain` for both plan and baseline_plan. Row and columnar formats are supported.

See [native run comparison](runs.md#compare-two-runs) for request windows from separate performance tests.

## Check the query plan

With `"explain":true`, the server returns the data and a `plan`. In the route example, look for `interval: 1000` and a positive `summary_blocks` after flushing. A null plan interval means a raw scan. Partial buckets can require raw reads even when summaries cover the middle of a range. For comparison, add `"use_rollups":false` and rerun against unchanged data.

The checkout profile uses `grouped_rollups`, which accelerates compatible **aggregate** calls. Passing an interval to **query** requires the separate `rollups` definition. See the [power meter example](datasets.md#generic-datasets) for that format and [aggregation limits](datasets.md#ad-hoc-server-side-aggregation) for large reads.

## Use the right clock

| Data | Bounds and width | Time origin |
| --- | --- | --- |
| Generic dataset | `start`, `end`, `interval` in the declared unit (s, ms, µs or ns) | Unix epoch |
| Native performance run | `start_us`, `end_us`, `bucket_us` in microseconds for bucketed reads | 2000-01-01 UTC |
| Host metrics | `start_us`, `end_us`, `bucket_us` in microseconds | Unix epoch |

Generic datasets also accept `start_us`, `end_us` and `interval_us` when conversion is exact. Returned times stay in table units. For the checkout table, `start_us:1000000` means `start:1000`.

## Monitoring history

These examples need the HTTP server and existing monitoring data. Query a minute of system metrics in six ten-second windows. Replace the example timestamp with the beginning of a recorded minute.

```sh
admin host-metrics/query '{
  "stream":"system_metrics","start_us":1700000000000000,
  "end_us":1700000060000000,"bucket_us":10000000
}'
```

For synthetic monitoring, supply an initialized customer's 24-digit hexadecimal ID. The records endpoint returns objects with the selected field names.

```sh
admin "monitoring/${customer:?Set customer first}/records" '{
  "stream":"sm_runs","columns":["run_id","request_count","p95_response_time"],"limit":10
}'
```

See [monitoring ingestion](api.md#long-running-data) and [registering a custom gauge](api.md#runtime-monitoring-schemas).

## Conditional measurements and chart budgets

These additions are unreleased. HTTP and Rust callers use the same
`POST /datasets/{id}/aggregate` body. For example, on a millisecond
table with a numeric temperature and a text mode, count samples while
heating, measure the share of readings above 25, and compare variability.

```json
{
  "table": "sensors", "start": 0, "end": 3600000, "max_points": 120,
  "group_by": ["device"],
  "aggregates": [
    ["count_if", "*", ["mode", "eq", "heat"]],
    ["fraction_if", "temperature", ["temperature", "gt", 25]],
    ["avg_if", "temperature", ["mode", "eq", "heat"]],
    ["percentile_if", "temperature", 95, ["mode", "eq", "heat"]],
    ["variance_sample", "temperature"], ["stddev", "temperature"]
  ],
  "calculate": [
    ["trend", "avg_if_temperature", "moving_avg", 5],
    ["change", "trend", "difference", 1]
  ]
}
```

- Use `max_points` (1–100,000) **instead of** an explicit interval. The
  engine chooses a fixed tick width from a seconds, minutes, hours and days
  ladder including subsecond ticks where supported. The budget counts
  possible buckets per group, including partial edges at the requested
  origin. A budget of one can be impossible across the origin. Existing
  overall group, cell and memory limits still apply. Empty slots stay
  absent unless filled. No interpolation or sample thinning is implicit.
  Read `plan.bucket_interval` for ordinary queries or `bucket_interval`
  for calculated, filled and comparison results. `plan.interval` still
  refers to the source rollup. Explicit widths remain available to match
  a particular rollup or avoid a raw read on retained history.
- Append one normal filter tuple to `count_if`, `fraction_if`, `sum_if`,
  `avg_if`, `min_if`, `max_if` or `percentile_if`. The latter takes an
  integer percentile 0–100 **before** the predicate and produces a label
  such as `p95_if_temperature`. Use physical column names. Outer filters
  apply first. Conditions do not remove buckets. Only non-null target
  values participate. Use `*` with count or fraction for all rows, with
  labels `count_if_all` and `fraction_if_all`. Fraction is matches divided
  by eligible rows, from zero to one. No eligible rows gives zero for
  counts and null for other measures. Append a unique alias after a
  conditional predicate to reuse the same operation on a field, for
  example `["count_if","*",["temperature","gt",30],"hot"]` and
  `["count_if","*",["temperature","lt",0],"freezing"]`. Duplicate
  labels are rejected.
- `variance` and `stddev` use the population denominator. The
  `variance_sample` and `stddev_sample` variants require two non-null
  observations and divide by n minus one. Conditional and statistical
  queries require raw input. Default retention checks apply. No stored
  distributions or approximate results are introduced.
- In `calculate`, use `[alias, numeric_label, operation, n]` with n from
  1 to 100,000. `lag` and `lead` shift by n output rows, returning null
  beyond the range. `difference` subtracts the lagged value, returning
  null for a missing operand. `moving_sum` and `moving_avg` include the
  current and up to n−1 previous rows, ignore nulls and return null for
  all-null windows. Arithmetic returns floating point. Each group and
  comparison side starts fresh after fill. Gaps without fill consume no
  rows. Use `"fill":"null"` for a regular grid. These are sample counts
  over ordered buckets, with no interpolation across raw observations.

### Preview a base aggregate

Send `"explain":"plan"` without profile, fill, calculate or compare. This
validates the base request and reports projected raw columns, candidate
rollup width, output width, retained range count and a machine-readable
raw fallback reason. The preview does not decode blocks or copy pending
rows. A candidate is provisional. Deferred summaries, retention, late
writes and floating-point replay can affect execution. For actual block
counts use `"explain":true`, adding `"profile":true` for timings.

```rust
let plan = db.admin("/datasets/home/aggregate", &serde_json::json!({
    "table":"sensors", "start":0, "end":3600000, "max_points":120,
    "aggregates":[["avg","temperature"]], "explain":"plan"
}))?;
```

### Reuse a condition across measures

```json
{
  "table": "sensors", "start": 0, "end": 3600000, "interval": 60000,
  "aggregates": [
    ["count_if", "*", ["mode", "eq", "heat"]],
    ["avg_if", "temperature", ["mode", "eq", "heat"]],
    ["percentile_if", "temperature", 50, ["mode", "eq", "heat"]],
    ["percentile_if", "temperature", 95, ["mode", "eq", "heat"]]
  ],
  "explain": true
}
```

The plan reports one `conditional_predicates` entry and one
`conditional_distributions` entry by count. A single predicate test
feeds all four measures. Target nulls do not affect the row count.
Different aliases and ranks share a distribution for the same field
and condition. Four such ranks need eight sample bytes per matching
non-null value instead of 32. The 64-measure and 32 MiB limits still
apply. Distinct predicate columns and thresholds remain independent.

### Prefer a rollup-backed chart

```json
{
  "table": "sensors", "start": 0, "end": 86400000,
  "max_points": 1000, "prefer_rollups": true,
  "aggregates": [["avg", "temperature"], ["max", "temperature"]]
}
```

On a millisecond table this can select 300,000 ticks (five minutes)
instead of 120,000 ticks (two minutes). Inspect `plan.resolution` or
the top-level `resolution` for calculated results. It records
`max_points`, `initial_interval`, `bucket_interval`, `rollup_interval`
and `reason`. The output interval can differ from the stored interval.
The point limit applies separately to each group, including partial edges.
Use an explicit interval without these options when resolution is fixed.

The opt-in search tests configured widths and nearby multiples around
the budget and default width in ascending order. It uses the normal
selector for measures, dimensions, filter columns, origin and numeric
exactness. It checks catalog overlap, excludes known deferred suffixes
and avoids raw edges crossing expired history. It limits coarsening to
four times the automatic width unless raw history has expired. This is
a bounded candidate search, not an exhaustive search over every multiple.
Without a match it retains normal automatic resolution. Metadata overlap
is a hint. Execution still validates coverage and can replay raw data
or return 409 for missing history. Use the actual raw and summary block
counts to confirm the plan. A comparison uses the current window to
choose one width and applies that width to both windows.
