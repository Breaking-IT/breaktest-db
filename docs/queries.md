# Query methods

You can also [query generic datasets with SQL](sql.md) using the CLI, HTTP or embedded Rust.

Use the [checkout dataset](first-dataset.md) for the examples below. In a new shell, restore the [admin helper](install.md#check-readiness), set `dataset_id` to your saved ID and define `dataset() { admin "datasets/$dataset_id/$1" "$2"; }`.

## Pick a method

| Question | POST path | Body |
| --- | --- | --- |
| What did the application write? | `/datasets/{id}/query` | Table and time range |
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
