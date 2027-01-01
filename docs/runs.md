# Query a BreakTest run

Use the native run API for data written by BreakTest. A run has a source for each producer, a live period and a sealed result. The controller reads the result with admin credentials.

[Group requests and transactions by tag](run-tags.md) or [use tags on continuous datasets](dataset-tags.md).

Producers can negotiate [binary ingestion](../ingest/README.md) during the run handshake. Existing producers can continue using multipart COPY.

## Try a known result

From the repository root, use the [Cargo build](install.md#build-with-cargo), Python 3.12+ and the `zstd` command. This example starts a separate temporary service using the [round-trip fixture](../tools/roundtrip.py). It removes the sample store on exit.

```sh
PYTHONPATH=tools python3 - <<'PY'
import tempfile
from roundtrip import populate, serve

with tempfile.TemporaryDirectory() as root:
    with serve("target/release/breaktest-db", root) as post:
        populate(post)
        def query(**body):
            return post("/runs/demo/query", body)

        window = dict(start_us=0, end_us=1_000_000)
        print(query(table="requests_raw", **window, limit=2,
                    columns=["time", "sampler_name", "response_time"],
                    filters={"sampler_name": "slow"})["rows"])
        print(query(table="summary_bounds")["total_requests"])
        print(query(table="pooled_timings")["requests"]["percentiles"][3])
PY
```

Expect two slow requests, 100 requests in total and a P95 of 1000 ms.

```text
[[91, 'slow', 1000], [92, 'slow', 1000]]
100
1000.0
```

## Inspect a live run

For the remaining examples, use the [admin helper](install.md#check-readiness) and set `BT_DB_RUN_ID` to a run on your own service. [Provision a run](api.md#performance-runs) if needed. The temporary example above uses a different server.

```sh
run_query() { admin "runs/${BT_DB_RUN_ID:?Set BT_DB_RUN_ID first}/query" "$1"; }
run_query '{"table":"live_window"}'
admin "runs/$BT_DB_RUN_ID/snapshot" '{}'
```

Use `latest_us` for the latest observed time and `stable_before_us` to identify a live window that producers have advanced past. Inspect source state and gaps before treating a quiet interval as zero traffic. When a response includes `coverage`, check `gaps` and `unknown` even after sealing.

## Find slow requests

Set `start_us` to the run's `origin_us` from creation. Run timestamps count microseconds since 2000-01-01 UTC. The fixture starts at zero. For real tests use the actual origin and replace `slow` with a sampler name from your test.

```sh
start_us=${origin_us:?Set origin_us to the run start}
end_us=$((start_us + 1000000))
run_query "{
  \"table\":\"requests_raw\",\"start_us\":$start_us,\"end_us\":$end_us,
  \"columns\":[\"time\",\"sampler_name\",\"response_time\"],
  \"filters\":{\"sampler_name\":\"slow\"},\"limit\":2
}"
```

Here `slow` is a label. The filter compares values for equality. Omit `filters` to sample all requests, or use an array such as `{"sampler_name":["fast","slow"]}` to accept either name. Durations are in milliseconds. Use the [wire schema](../src/engine/live/wire-schema.json) for available columns.

## Chart throughput and inspect errors

Round the start down and the end up to whole seconds. A one-second summary is timestamped at the start of its second, which can fall just before the first request. Use the same aligned range for each chart.

```sh
left=$((start_us / 1000000 * 1000000))
right=$(((end_us + 999999) / 1000000 * 1000000))
window="\"start_us\":$left,\"end_us\":$right"
run_query "{\"table\":\"requests_aggregated_1s\",$window,\"bucket_us\":1000000}"
run_query "{\"table\":\"transaction_live\",$window,\"bucket_us\":1000000}"
run_query "{\"table\":\"virtual_users_totals\",$window,\"bucket_us\":1000000}"
run_query "{\"table\":\"requests_error\",$window,\"latest\":true,\"limit\":5,
  \"columns\":[\"time\",\"sampler_name\",\"response_code\",\"response_message\"]}"
```

| Table | What to read |
| --- | --- |
| `requests_aggregated_1s` | Request count, errors and successful requests per sampler and transaction. Sum counts within a second for total requests per second. |
| `transaction_live` | Transaction counts, passed and failed totals, minimum and maximum durations |
| `virtual_users_totals` | Total users and node counts |
| `requests_error` | Individual failures. Selecting just the fields you need keeps response bodies and headers out of the result. |

In 0.4.0, `requests_aggregated_1s` combines seconds when `bucket_us` exceeds 1,000,000. For example, `"bucket_us":5000000` groups requests into five-second buckets. Omit the option for one row per second per series. When charting requests per second, divide a bucket count by its covered duration in seconds.

## Read the final P95

After the controller [finalizes the run](api.md#performance-runs), query the whole result without time bounds.

```sh
run_query '{"table":"summary_bounds"}'
run_query '{"table":"pooled_timings"}'
```

Read `total_requests` and `total_errors` from the summary. In the timings response, `requests` and `transactions` each have an average and percentiles ordered **P50, P75, P90, P95, P99**. Use index 3 for P95. Missing distributions can be null.

The fixture has 90 successful requests at 10 ms and 10 at 1000 ms. Its mean is 109 ms. The 95th percentile falls in the slow group at 1000 ms. The database pools successful timings across series before computing percentiles. Averaging the two samplers' P95s would give 505 ms and misrepresent the test.

An open run returns HTTP 409 for `pooled_timings`. Supplying a time range returns HTTP 400 on a sealed run. For successful timing distributions over a selected window, see [Rust query methods](embedded.md#run-methods).

## Compare two runs

Use admin credentials to post to `/runs/{id}/compare`. Choose independent whole-second windows to omit warm-up and cooldown. Times use the native run clock in microseconds since 2000-01-01 UTC.

```sh
admin runs/candidate/compare '{
  "baseline_run_id":"baseline",
  "start_us":10000000,"end_us":70000000,
  "baseline_start_us":20000000,"baseline_end_us":80000000,
  "bucket_us":5000000
}'
```

Replace `candidate` and `baseline` with your run IDs. In this example the first five-second bucket compares seconds 10–15 on the candidate clock with seconds 20–25 on the baseline clock. For real tests, use each run's own absolute timestamps.

The first bucket begins at elapsed time zero for each window. Rows match elapsed time, sampler and transaction. The response includes counts, errors, sample-weighted mean response times, the mean difference in milliseconds and percent change from baseline. Missing sides and percentage changes from zero are null. Each window can cover up to 100,000 seconds and the result can contain up to 100,000 rows. Use a positive whole-second bucket width.

| Response columns | Interpretation |
| --- | --- |
| `elapsed_us`, `sampler_name`, `transaction_name` | Position within the window and series identity |
| `count`, `baseline_count`, `errors`, `baseline_errors` | Request and failure totals for each side |
| `avg_ms`, `baseline_avg_ms` | Mean response time on each side |
| `difference_ms`, `percent_change` | Candidate minus baseline and the change relative to baseline. A rise from 200 ms to 250 ms gives 50 ms and 25%. |

For a comparison within one generic dataset, use [aggregate with compare](queries.md#calculate-fill-and-compare). The two native run reads are independent. Check `coverage` and `baseline_coverage` for gaps, especially for live runs. Use sealed runs for repeatable results. The endpoint requires native one-second request summaries.
