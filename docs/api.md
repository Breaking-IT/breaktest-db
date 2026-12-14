# HTTP and embedded API

Requests use POST with an Authorization header containing Bearer followed by the token. Use JSON bodies except for binary ingestion. Check the HTTP status before accepting an answer. The embedded dispatch method expects lowercase header names. The embedded admin method builds those headers for trusted local callers.

## Performance runs

1. An administrator creates the run with POST /runs/create. Use an ID of 1–64 ASCII letters, digits, underscores or hyphens. Generate distinct random tokens of at least 32 bytes per source. Set origin_us to the test start in microseconds since **2000-01-01 UTC**. Subtract 946684800000000 from Unix microseconds.
2. Each producer calls /runs/{id}/hello. Keep the incarnation and check the accepted sequence before resuming. Use the same token throughout that source's lifetime.
3. POST /runs/{id}/ingest/batch with X-Incarnation and X-Sequence starting at 1. The body is a zstd-compressed multipart/mixed envelope. Each part carries X-Table and X-Format binary with a PostgreSQL COPY stream matching the [wire schema](../src/engine/live/wire-schema.json). Keep the compressed body within 8 MiB, decoded body within 32 MiB and zstd window at most 2^18 bytes. Retry an uncertain delivery with the same sequence and identical body.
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
  curl -fsS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data "$2" "$BT_DB_URL/$1"
}
admin runs/create "{\"run_id\":\"$BT_DB_RUN_ID\",\"source_tokens\":[\"$BT_DB_TOKEN\"],\"origin_us\":$origin_us,\"block_seconds\":10}"
# Pass only the three BT_DB_* variables above to the runner. After it finishes:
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
