# Replay one closed Telegraf day

Use Python 3.11+, psql and a **stable** copy of the PostgreSQL public schema. The tools issue separate read-only transactions. A live source can change between queries. Use an isolated local BreakTest DB server and supply its admin token through BREAKTEST_DB_ADMIN_TOKEN. The importer writes a profile and reversible name map in the working directory. Choose a new dataset ID for every run. Failed jobs can leave partial datasets and must be restarted from scratch in a fresh dataset.

    export PGUSER=reader PGHOST=localhost
    python3 tools/migrate_telegraf.py 2026-12-14 --dataset replay --rollups
    python3 tools/compare_telegraf.py 2026-12-14 --dataset replay
    python3 tools/test_migrate_telegraf.py

Use --port for the local BreakTest DB HTTP port, --database for the source database (default telegraf), and --container to run psql through docker exec using the container's local socket. Use an English psql locale for timing. Omit --rollups for a raw-only baseline. The comparison runs repeated full-day reads and should run against a test copy.

## Scope

The importer expects cpu, mem, net, docker_container_cpu and docker_container_mem, each with a timestamptz time column. It streams SQL-generated JSON arrays sorted by time, preserves repeated timestamps, converts timestamps to Unix microseconds, maps float8 to float64, int8 to int64 and assumes numeric fields contain unsigned 64-bit integer measurements. Fractional or negative numeric measurements require another profile. Invalid data fails the load. Dotted labels are normalized and collisions rejected. The net table stores 12 core columns directly. Additional non-null protocol fields go into extra_fields as JSON text to preserve numeric precision.

Each load verifies an aggregate row count against the number streamed. The comparison then checks five-minute group keys, row counts, minima, maxima and means for one field per table over the UTC day. Integer counts and integer extrema must match exactly. Floating values use relative tolerance 1e-10 or absolute tolerance 1e-9. This is a sampled set of measures, not a byte-for-byte field audit.

The comparison warms each query and records five full-day reads. PostgreSQL uses psql statement timing over the local socket. BreakTest DB uses HTTP including JSON decoding. The two paths have different client costs. The SQL uses raw hypertables even when the target has summaries. Benchmark TimescaleDB continuous aggregates separately for a precomputed comparison.

With --rollups the importer also flushes CPU tables at hourly boundaries to reduce split floating-point buckets. Buffer limits and timer-based flushes may still split buckets. Check the aggregate explain plan before assuming a summary was used. This offline schedule is not a durability recommendation for live agents.

## Compare five-minute summaries

Run tools/compare_telegraf_rollups.py with the same arguments as tools/compare_telegraf.py against an isolated copy. It expects a populated materialized-only TimescaleDB continuous aggregate named <table>_bench per measurement. Its columns are a five-minute time_bucket named bucket, host, the optional second dimension, and count(*), min(field), max(field), avg(field) named n, low, high, mean. The fields and dimensions come from TABLES in tools/migrate_telegraf.py. Refresh the views through the entire replay day before comparing.

The script verifies the TimescaleDB summary against a forced raw BreakTest DB query and compares the serialized optimized rows with those raw rows, including signed zeros. It emits JSON lines for the combined and average-only reads with the plan, five warm timings per engine, and medians in milliseconds. Use a second dataset without aligned flushes to reproduce fragmented buckets. The grouped planner replays affected buckets in raw order and coalesces overlapping edges. A full-range replay or more than 64 disjoint ranges uses a single raw scan.

## Timing boundaries and profiling

The comparison script takes two warmup reads and reports the median of eleven reads. The three entries in median_ms are psql statement time, HTTP time through reading the complete body and Python JSON decoding time. HTTP time includes the connection and excludes request serialization. Python decoding is separate because psql does not construct Python objects. The paths still use different protocols and clients. The script runs seven additional profiled requests and reports their median internal timings independently. Keep the datasets and materializations fixed while comparing builds.

Add `"profile": true` to a dataset aggregate request, optionally with `"explain": true`. The top-level profile contains elapsed microseconds measured in the server. No timings are included by default.

| Field | Scope |
|---|---|
| prepare_us | Compile the aggregate and acquire its snapshot |
| read_us | Read and aggregate summary, raw and pending data |
| summary_scan_us | Grouped summary traversal inside read_us, including file access, verification, decoding and merging |
| summary_decode_us | Projected block traversal and decompression inside summary_scan_us, excluding column callbacks |
| summary_merge_us | Column callbacks including cell decoding, dimension keys, group lookup and accumulator updates |
| result_us | Build result values. Grouped HTTP queries build rows during serialization and report zero here |
| serialization_us | HTTP only. Construct the response bytes including grouped row construction |
| response_bytes | HTTP only. JSON size without the profile object |

Summary counters apply to grouped rollups. They are nested in read_us and must not be added to it. Timings exclude authentication, network transfer and adding the profile itself. Use explain for raw and summary block counts and replay decisions.

## Grafana snapshot

The scripts under `tools/grafana` target the System Monitoring All raw dashboard
(`tsdb-raw-2w`, version 14). They depend on its panel IDs, local VM labels and
Amsterdam calendar days. Recheck SQL, labels and Frigate coverage before using
another snapshot. The two Frigate overlays had no samples on 14 December 2026 UTC.

Start with an empty isolated writable DB and the import credentials above.
Use Python 3.11+ with timezone data. Pass the same PostgreSQL container and user
options to both imports when running psql through Docker.

```sh
python3 tools/migrate_telegraf.py 2026-12-14 --dataset monitoring --dashboard --rollups
PYTHONPATH=tools python3 tools/grafana/import_wan.py 2026-12-14
```

The first import selects dashboard fields from 13 measurements. The second
adds only pfSense vtnet1 samples and five-minute history for WAN lookbacks.
Stop the writable instance before serving the snapshot read-only. Make the
server reachable as bt-monitor-day on port 8099 inside a private network.
Run `python3 tools/grafana/replay.py` as bt-monitor-api with a DB_TOKEN
for reading the snapshot and a separate random READ_TOKEN. Keep both services
off published ports. Connect Grafana to the adapter network. Configure Infinity
with UID bt-monitor-day, base URL and allowed host http://bt-monitor-api:8080
and secure header X-Replay-Key set to READ_TOKEN. Only fixed panel routes are exposed.

Set GRAFANA_URL and GRAFANA_TOKEN for the Grafana API if needed. The default
URL is http://127.0.0.1:3000. For a different day set REPLAY_START_MS to UTC
midnight in milliseconds for the adapter, generator and benchmark.

```sh
python3 tools/grafana/generate.py > replay-dashboard.json
# Import the generated JSON as its own dashboard with UID bt-monitor-day.
RUNS=7 python3 tools/grafana/compare.py
```

The generator checks both encodings and fixes the series list for this day.
Regenerate when series change. Auto-refresh is disabled. The benchmark anchors
SQL now() to the replay end in memory, caps live gauges, runs six concurrent
panel requests and alternates source order after warm-up. It compares non-null
points by panel, target, time and legend with relative tolerance 1e-9 and
absolute tolerance 1e-8. Bytes cover uncompressed Grafana API responses.
Timings include adapter and plugin work and exclude browser rendering.

## Columnar and ingestion benchmarks

Use two isolated writable servers with independent disposable roots on a
trusted private network. Give them the same benchmark-only admin token via
`BREAKTEST_DB_ADMIN_TOKEN`. Use the previous binary for the first and the
candidate for the second. The latter also needs a copy of the monitoring
snapshot for the HTTP comparison. Run the tests sequentially. The ingestion
benchmark creates a fresh dataset per trial and leaves it for inspection.

```sh
PGOPTIONS='-c default_transaction_read_only=on' psql -XAtq -v ON_ERROR_STOP=1 -d telegraf \
  -c "SELECT json_build_array((extract(epoch FROM time)*1000000)::bigint,host,cpu,usage_idle)
      FROM public.cpu WHERE time >= '2026-12-14 00:00+00'
      AND time < '2026-12-15 00:00+00' ORDER BY time" > cpu.jsonl
python3 tools/ingest_rollup_bench.py cpu.jsonl --old localhost:8098 --new localhost:8099 --runs 6
python3 tools/grafana/bench_columns.py localhost:8099
```

Use `--old-cgroup` and `--new-cgroup` with cgroup v2 directory paths for CPU
time and sampled anonymous memory. Memory includes other datasets in each
process. Samples can miss peaks. Export and JSON batch assembly are outside
timing. The default trial sends 4,096 rows per request, targets 50,000 rows
per background write and issues a grouped read after every 50 ms idle period
in a separate thread. Throughput includes 429 retries and final flush.
Only explicit admission refusals are retried. Backoff starts at 2 ms and
doubles up to 16 ms. For the larger trial add `--batch 8192 --flush-rows 100000`.
The script rotates old, candidate default and candidate aligned order. It
compares five-minute averages and counts to forced raw results and across trials.

The columnar benchmark checks every expanded row across 20 aggregate targets.
It alternates response formats and reports medians of nine sequential sweeps
after warm-up. Each sample contains elapsed milliseconds through HTTP receipt,
elapsed milliseconds through JSON decoding and response bytes. Validation
runs outside timing. The Grafana adapter uses columnar results for these
targets and keeps row responses for short gauge and WAN queries.
