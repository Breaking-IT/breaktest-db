# TSBS CPU-only benchmark

This Go adapter imports the [TSBS CPU simulator](https://github.com/timescale/tsbs/tree/e0bac4d8fe42/pkg/data/usecases/devops), Influx serializer and [DevOps query fillers](https://github.com/timescale/tsbs/tree/e0bac4d8fe42/cmd/tsbs_generate_queries/uses/devops) directly. It runs the 15 CPU query families listed in [queries.go](queries.go) through BreakTest DB's HTTP API. The loader, execution loop and JSONL reporting live here. No upstream checkout or InfluxQL service is needed.

## Reproduce the local runs

Use stable Rust, Python 3 and Go 1.22 or later. Run from the repository root.

```sh
cargo build --release --locked --bin breaktest-db
(cd tools/tsbs && go test ./...)
python3 tools/tsbs/bench.py -scale 100 -queries 10 > native-raw.jsonl
python3 tools/tsbs/bench.py -scale 100 -queries 10 -rollups > native-rollup.jsonl
python3 tools/tsbs/bench.py -scale 100 -queries 10 -mode influxql > influxql-raw.jsonl
python3 tools/tsbs/bench.py -scale 100 -queries 10 -mode influxql -rollups > influxql-rollup.jsonl
```

Each invocation uses a fresh temporary store, random tokens and a loopback port. It stops the server and removes the store and fixture after the run. For a smoke test use `-scale 8 -queries 1`. See the [native and InfluxQL measurements](../../docs/benchmarks/tsbs-optimized.md). Increase `-queries` to collect more samples.

## Two query paths on one schema

Both use the [generic Influx route](../../docs/influx-compatibility.md), a dedicated CPU table and separate admin, read and write credentials. The adapter generates reversible aliases for all ten tags and all ten integer metrics, and captures the measurement in a separate text column. The setup step checks the loaded count with a native aggregate in both modes.

- **Native** (default) sends JSON to the dataset query and aggregate endpoints. This version requires the 0.5.3 candidate server. Last point uses [latest_by](../../docs/queries.md#read-the-latest-row-per-key) on hostname. The threshold scans request [dictionary responses](../../docs/datasets.md#dictionary-responses-for-raw-queries) and reconstruct every requested cell inside the timed interval. For a 0.5.2 baseline, run the adapter from the v0.5.2 tag. For the last five minute buckets the client reverses and limits ascending aggregate output.
- **InfluxQL** sends reads to `POST /query` with nanosecond precision. The adapter pages all-host threshold scans and, with `-paged`, large grouped means. It splits time windows only at whole bucket boundaries. The server handles multiple projections, same-tag OR clauses, grouping and the last five minute buckets. The latest query requests `SELECT * ... GROUP BY hostname ORDER BY time DESC LIMIT 1`. Use `-paged` above 1,000 hosts to respect response size limits.
- Each JSONL query record contains the total `timed_http_calls` across timed iterations. End-to-end time includes encoding, all HTTP calls and result decoding. The request fingerprint covers logical inputs before protocol translation, including the warm-up. Compare identical seeds, scales and iteration counts. The first eligible read validates the immutable snapshot. The separate `warmup_ms` measurement includes this cost for the first query family. Compare both warm-up and timed samples when assessing short-lived workloads.

## Dedicated external server

From this directory, generate the route before starting a fresh server. Export separate random secrets of at least 32 characters for `BREAKTEST_DB_ADMIN_TOKEN`, `BREAKTEST_DB_INFLUX_TOKEN` and `BREAKTEST_DB_DATASET_READ_TOKEN` on both sides. Use a protected connection for remote access.

```sh
go run . -routes > routes.json
export BREAKTEST_DB_INFLUX_ROUTES="$PWD/routes.json"
export BREAKTEST_DB_INFLUX_BUCKET=tsbs
export BREAKTEST_DB_INFLUX_QUERY_BUCKETS=tsbs
../../target/release/breaktest-db serve ./fresh-store 127.0.0.1:8099
# From a second terminal in this directory with the matching secrets
go run . -url http://127.0.0.1:8099 -mode influxql -queries 1
```

The client creates the dataset `tsbs` and leaves it in place. Use a fresh store for the next run. Only the local wrapper reports store size.

## Workload and timing

- Seed 123 by default. A day starting 2016-01-01 UTC, 10-second cadence, 10 string tags, 10 signed integer CPU metrics and nanosecond timestamps. The temporary line protocol file uses roughly 3–4 MB per host. Allow additional space for the database and WAL. Large scales also require enough client memory for decoded results and the reference samples.
- One synchronous writer reads the pre-generated file in 5,000-point batches and uses authenticated `/write`. Acknowledgement time includes reading the file, HTTP and durable WAL writes. Flush-inclusive time also waits for the final explicit flush. The runner checks the stored count before querying. Rollups optionally maintain per-host one-minute and one-hour statistics on all ten fields.
- One client runs a warm-up and then the requested number of queries per family. The timer includes JSON encoding, all HTTP calls, response transfer and lossless JSON decoding. A reference scan of the simulator points checks every result outside that timer. The client fails on mismatched keys, row counts, values or descending order. Compare fixture and per-family request hashes across runs.
- Single groupings compute one-minute maxima across the selected hosts. CPU-max uses hourly maxima over eight hours. Double groupings use hourly averages per host over twelve hours. High CPU selects complete rows above 90 over twelve hours. Last point returns the entire latest row per host. The last-five query returns the five most recent occupied minute buckets before a random cutoff.
- The native adapter splits large grouped reads at whole bucket boundaries. For all-host threshold reads it splits time into windows of at most 100,000 input points in native mode and 20,000 in InfluxQL mode. Each logical latency includes all parts. Run against an unchanged dataset so all parts see the same data.
- Percentiles use nearest ranks. With 20 samples P99 is the maximum. Use more repetitions for tail analysis. This is a serial, warm local benchmark and does not measure saturation throughput.

See the [0.5.3 candidate and ClickHouse comparison](../../docs/benchmarks/tsbs-053.md) for per-family measurements and product checks.

Pass `-stages` to include `http_ms` and `response_bytes` arrays per family.
Each entry covers one timed request, summing all its HTTP calls. These arrays
retain request order. The existing `samples_ms` is sorted for percentiles.
Divide the sum of HTTP times by the sum of sample times for the family share.
The timer covers request construction through reading the complete body.
Client JSON encoding, decoding and row assembly sit outside this timer.
Bytes count the bodies returned by the Go HTTP client after transport decoding.

## Matched peer runs on a private Linux host

The optional peer adapters use the same TSBS CPU simulator and verifier. This is a custom runner, with different protocols and physical layouts. No server uses the optional BreakTest summaries in this comparison. Each timed request includes conversion back into the reference row format. The Go helper expects a fresh database. Use the wrapper below to isolate the test from existing services.

On Linux x86-64, build the client with `(cd tools/tsbs && go build -o ../../target/tsbs .)` and the candidate server as above. Make the pinned ClickHouse, QuestDB and InfluxDB 3 images in `tools/compare060/images.json` available, plus `influxdb:1.8.10`, `timescale/timescaledb:2.32.1-pg18` and `breakingit/breaktest-db-standalone:0.6.0`. The latter supplies only the OS. Use a private Docker host, with no untrusted containers on its network. The wrapper binds ephemeral loopback ports and runs one disposable server per command. Some test images have authentication disabled.

```sh
set -eu
umask 077
work=$(mktemp -d "${SCRATCH_PARENT:?}/btdb-p0.XXXXXXXX")
cp target/tsbs target/release/breaktest-db tools/tsbs/{isolated,summarize}.py tools/compare060/images.json "$work/"
cd "$work"
for db in native influxql influx1 influx3 clickhouse questdb timescale; do
  python3 isolated.py "$db" 100 5 "$db" > "$db.jsonl"
done
python3 summarize.py *.jsonl
```

The runner removes its own container and anonymous volumes. Inspect the results and remove the private work directory after use. Some files belong to container users. The resource timer measures the server cgroup through client generation, ingestion, verification and reads. Peak memory includes file cache. Each engine has four CPUs, 2 GiB and no swap. InfluxDB 3 uses two timed requests for the latest row per host. The first finds each host's latest timestamp. The second fetches rows at those times, and the adapter retains only the matching pairs. This assumes an unchanged fixture. PostgreSQL COPY and ClickHouse JSONCompactEachRow encode simulator values during load. Line-protocol clients read a pre-generated file. Compare these as end-to-end adapters with differing durability policies.

## Scaling to 1,000 and 10,000 hosts

The [scale report](../../docs/benchmarks/tsbs-scale/README.md) uses the same pinned simulation as the small comparison. These commands require the isolated working directory, binary, images, and server described above, plus zstd. The host needs sufficient capacity for the 86.4M-row reference, database files and WAL. The scaled wrapper uses sudo for disk measurements on container-owned files, checks the CPU and memory settings and stops the load if either disk reaches the configured reserve. Run on a disposable Linux host with local Docker and no untrusted tenants. Keep the parent directory private.

Generate each fixture once. Compressed line protocol, original tags and ten bytes of reference fields per row are reused for every target. The fingerprint identifies the uncompressed fixture. Select only missing labels and use a new store after a failed attempt. Each full iteration produces one warm-up and three timed samples per family. Example commands from the fresh private directory follow.

```bash
set -eu
umask 077
export TSBS_SCALED=1
for k in 1 10; do
  n=${k}000
  ./tsbs -make-fixture "f$n" -scale "$n" > "gen$n.jsonl"
  for pair in native:bt timescale:pg influx1:i influx3:core clickhouse:ch questdb:q; do
    label=${pair#*:}$k
    python3 isolated.py "${pair%:*}" "$n" 3 "$label" > "$label.jsonl"
  done
done
```

Staging the engines one at a time and reclaiming only completed test directories reduces space requirements. Run `python3 tools/tsbs/scale_report.py RESULTS_DIRECTORY` locally against the collected logs. This checks fingerprints and refuses missing samples. Failed families are marked with a dash and cannot contribute to a complete-suite time. The scaled Go client continues after a failed family to test the rest.

The standalone `TSBS_ARGMAX=1 TSBS_SCALED=1 python3 isolated.py clickhouse 10000 3 ch10` command reopens only the synthetic ClickHouse directory from a completed test to run a latest-per-host variant. Keep this output separate from the main results. Reopening can allow pending merges to run.

For the paired InfluxDB 3 time filter control use the following commands with the 1,000-host fixture. Both variants keep the 10 ms WAL flush interval. Each pair uses identical host and time parameters, alternates the order of the SQL forms and checks both answers. The control covers three selective query families only.

```bash
TSBS_SCALED=1 TSBS_BOUNDS=default python3 isolated.py influx3 1000 10 core1d > core1d.jsonl
TSBS_SCALED=1 TSBS_BOUNDS=tuned python3 isolated.py influx3 1000 10 core1t > core1t.jsonl
```

Use `TSBS_HOST_PAGES=1 TSBS_SCALED=1 python3 isolated.py influx1 10000 3 i10` in place of the standard InfluxDB 1.8 invocation for the adjusted 10,000-host run. This sets GOGC to 50 and GOMAXPROCS to 4 on the server and splits wide groups, latest per host, and all-host threshold reads by the final digit of the simulator hostname. Every request counts toward latency and all results are verified together.


## Series index replay

See [results and controls](../../docs/benchmarks/tsbs-series/README.md). Run the scaled native command at each scale on each build with fresh stores and the same fixture. It measures both paths. Name the four result files `before1.jsonl`, `before10.jsonl`, `after1.jsonl` and `after10.jsonl`. Place them alongside the two generation logs. Run `python3 tools/tsbs/series_report.py RESULTS_DIRECTORY` to validate paired samples and print warm medians.
