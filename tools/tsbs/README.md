# TSBS CPU-only benchmark

This Go adapter imports the [TSBS CPU simulator](https://github.com/timescale/tsbs/tree/e0bac4d8fe42/pkg/data/usecases/devops), Influx serializer and [DevOps query fillers](https://github.com/timescale/tsbs/tree/e0bac4d8fe42/cmd/tsbs_generate_queries/uses/devops) directly. It runs the 15 CPU query families listed in [queries.go](queries.go) through BreakTest DB's HTTP API. The loader, execution loop and JSONL reporting live here. No upstream checkout or InfluxQL service is needed.

## Reproduce the local runs

Use stable Rust, Python 3 and Go 1.22 or later. Run from the repository root.

```sh
cargo build --release --locked --bin breaktest-db
(cd tools/tsbs && go test ./...)
python3 tools/tsbs/bench.py -scale 100 -queries 1 > native.jsonl
python3 tools/tsbs/bench.py -scale 100 -queries 1 -rollups > rollup.jsonl
python3 tools/tsbs/bench.py -scale 100 -queries 1 -mode influxql > influxql.jsonl
```

Each invocation uses a fresh temporary store, random tokens and a loopback port. It stops the server and removes the store and fixture after the run. For a smoke test use `-scale 8 -queries 1`. See the [compatibility results](../../docs/benchmarks/tsbs.md). Increase `-queries` to collect more samples.

## Two query paths on one schema

Both use the [generic Influx route](../../docs/influx-compatibility.md), a dedicated CPU table and separate admin, read and write credentials. The adapter generates reversible aliases for all ten tags and all ten integer metrics, and captures the measurement in a separate text column. The setup step checks the loaded count with a native aggregate in both modes.

- **Native** (default) sends JSON to the dataset query and aggregate endpoints. Last point groups by hostname and requests the last timestamp and each other column in a single bucket. This is safe because the CPU-only generator always writes complete non-null records. For the last five minute buckets the client reverses and limits ascending aggregate output.
- **InfluxQL** sends every timed read to `POST /query` with nanosecond precision. The adapter generates compatible statements rather than replaying the stock TSBS Influx binaries. It combines single-field selects and merges per-host maxima. Hourly averages split only on whole hour boundaries. Last point uses a descending wildcard query for each host. The last-five query reads bounded pages backwards with server-side ordering and limit. This mode supports 8–100 hosts so each hour fits within the point budget.
- Each JSONL query record contains the total `timed_http_calls` across timed iterations. End-to-end time includes splitting requests, merging results and decoding every page. The request fingerprint covers logical inputs before protocol translation, including the warm-up. Compare identical seeds, scales and iteration counts. This measures the cost of the full adapter path. It cannot isolate SQL parsing time.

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
- The adapter splits large grouped reads at whole bucket boundaries. For all-host threshold reads it splits time into windows of at most 100,000 input points in native mode and 20,000 in InfluxQL mode. Each logical latency includes all parts. Run against an unchanged dataset so all parts see the same data.
- Percentiles use nearest ranks. With 20 samples P99 is the maximum. Use more repetitions for tail analysis. This is a serial, warm local benchmark and does not measure saturation throughput.
