# TSBS CPU-only benchmark

This Go adapter imports the [TSBS CPU simulator](https://github.com/timescale/tsbs/tree/e0bac4d8fe42/pkg/data/usecases/devops), Influx serializer and [DevOps query fillers](https://github.com/timescale/tsbs/tree/e0bac4d8fe42/cmd/tsbs_generate_queries/uses/devops) directly. It runs the 15 CPU query families listed in [queries.go](queries.go) through BreakTest DB's HTTP API. The loader, execution loop and JSONL reporting live here. No upstream checkout or InfluxQL service is needed.

## Reproduce the local runs

Use stable Rust, Python 3 and Go 1.22 or later. Run from the repository root.

```sh
cargo build --release --locked --bin breaktest-db
(cd tools/tsbs && go test ./...)
python3 tools/tsbs/bench.py -scale 100 -queries 20 > raw.jsonl
python3 tools/tsbs/bench.py -scale 100 -queries 20 -rollups > rollups.jsonl
```

Each invocation uses a fresh temporary store, random tokens and a loopback port. It stops the server and removes the store and fixture after the run. For a smoke test use `-scale 8 -queries 1`. See the [measured results](../../docs/benchmarks/tsbs.md).

To target an existing **dedicated** server, set its Influx bucket to `tsbs`, export the matching `BREAKTEST_DB_ADMIN_TOKEN` and `BREAKTEST_DB_INFLUX_TOKEN` to the client and run `go run . -url http://127.0.0.1:8099` here. The adapter creates a new dataset named `tsbs` and leaves it in place. Use a fresh store for the next run. Only the local wrapper reports store size.

## Workload and timing

- Seed 123 by default. A day starting 2016-01-01 UTC, 10-second cadence, 10 string tags, 10 signed integer CPU metrics and nanosecond timestamps. The temporary line protocol file uses roughly 3–4 MB per host. Allow additional space for the database and WAL. Large scales also require enough client memory for decoded results and the reference samples.
- One synchronous writer reads the pre-generated file in 5,000-point batches and uses authenticated `/write`. Acknowledgement time includes reading the file, HTTP and durable WAL writes. Flush-inclusive time also waits for the final explicit flush. The runner checks the stored count before querying. Rollups optionally maintain per-host one-minute and one-hour statistics on all ten fields.
- One client runs a warm-up and then the requested number of queries per family. The timer includes JSON encoding, all HTTP calls, response transfer and lossless JSON decoding. A reference scan of the simulator points checks every result outside that timer. The client fails on mismatched keys, row counts, values or descending order. Compare fixture and per-family request hashes across runs.
- Single groupings compute one-minute maxima across the selected hosts. CPU-max uses hourly maxima over eight hours. Double groupings use hourly averages per host over twelve hours. High CPU selects complete rows above 90 over twelve hours. Last point returns the entire latest row per host. The last-five query scans from the dataset start to a random cutoff and requests five descending occupied minute buckets.
- The adapter splits large grouped reads at whole bucket boundaries. For all-host threshold reads it splits time into windows of at most 100,000 input points. Each logical latency includes all parts. Run against an unchanged dataset so all parts see the same data.
- Percentiles use nearest ranks. With 20 samples P99 is the maximum. Use more repetitions for tail analysis. This is a serial, warm local benchmark and does not measure saturation throughput.
