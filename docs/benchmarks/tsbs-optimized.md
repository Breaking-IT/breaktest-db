# TSBS CPU-only on the native and InfluxQL APIs

Both paths passed all 15 families in both storage configurations. The adapter checked 1,200 timed results and 120 warm-ups against the simulator. The median of the 15 per-family InfluxQL/native P50 ratios was **1.013× on raw data** and **1.074× with rollups**. Each family has equal weight. These ratios describe a warm, serial workload on the same database. No other database was measured.

## End-to-end P50 in milliseconds

Each value is the nearest-rank median of 20 observations pooled across two passes. The last column compares HTTP calls per logical InfluxQL query with the [PR #36 baseline](tsbs.md). That baseline has one timed observation per family, so use it to compare request counts rather than estimate precise speedups.

| Query | Native raw | InfluxQL raw | Native rollups | InfluxQL rollups | Calls before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| `single-groupby-1-1-1` | 0.81 | 0.79 | 0.98 | 1.12 | 1 → 1 |
| `single-groupby-1-1-12` | 5.44 | 5.57 | 3.66 | 3.96 | 1 → 1 |
| `single-groupby-1-8-1` | 0.77 | 0.89 | 0.86 | 0.96 | 8 → 1 |
| `single-groupby-5-1-1` | 1.14 | 1.23 | 1.81 | 2.05 | 5 → 1 |
| `single-groupby-5-1-12` | 10.01 | 9.92 | 6.06 | 6.35 | 5 → 1 |
| `single-groupby-5-8-1` | 1.24 | 1.30 | 1.15 | 1.26 | 40 → 1 |
| `cpu-max-all-1` | 9.57 | 9.70 | 2.42 | 2.61 | 10 → 1 |
| `cpu-max-all-8` | 10.63 | 10.43 | 2.26 | 2.36 | 80 → 1 |
| `double-groupby-1` | 5.17 | 5.39 | 2.06 | 2.38 | 13 → 1 |
| `double-groupby-5` | 8.61 | 8.34 | 3.92 | 3.73 | 65 → 1 |
| `double-groupby-all` | 13.08 | 11.82 | 6.35 | 5.53 | 130 → 1 |
| `high-cpu-1` | 49.47 | 49.38 | 49.27 | 50.02 | 1 → 1 |
| `high-cpu-all` | 298.73 | 318.90 | 296.48 | 318.40 | 22 → 22 |
| `lastpoint` | 902.12 | 1.71 | 910.35 | 1.66 | 100 → 1 |
| `groupby-orderby-limit` | 3.85 | 3.96 | 3.76 | 3.69 | 1 → 1 |

The native last-point query aggregates every column across the full day. The InfluxQL reader validates the snapshot on the first eligible read and remembers the oldest of the per-tag last timestamps. Later latest-point reads can skip older blocks. The difference is specific to these execution plans. Native threshold scans page at 100,000 input points and InfluxQL at 20,000 to respect the respective result budgets. All page transfers and decoding are timed.

## Load, first read and individual samples

Each link contains the fixture hash, loader measurements, logical request hashes, warm-ups, sorted latency samples and final store size. The first read shown is the first query family's warm-up, after a native count check. It includes snapshot validation for InfluxQL. Publication of a new index requires validation again. Rows per second uses the last durable acknowledgement. Flush time includes the whole load and final flush.

| Pass and API | Rows/s | Through flush (s) | Store (MiB) | First read (ms) |
| --- | ---: | ---: | ---: | ---: |
| [1 · native-raw](tsbs-optimized/pass1/native-raw.jsonl) | 204,474 | 4.240 | 7.53 | 1.17 |
| [1 · influxql-raw](tsbs-optimized/pass1/influxql-raw.jsonl) | 204,411 | 4.243 | 7.53 | 91.49 |
| [1 · native-rollup](tsbs-optimized/pass1/native-rollup.jsonl) | 199,378 | 4.358 | 13.45 | 1.05 |
| [1 · influxql-rollup](tsbs-optimized/pass1/influxql-rollup.jsonl) | 190,334 | 4.565 | 13.45 | 93.03 |
| [2 · native-raw](tsbs-optimized/pass2/native-raw.jsonl) | 197,009 | 4.401 | 7.53 | 0.80 |
| [2 · influxql-raw](tsbs-optimized/pass2/influxql-raw.jsonl) | 202,551 | 4.280 | 7.53 | 93.08 |
| [2 · native-rollup](tsbs-optimized/pass2/native-rollup.jsonl) | 191,742 | 4.530 | 13.45 | 1.00 |
| [2 · influxql-rollup](tsbs-optimized/pass2/influxql-rollup.jsonl) | 195,937 | 4.435 | 13.45 | 103.99 |

## Method and limitations

[Run the adapter](../../tools/tsbs/README.md) with 100 hosts and 10 timed queries per family. Pass one ran native raw, native rollups, InfluxQL raw, InfluxQL rollups. Pass two reversed the sequence. Between passes the reader gained response-header budgets, threshold range checks and unbucketed scalar reduction support. Both passes used the same TSBS statements, fixtures and logical request sequences. The four fresh stores in each pass received 864,000 rows each, with ten CPU fields per row, ten-second sampling, 24 hours, seed 123, 5,000-point write batches and durable writes. Rollups used one-minute and one-hour intervals per host.

The client and release server shared a 48 GiB Apple M4 Pro on macOS and used loopback HTTP. Each query ran after ingestion, with validation outside the timer. The client imports TSBS workload generators and runs its own loader and timing loop. Results do not establish peak concurrency, live-ingestion latency, cold performance on every query, or a ranking against competing systems.
