# BreakTest DB on TSBS CPU-only

The largest median improvement came from `cpu-max-all-8`, which fell from 79.86 ms to 13.44 ms with grouped rollups. Full-row reads remained the slowest operations. The current raw reader decodes rows before applying the threshold or retaining the latest observation per hostname.

## Setup

This local run used a 48 GiB Apple M4 Pro on macOS 27.3, the working tree's release server built with Rust 1.98.1, Go 1.27.1 and [TSBS e0bac4d8fe42](https://github.com/timescale/tsbs/tree/e0bac4d8fe42). Each configuration used a fresh database. The raw run preceded the rollup run. Both used the same 100 hosts over 24 hours at 10-second intervals, seed 123, 864,000 rows and 8,640,000 CPU values. The fixture and all 15 request sequence hashes matched.

[Run instructions and methodology](../../tools/tsbs/README.md) · [Raw JSONL](tsbs-raw.jsonl) · [Rollup JSONL](tsbs-rollup.jsonl)

## Durable ingestion

One local writer sent up to 5,000 points per request. Throughput uses the last successful WAL acknowledgement. Store size sums logical file lengths after shutdown.

| Configuration | Rows/s | Values/s | Ack (s) | Including flush (s) | Store (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Raw | 219,086 | 2,190,859 | 3.944 | 3.960 | 7.53 |
| Per-host 1 min + 1 h | 215,291 | 2,152,914 | 4.013 | 4.041 | 13.45 |

## End-to-end query latency in milliseconds

One warm-up and 20 timed requests per family per configuration passed the independent reference checks. Timings include client decoding and all pages of a logical query. The 12-hour all-host threshold query used five HTTP requests. Validation runs outside the timer. P95 is the second slowest observation. Treat small differences as inconclusive given the single run per configuration.

| Query | Raw P50 | Rollup P50 | Raw P95 | Rollup P95 |
| --- | ---: | ---: | ---: | ---: |
| `single-groupby-1-1-1` | 2.75 | 2.43 | 3.08 | 3.09 |
| `single-groupby-1-1-12` | 27.88 | 12.10 | 29.30 | 13.74 |
| `single-groupby-1-8-1` | 3.34 | 2.47 | 3.75 | 2.97 |
| `single-groupby-5-1-1` | 6.25 | 4.81 | 7.45 | 7.78 |
| `single-groupby-5-1-12` | 62.21 | 15.74 | 64.72 | 22.14 |
| `single-groupby-5-8-1` | 6.86 | 4.07 | 7.96 | 5.00 |
| `cpu-max-all-1` | 72.40 | 13.70 | 76.67 | 15.13 |
| `cpu-max-all-8` | 79.86 | 13.44 | 82.11 | 15.38 |
| `double-groupby-1` | 3.63 | 2.73 | 4.19 | 3.36 |
| `double-groupby-5` | 5.67 | 4.97 | 6.07 | 5.66 |
| `double-groupby-all` | 8.35 | 7.12 | 8.49 | 7.72 |
| `high-cpu-1` | 303.12 | 308.02 | 312.26 | 318.03 |
| `high-cpu-all` | 448.15 | 454.59 | 476.27 | 489.12 |
| `lastpoint` | 828.63 | 846.20 | 843.93 | 852.08 |
| `groupby-orderby-limit` | 2.09 | 2.42 | 3.16 | 3.20 |
