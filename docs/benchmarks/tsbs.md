# TSBS CPU-only compatibility on PR #36

All 15 families passed on each path. The default release build at `03a75fc` ran on an Apple M4 Pro with 48 GiB RAM. Each fresh store received the same 864,000 rows from 100 hosts over 24 hours at 10-second intervals. Both the input file and all logical query sequence hashes matched. The test used seed 123, a serial client and durable writes.

[Reproduction and protocol details](../../tools/tsbs/README.md) · [Native](tsbs-native.jsonl) · [Native with rollups](tsbs-rollup.jsonl) · [InfluxQL](tsbs-influxql.jsonl)

## One timed observation per family after one warm-up

Times in milliseconds include all HTTP requests and client assembly. Each result was checked against the simulator outside the timer. These observations show the work required for compatibility. Use repeated runs before making throughput or tail-latency claims.

| Family | Native ms | Rollups ms | InfluxQL ms | Native calls | InfluxQL calls |
| --- | ---: | ---: | ---: | ---: | ---: |
| `single-groupby-1-1-1` | 0.80 | 0.93 | 3.82 | 1 | 1 |
| `single-groupby-1-1-12` | 5.92 | 6.61 | 34.21 | 1 | 1 |
| `single-groupby-1-8-1` | 0.75 | 0.89 | 29.40 | 1 | 8 |
| `single-groupby-5-1-1` | 1.13 | 2.14 | 16.05 | 1 | 5 |
| `single-groupby-5-1-12` | 10.99 | 18.69 | 168.65 | 1 | 5 |
| `single-groupby-5-8-1` | 1.24 | 1.38 | 147.69 | 1 | 40 |
| `cpu-max-all-1` | 11.64 | 2.92 | 233.22 | 1 | 10 |
| `cpu-max-all-8` | 10.16 | 2.63 | 1811.23 | 1 | 80 |
| `double-groupby-1` | 5.31 | 2.23 | 682.65 | 1 | 13 |
| `double-groupby-5` | 9.27 | 4.72 | 3443.51 | 1 | 65 |
| `double-groupby-all` | 14.89 | 6.97 | 6933.85 | 1 | 130 |
| `high-cpu-1` | 49.40 | 51.08 | 56.48 | 1 | 1 |
| `high-cpu-all` | 328.26 | 325.12 | 1064.89 | 5 | 22 |
| `lastpoint` | 985.67 | 910.89 | 11617.99 | 1 | 100 |
| `groupby-orderby-limit` | 3.14 | 3.01 | 8.48 | 1 | 1 |

The largest request counts come from separate single-field reducers, one query per host for the latest complete row, and time windows sized to the compatibility reader’s input budgets. InfluxQL uses raw points to merge duplicate timestamps. The native aggregate path can combine multiple fields and use stored summaries. The two paths return equivalent results on this complete, append-only fixture.
