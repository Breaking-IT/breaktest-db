# TSBS CPU-only comparison for the 0.5.3 candidate

All 1,500 timed queries and 150 warm-ups passed simulator verification. Both passes used the same fixture and all 15 logical request hashes matched across all ten runs.

| Measure | v0.5.2 native | Candidate native | ClickHouse | Candidate InfluxQL | Candidate rollups |
|---|---:|---:|---:|---:|---:|
| Rows/s | 259,463 | 270,005 | 74,061 | 268,113 | 266,620 |
| Geometric mean P50 (ms) | 9.98 | 3.89 | 6.25 | 6.88 | 3.55 |
| Serial total (ms) | 1203.94 | 177.55 | 238.20 | 562.67 | 162.41 |
| Pass 1 total (ms) | 1213.41 | 178.14 | 239.03 | 563.85 | 162.76 |
| Pass 2 total (ms) | 1194.47 | 176.96 | 237.38 | 561.50 | 162.07 |

The serial total sums the arithmetic mean latency of one request per family. The geometric mean gives equal weight to relative differences between family medians. Neither measures saturation throughput.

## P50 latency in milliseconds

| Query | v0.5.2 native | Candidate native | ClickHouse | Candidate InfluxQL | Candidate rollups |
|---|---:|---:|---:|---:|---:|
| single-groupby-1-1-1 | 0.86 | 0.76 | 2.52 | 0.89 | 1.00 |
| single-groupby-1-1-12 | 5.31 | 4.42 | 2.53 | 16.02 | 3.71 |
| single-groupby-1-8-1 | 0.93 | 0.79 | 2.27 | 1.05 | 0.87 |
| single-groupby-5-1-1 | 1.28 | 0.86 | 2.41 | 1.18 | 1.70 |
| single-groupby-5-1-12 | 10.07 | 5.34 | 3.19 | 17.16 | 7.85 |
| single-groupby-5-8-1 | 1.41 | 0.94 | 2.80 | 1.18 | 1.22 |
| cpu-max-all-1 | 9.62 | 3.33 | 2.88 | 3.70 | 1.44 |
| cpu-max-all-8 | 9.96 | 3.61 | 4.66 | 4.00 | 1.21 |
| double-groupby-1 | 10.80 | 11.24 | 11.48 | 11.43 | 7.59 |
| double-groupby-5 | 14.25 | 13.67 | 14.14 | 14.11 | 9.55 |
| double-groupby-all | 16.69 | 16.36 | 16.93 | 16.21 | 10.04 |
| high-cpu-1 | 49.46 | 5.96 | 4.14 | 7.18 | 6.45 |
| high-cpu-all | 346.65 | 101.48 | 104.67 | 441.22 | 100.18 |
| lastpoint | 709.46 | 0.79 | 44.87 | 16.54 | 0.92 |
| groupby-orderby-limit | 4.24 | 4.31 | 3.89 | 4.97 | 4.49 |

## P95 latency in milliseconds

| Query | v0.5.2 native | Candidate native | ClickHouse | Candidate InfluxQL | Candidate rollups |
|---|---:|---:|---:|---:|---:|
| single-groupby-1-1-1 | 1.10 | 0.94 | 13.45 | 2.16 | 1.45 |
| single-groupby-1-1-12 | 5.68 | 5.03 | 3.47 | 21.44 | 5.01 |
| single-groupby-1-8-1 | 1.76 | 1.41 | 2.69 | 1.94 | 1.33 |
| single-groupby-5-1-1 | 1.49 | 1.00 | 11.56 | 1.55 | 2.81 |
| single-groupby-5-1-12 | 23.50 | 21.18 | 3.92 | 23.16 | 20.75 |
| single-groupby-5-8-1 | 1.55 | 1.13 | 3.17 | 1.43 | 2.27 |
| cpu-max-all-1 | 10.28 | 3.82 | 16.66 | 4.33 | 2.04 |
| cpu-max-all-8 | 10.97 | 3.88 | 5.62 | 4.54 | 1.67 |
| double-groupby-1 | 12.24 | 13.10 | 16.62 | 13.60 | 9.44 |
| double-groupby-5 | 15.88 | 15.25 | 21.00 | 16.23 | 11.31 |
| double-groupby-all | 17.97 | 18.54 | 27.97 | 17.81 | 12.43 |
| high-cpu-1 | 57.37 | 14.92 | 9.76 | 29.25 | 16.13 |
| high-cpu-all | 389.01 | 104.24 | 132.63 | 449.99 | 105.81 |
| lastpoint | 721.14 | 1.00 | 51.14 | 19.43 | 1.34 |
| groupby-orderby-limit | 5.19 | 6.62 | 4.90 | 6.86 | 5.51 |

## Method

The Go adapter uses upstream TSBS CPU-only generators at e0bac4d8fe42. One day of 10-second observations from 100 hosts gives 864,000 rows and 8.64 million metrics per database. Seed 123. A single client runs one warm-up and ten timed requests per family per pass. Percentiles use nearest ranks on 20 pooled samples. Timing includes transport, paging and decoding. The simulator checks every result outside the timer.

Fresh ARM64 Docker containers ran sequentially with four CPUs and 4 GiB each. Pass one ran the v0.5.2 release, ClickHouse 26.12.9.19, candidate native, candidate InfluxQL and native rollups. Pass two reversed the order. The v0.5.2 adapter uses per-field last aggregates. The candidate uses latest_by and dictionary encoding for raw threshold results. Both return all 21 columns. The ClickHouse table uses MergeTree ordered by hostname and time, LowCardinality tags, Int64 metrics and HTTP JSONCompact, with LIMIT 1 BY for latest rows. Only the rollups column uses precomputed summaries.

Rows/s averages two acknowledged loads with 5,000-row batches. BreakTest uses line protocol and ClickHouse uses synchronous CSV inserts. Acknowledgment semantics differ and larger batches may help ClickHouse. Read mode does not change the raw BreakTest writer. This is a warm, local, memory-sized comparison. Close differences may be noise. The run does not establish a general database ranking.

## Application regression checks

The candidate source is commit `5c9ace2` on top of `v0.5.2`. The package version remains 0.5.2 pending release preparation. Tests used disposable copies of both applications, with database dependencies or service and migration binary redirected to the candidate.

- BreakTest `b31b0355` passed 593 tests in bt-engine, bt-results, bt-local-db and bt-writer-db. Three were ignored.
- BreakTest Platform `0a7f8cf6` passed 537 chart, analytics and monitoring tests.
- BreakTest DB passed 473 release-mode tests with five ignored. The seven HTTP compatibility tests, TSBS Go tests and Go vet passed.

The parsed benchmark profile matched both products' run profiles. The first implementation triggered a server peak-memory alert in 22 of 24 pairs. Sharing the projection decoder across row consumers cut the Linux server executable by 158,952 bytes. The final candidate passed the repository's unchanged performance check across 48 pairs. The server peak-memory paired median increased 0.57%. Embedded and server ingestion throughput changed by −0.24% and +0.03%, respectively.

Embedded live-read P95 had a +18% paired median in the 48 pairs, with 28 slower pairs. A further 128 alternating pairs focused on this metric gave 37 µs for both medians, +1% paired median change and 64 slower pairs. No consistent regression was detected. These tests cover the selected product workloads only.

## Interpretation

Native serial time was 25.5% lower than ClickHouse and 85.3% lower than v0.5.2. Native had lower median latency than ClickHouse in 10 of 15 families. Removing lastpoint leaves 176.73 ms for native and 192.17 ms for ClickHouse. The candidate's first lastpoint calls took 13.57 and 18.85 ms. Warm calls reused a snapshot-specific lower bound and read the complete winning rows again.

ClickHouse remained faster on the two 12-hour single-host grouping queries, the single-host hourly maximum, the single-host threshold scan and the last-five query. Compared with v0.5.2, native double-groupby-1 and groupby-orderby-limit medians rose slightly. InfluxQL's all-host scan still makes 22 requests and returns ordinary rows. The new native dictionary representation does not apply to that protocol.
