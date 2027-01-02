# InfluxQL compatibility and native execution benchmarks

The [optional InfluxQL gateway](../tools/influxql/README.md#try-an-existing-grafana-influxql-dashboard) allowed the tested Grafana queries to run unchanged. InfluxDB 1.8.10 was faster on most panels. The local snapshot gateway cut median direct latency by 52% compared with the previous HTTP gateway.

See the [subsequent four-path UniFi comparison](benchmarks/unifi-four-paths.md) for CPU and memory measurements and the changes to signed integer means, grouped selectors and raw batch reuse. The dashboard results below predate those changes.

## Grafana replay

A local InfluxDB 1.8.10 instance restored two UniFi shards from the 2 November 2026 Hetzner incremental backup. A separate local BreakTest DB store received 366,094 timestamped rows across seven tables. Tag columns were mapped explicitly and hyphenated field names mapped to SQL identifiers. Where tags and fields shared a name, the import kept the tag. This was a dashboard compatibility test, not a complete migration of every field or database.

The targets came from an older offline Grafana snapshot. A disposable Grafana 11.6.1 instance used the same InfluxQL datasource UID, database and settings for both servers. Only the URL changed between runs. The test sent panel targets to Grafana's query API with dashboard variables expanded for the all-devices view and a one-minute interval, from 12:00 to 13:00 UTC on 2 November 2026. Grafana generated the same queries on both sides. The test verified the active backend after each switch to avoid measuring the previous cached datasource.

The 56 panel requests matched, including the same six empty results. Time-series timestamps, labels and values were compared in order. Tables were compared by column name and row contents, ignoring order. All 13 query-backed variables returned the same choices. Panel rendering, alerts, individual device selections and collapsed panels outside this sample were not tested.

| UniFi dashboard | Requests | Previous gateway | Native snapshot | InfluxDB 1.8.10 | Native wins vs InfluxDB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Switches | 7 | 9.26 ms | 24.22 ms | 16.18 ms | 3 |
| Access points | 25 | 22.21 ms | 7.42 ms | 6.89 ms | 8 |
| Clients | 24 | 30.31 ms | 27.34 ms | 26.98 ms | 9 |
| All | 56 | 25.05 ms | 17.00 ms | 17.69 ms | 20 |

Each panel was warmed once and timed three times in alternating backend order. Each table entry is the median of per-panel medians, including local Grafana HTTP and frame conversion. Requests ran serially. The baseline and native runs each alternated with InfluxDB. Its median was 18.97 ms during the baseline run and 17.69 ms during the native run. The seven switch panels were particularly variable, with InfluxDB moving from 24.39 to 16.18 ms. The sum of all 56 panel medians was 1,397 ms for the previous gateway, 986 ms for native and 926 ms for the paired InfluxDB run. These figures exclude rendering and concurrent dashboard load.

A follow-up repeated the seven switch panels 11 times per endpoint after warmup. The median was 22.08 ms for the previous gateway, 15.62 ms for native and 21.09 ms for InfluxDB. The original switch slowdown did not repeat consistently. The PoE panel still took 25.00 ms through Grafana versus 22.08 ms previously, while its direct query improved from 2.88 to 2.67 ms.

## Direct InfluxQL HTTP requests

All three endpoints replayed the same 55 distinct statements captured from Grafana on loopback. One warmup preceded five measured reads per statement, reversing endpoint order each round. Series matched on every replay after normalizing series order. The native gateway improved all 55 query medians over the previous gateway. InfluxDB was faster on 48 of 55.

| Metric | Previous gateway | Native snapshot | InfluxDB 1.8.10 |
| --- | ---: | ---: | ---: |
| Median of query medians | 6.31 ms | 3.04 ms | 2.85 ms |
| Sum of query medians | 565.89 ms | 220.41 ms | 203.72 ms |
| Client satisfaction grouped by name and MAC | 20.83 ms | 7.23 ms | 6.58 ms |
| Sampled peak RSS | 57.09 MiB | 36.52 MiB | 68.67 MiB |

RSS was sampled with ps at roughly 50 ms intervals during the direct comparison on the same Mac. The previous gateway includes its Rust server, summed at each sample. Grafana is excluded. These are warm process measurements and short peaks can be missed.

The [optional local reader](../tools/influxql/README.md#try-an-existing-grafana-influxql-dashboard) links Rust into the Go process. It skips unrequested columns on eligible bounded reads, groups by tag values and passes typed batches without an internal HTTP request or JSON encoding. The public InfluxQL response remains JSON. The original databases and dashboards were not modified.

## Longer UniFi windows

This follow-up used all 366,094 imported rows and the same three dashboards. The seven tables overlap for just over 32 hours. Every window ends at 00:00 UTC on 3 November 2026, exclusive. The one-hour control here is a different hour from the original noon replay. Grafana's point budget increased with the window to hold the interval at one minute. The native gateway ran on a flushed local copy with no writes. InfluxDB 1.8.10 used the original restored shards.

### Direct comparison

All 55 statements ran on both engines. InfluxDB completed every statement. The table compares the **same 31 statements** that succeeded on both engines at every duration. This prevents a slow query disappearing from the timings when it hits a limit. Each entry is the median of per-statement medians, measured over five serial reads after a result check and warmup. Endpoint order alternated. Direct requests include HTTP transfer and exclude client-side JSON parsing.

| Window | Matched out of 55 | InfluxDB, fixed 31 | BreakTest, fixed 31 | BreakTest wins out of 31 |
| --- | ---: | ---: | ---: | ---: |
| 1 h | 55 | 0.99 ms | 1.11 ms | 12 |
| 3 h | 55 | 1.85 ms | 2.57 ms | 9 |
| 6 h | 55 | 2.80 ms | 3.97 ms | 11 |
| 12 h | 33 | 4.87 ms | 7.80 ms | 12 |
| 24 h | 31 | 7.21 ms | 14.52 ms | 15 |
| 32 h | 31 | 10.54 ms | 19.01 ms | 15 |

For the full set of 55, InfluxDB and BreakTest medians were 2.73 and 2.78 ms at one hour, 4.92 and 7.32 ms at three hours, and 7.54 and 14.51 ms at six hours. Every successful direct result matched after sorting series and preserving point order. Peak RSS sampled during the direct run was 243 MiB for InfluxDB and 222 MiB for BreakTest. Processes stayed warm across windows, and failed requests also contributed to memory usage.

### What changes at 32 hours

| Query | InfluxDB | BreakTest | Output rows |
| --- | ---: | ---: | ---: |
| Sum of client transmit and receive rates by minute and OUI | 210.15 ms | 133.99 ms | 48,055 |
| Derivatives of grouped radio counter sums | 114.63 ms | 64.63 ms | 5,751 |
| Mean access point CPU by minute and name | 9.00 ms | 8.69 ms | 5,760 |
| Latest five client fields by group | 7.32 ms | 115.83 ms | 75 |
| Latest four wired client fields by group | 1.96 ms | 59.35 ms | 23 |

BreakTest's five-field last-value query grew from 5.70 ms at one hour to 115.83 ms at 32 hours. InfluxDB grew from 4.02 to 7.32 ms. Prioritize a newest-first scan that stops once the engine can prove it has the last non-null value for each requested field and group.

At 12 hours, 22 queries exceeded the gateway's 50,000 input rows. The affected queries include raw client observations, derivatives, five distinct counts and two means on integer fields. A distinct hostname count returned only five rows on InfluxDB. The gateway currently reduces floating-point means in Rust and falls back to raw input for integer means. Native integer means and distinct counts could remove those seven avoidable failures. Large raw results also need bounded streaming through the gateway.

At 24 and 32 hours, two more queries reported an invalid or truncated snapshot result. Both compute derivatives of grouped client traffic sums. Their 32-hour InfluxDB results contained 87,250 and 86,739 observations, above the gateway's 50,000 output rows.

### Grafana replay

Each backend received the 56 panel requests in one warmup and three measured passes for each window. The order alternated by pass. The test switched the datasource URL and checked the active backend. It compared frame values in order for time series and ignored table row and column order. Timings include Grafana frame conversion and local HTTP, excluding browser rendering.

| Window | Panels matching on every pass | InfluxDB, fixed 31 | BreakTest, fixed 31 |
| --- | ---: | ---: | ---: |
| 1 h | 56/56 | 16.45 ms | 16.80 ms |
| 3 h | 56/56 | 22.67 ms | 23.74 ms |
| 6 h | 55/56 | 25.76 ms | 28.29 ms |
| 12 h | 33/56 | 28.07 ms | 30.19 ms |
| 24 h | 31/56 | 33.56 ms | 36.61 ms |
| 32 h | 31/56 | 32.04 ms | 42.02 ms |

At 32 hours all seven switch panels matched, along with 18 of 25 access point panels and six of 24 client panels. The 55 direct statements came from nonempty Grafana frames. The full panel replay also exercised queries that produced no frames.

**Bucket check.** With five-minute buckets, the two 32-hour traffic derivative queries matched InfluxDB with 17,583 and 16,997 rows. At 30 minutes the two integer means still hit the input cap despite returning just 256 observations each in InfluxDB. Wider buckets help with output volume but leave raw input scans unchanged.

**Intermittent failure.** Client panel 15 failed once at six hours. Repeating its two-field derivative query directly returned the expected empty result 20/20 times on InfluxDB and 15/20 times on BreakTest. The other five attempts hit the input cap. The gateway includes the ordered dimension indices in its raw cache key, while InfluxQL can supply dimensions in map iteration order. Two field iterators can charge the same rows twice. A temporary build sorting the indices before cache lookup returned the correct empty result 50/50 times. The measurements above use the original build. The experiment did not change the gateway or raise its limits.

## Native Rust measurements

Release builds on the same Mac used a read-only local Domoticz archive and temporary 50-second performance-run fixtures. The baseline was built from the working tree before these changes. Five paired runs alternated order. Each case had one warmup and seven measured reads per run. Numbers are medians of run medians. Output hashes matched for existing queries. The JSON rank tests also checked every result against SQL after dropping the extra native bucket timestamp.

| Domoticz query, one day | Earlier SQL | Current SQL | Current JSON |
| --- | ---: | ---: | ---: |
| P95 | 8.31 ms | 2.03 ms | 2.07 ms |
| P50, P95 and P99 | 8.38 ms | 2.04 ms | 2.04 ms |
| P50 and P95 by measurement | 8.27 ms | 2.16 ms | 2.14 ms |
| Temperature P95 | 3.65 ms | 1.75 ms | 1.82 ms |

JSON percentile requests are new. The median high-water RSS sampled after SQL rank requests dropped from 7.73 to 7.11 MiB. This is process RSS at sampling points, not a continuous peak allocation trace.

| Control suite | Sum of earlier case medians | Current | Earlier main-suite RSS | Current |
| --- | ---: | ---: | ---: | ---: |
| Domoticz, 13 existing JSON cases | 40.28 ms | 41.07 ms | 8.30 MiB | 8.28 MiB |
| Platform HTTP, 18 cases | 18.06 ms | 17.74 ms | 4.44 MiB | 4.48 MiB |
| Embedded, 18 cases | 10.86 ms | 10.76 ms | 12.23 MiB | 12.53 MiB |

Platform and embedded use the run API. These are regression controls for reads, with no change to run storage or ingestion. Individual short queries varied. A separate eight-pair check with 41 timed reads per query measured 0.933 to 0.950 ms for Platform distinct labels and 0.1345 to 0.1350 ms for embedded ten-second filtered metrics. Small differences should be treated as inconclusive.

To repeat the native workload use `tools/query_paths.py` with the release server, schema_bench and query_paths binaries named server, embedded and driver in one directory. Supply the archive root and the two run profile JSON files as positional arguments. Use `--suite ranks_sql` on the baseline, `--suite ranks` for current SQL and JSON, and `main`, `metrics` and `statistics` for controls. The private backup and dashboard definitions are excluded. The [synthetic comparison](../tools/influxql/README.md#repeat-the-comparison) needs no private data.
