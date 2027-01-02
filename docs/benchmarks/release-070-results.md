# BreakTest DB 0.7.0 benchmark results

These are measured workloads, not service-level guarantees. The historical tests used the Linux amd64 packaging rehearsal at `e8278d7` and v0.6.1. The subsequent compatibility correction affects generic dataset JSON statistics. It does not change the historical run endpoints. The TSBS and sustained ingestion measurements below are separate, earlier experiments.

## Historical Platform graphs and tables

Four migrated runs ranged from 2.09 to 3.24 GB, totaling 10.23 GB and 2,745,081,543 requests. Each build had two pinned CPUs and a 3 GiB limit. A separate client timed HTTP responses over isolated loopback with the file cache warmed. Each run used a fresh server. Two passes reversed the order of the builds.

| Operation | v0.6.1 median | 0.7.0 candidate median |
| --- | ---: | ---: |
| Open snapshot | 100.13 ms | 101.45 ms |
| Requests, 10-second buckets | 275.64 ms | 270.10 ms |
| One-minute zoom | 7.71 ms | 7.95 ms |
| Comparison | 282.04 ms | 278.71 ms |
| Sampler graph | 302.24 ms | 300.82 ms |
| Sampler statistics | 4.84 ms | 4.17 ms |
| Transaction statistics | 1.80 ms | 1.66 ms |
| Generator hardware | 248.85 ms | 253.11 ms |
| Errors, first 200 | 11.96 ms | 10.18 ms |
| Raw details, first 200 | 1.11 ms | 1.12 ms |

All 240 HTTP calls succeeded. Parsed responses matched across builds and passes except for process-specific snapshot usage and instance IDs. Independent aggregation of archived one-second data matched all 2,034 ten-second request counts and the sampler graph totals. Two source runs contained no finalized sampler or transaction rows. Both builds returned empty final tables there. Table and hardware medians exclude empty results. Timings exclude browser rendering.

| Across four runs | v0.6.1 | 0.7.0 candidate |
| --- | ---: | ---: |
| Sum of operation times, mean per pass | 4.907 s | 4.894 s |
| Server and reader CPU, mean per pass | 6.309 s | 6.313 s |
| Highest sampled anonymous memory | 83.51 MiB | 83.52 MiB |
| Highest container memory charge | 139.81 MiB | 142.21 MiB |

CPU includes process startup. Anonymous memory was sampled every 10 ms. The kernel's container peak includes charged file cache and kernel memory. Warm pages may be charged elsewhere. Treat these small differences as directional. A separate 51-run restoration covered 36 migrated and 15 native runs. All 561 cases matched, including three runs without graph data.

## Concurrent ingestion

In [four sustained Linux pairs](release-070-memory.md) the candidate held the offered Platform rate of 120,000 requests/s. Paired ingestion CPU rose 2.07%, filtered grouping p95 rose 2.75%, live p95 changed by +0.02% and saved p95 by −2.13%. The short default embedded build exceeded the 5% peak guardrail (+6.21%, 1.90 MiB). The short BreakTest release profile measured +1.01% and the hour replay +0.50%. See the [qualification record](../release-070-qualification.md) for the exception and build differences.

## Generic time series

The [TSBS CPU replay](tsbs-series/README.md) used the project's own adapters and ten fields per row. These are development results after series lookup improvements, not a head-to-head release retest.

| Hosts | Rows | Ingestion rows/s | Load CPU seconds | Disk growth | Verified families per path |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 8,640,000 | 165,500 | 32.3 | 83.62 MiB | 15/15 |
| 10,000 | 86,400,000 | 142,752 | 332.8 | 1,096.73 MiB | 15/15 |

At 10,000 hosts the 12-hour single-host maximum fell from 858.42 to 31.06 ms over JSON and from 796.81 to 30.20 ms over InfluxQL. These figures compare two development builds. Use the [paired measurements](tsbs-series/measurements.md), [earlier multi-engine comparison](tsbs-scale/README.md) and [reproduction instructions](../../tools/tsbs/README.md) together. Avoid comparing a later optimized run against an earlier competitor run as if they were a single trial.

For your own workload, use the same schema, precision, durability settings and data on both builds. Compare counts and values before comparing time. Record cold and warm runs separately and include the gateway in CPU and memory measurements when clients use it.
