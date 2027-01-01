# Optional BreakTest workload performance

## Sliding windows and the shared request limit

The review fixes in `b375586` were compared separately with main (`0d94d8a`) and the preceding PR head (`014b3d3`). The earlier results below describe earlier commits. All tables in this section report median within-pair changes. Higher throughput and query counts are better. Lower times and memory are better.

The dashboard tracks a moving interval and a fixed interval independently. A regression test compares the first query after each of four watermark advances with a normal read while a historical reader is also active. Snapshots still expire after five seconds of inactivity and share a 16-second, 512-row budget. The maximum encoded request size remains 8 MiB.

### Release comparison

Both 48-pair comparisons passed the repository's 20-metric gate. Embedded and server ingestion retained their throughput and CPU gains against main. Server sealing took longer in 29 of 48 pairs against the previous head, with a paired median increase of 9.02%. Against main the change was −0.95%.

| Workload | Metric | vs main | vs prior PR head |
| --- | --- | ---: | ---: |
| embedded | rows_per_s | +6.43% | -0.49% |
| embedded | peak_rows_s | +7.01% | +0.54% |
| embedded | ingest_cpu_ms | -7.04% | -0.07% |
| embedded | cpu_ms | -0.91% | -0.57% |
| embedded | live_p95_us | +4.27% | +2.26% |
| embedded | query_p95_us | +2.88% | +1.13% |
| embedded | seal_ms | +0.64% | +0.65% |
| embedded | live_rss_mib | -0.46% | -0.35% |
| embedded | peak_mib | +0.32% | +0.11% |
| embedded | bundle_bytes | -0.00% | -0.00% |
| server | rows_per_s | +7.57% | +0.59% |
| server | peak_rows_s | +7.83% | +1.40% |
| server | ingest_cpu_ms | -7.56% | -0.33% |
| server | cpu_ms | -4.42% | -0.24% |
| server | live_p95_us | -1.93% | +1.63% |
| server | query_p95_us | +0.61% | +0.30% |
| server | seal_ms | -0.95% | +9.02% |
| server | live_rss_mib | +0.38% | +0.38% |
| server | peak_mib | +0.96% | -0.25% |
| server | bundle_bytes | -0.00% | +0.00% |

### Four producers

The workload includes concurrent reads of a fixed two-second interval. Each baseline ran twice with 40 pairs per comparison. The first and second sets used opposite baseline order. Against the previous head, throughput fell in 43 of 80 pairs and live p95 fell in 44. There is no statistical gate for this benchmark.

| Workload | Metric | vs main | vs prior PR head |
| --- | --- | ---: | ---: |
| Four producers | rows_s | +2.94% | -1.27% |
| Four producers | live_p95_ms | -1.40% | -4.11% |
| Four producers | live_queries | +2.79% | +0.23% |
| Four producers | cpu_ms | -5.55% | -0.57% |
| Four producers | sealed_ms | +1.35% | -3.52% |
| Four producers | live_mib | -1.72% | -0.72% |

### Sliding windows under paced ingestion

The concurrent diagnostic described below used 12 rounds with main, the previous PR head and the review fixes. Each build ingested 1.2 million rows over ten seconds with matching chart digests. The snapshot test confirms that a shifted interval can be served during a commit. End-to-end live p95 did not measurably improve in this sample. The benchmark includes HTTP, scheduling and queries outside commits.

| Workload | Metric | vs main | vs prior PR head |
| --- | --- | ---: | ---: |
| Paced | batch_p95_ms | -4.01% | -1.20% |
| Paced | live_p95_ms | +2.63% | +1.14% |
| Paced | first_saved_p95_ms | -4.24% | -11.53% |
| Paced | saved_p95_ms | -24.28% | -13.64% |
| Paced | seal_ms | +1.25% | +2.89% |
| Paced | ingest_cpu_ms | -6.88% | -0.16% |

The sequential checks against main used the same commands as the original comparison. The following small samples are descriptive.

| Workload | Pairs | Metric | Paired change |
| --- | ---: | --- | ---: |
| Paced | 2 | batch_p95_ms | -15.02% |
| Paced | 2 | live_p95_ms | -6.41% |
| Paced | 2 | saved_p95_ms | +11.40% |
| Paced | 2 | seal_ms | -19.59% |
| Paced | 2 | ingest_cpu_ms | +17.98% |
| Cardinality | 4 | rows_s | +28.20% |
| Cardinality | 4 | live_p95_ms | -12.48% |
| Cardinality | 4 | saved_p95_ms | -8.62% |
| Cardinality | 4 | cpu_ms | -8.99% |
| Errors | 4 | rows_s | -0.45% |
| Errors | 4 | live_p95_ms | +14.05% |
| Errors | 4 | saved_p95_ms | +9.73% |
| Errors | 4 | cpu_ms | -1.64% |

To reproduce, use the commands under [Reproduction](#reproduction) with the review build as `NEW` and each baseline in turn as `BASE`. Use 48 rounds for the release comparison and two runs of 40 pairs for the parallel comparison. The other sequential checks use main as the baseline.

## Four-producer follow-up

The original four-producer comparison later in this report raised a question about live-query latency. The follow-up build `79d7113` restricts dashboard snapshots to the requested cached interval, moves pending chart keys directly into their destination maps and sends in-memory HTTP headers and bodies in one vectored write when possible. The reader admission policy and streamed responses are unchanged.

Each cell is the median of within-pair percentage changes. Higher throughput and query counts are better. Lower times and memory are better. Both comparisons use the same release profile and unmodified benchmark scripts. The preceding build is `449e10c` and main is `0d94d8a`.

### Parallel HTTP producers

Four producers sent 100 simulated seconds each while a client queried live data. The harness checked total request counts and sealed aggregate digests. Each comparison used two independent sets of 40 pairs with alternating execution order. The combined column uses all 80 pairs.

| Baseline | Measure | First 40 | Next 40 | Combined |
| --- | --- | ---: | ---: | ---: |
| Main | rows_s | +3.50% | +1.79% | +2.77% |
| Main | live_p95_ms | -7.80% | -4.23% | -5.76% |
| Main | live_queries | +2.21% | +2.66% | +2.27% |
| Main | cpu_ms | -5.05% | -4.58% | -4.84% |
| Main | sealed_ms | +6.28% | +1.69% | +3.07% |
| Main | live_mib | -1.79% | +0.36% | -0.82% |
| Preceding build | rows_s | -1.41% | +0.89% | -0.12% |
| Preceding build | live_p95_ms | -0.84% | -3.13% | -1.67% |
| Preceding build | live_queries | +4.15% | +5.97% | +4.58% |
| Preceding build | cpu_ms | -1.36% | -1.07% | -1.19% |
| Preceding build | sealed_ms | +4.92% | +2.84% | +3.68% |
| Preceding build | live_mib | -2.28% | -0.93% | -1.39% |

Compared with main, the candidate had higher throughput in 53 of 80 pairs and lower live p95 in 53 of 80. Against the preceding build the throughput split was 40 of 80. The wider variation in the original comparison did not recur. The small increase in sealed time is one post-finalization query per run. Its median moved from 0.524 to 0.548 ms against main.

### Release profile

Each comparison ran 48 pairs per mode with 12 live repeats and 10-second blocks. The repository checker evaluates 20 metrics across both modes.

| Mode | Metric | vs main | vs preceding build |
| --- | --- | ---: | ---: |
| embedded | rows_per_s | +5.82% | +3.89% |
| embedded | peak_rows_s | +7.21% | +3.82% |
| embedded | ingest_cpu_ms | -6.09% | -3.24% |
| embedded | cpu_ms | -0.42% | -0.35% |
| embedded | live_p95_us | -1.02% | -4.91% |
| embedded | query_p95_us | +2.85% | +1.68% |
| embedded | seal_ms | -2.41% | +0.71% |
| embedded | live_rss_mib | +0.97% | +0.07% |
| embedded | peak_mib | +0.36% | -0.73% |
| embedded | bundle_bytes | -0.00% | -0.00% |
| server | rows_per_s | +5.41% | +2.55% |
| server | peak_rows_s | +5.25% | +2.49% |
| server | ingest_cpu_ms | -7.55% | -3.34% |
| server | cpu_ms | -4.45% | -2.10% |
| server | live_p95_us | +0.21% | +0.77% |
| server | query_p95_us | +0.29% | -1.27% |
| server | seal_ms | -5.97% | +0.66% |
| server | live_rss_mib | -0.79% | -1.25% |
| server | peak_mib | +0.29% | +1.34% |
| server | bundle_bytes | -0.00% | +0.00% |

Both comparisons passed the repository performance gate. These are local results on the same Apple M4 Pro, with separate paired runs per baseline. The parallel benchmark has no timing gate. Its throughput includes client overhead and concurrent queries, so small changes can vary with scheduling.

### Other checks

All tag throughput floors passed. Four pairs of high-cardinality and error workloads matched query digests. Their paired median throughput changes against main were +23.5% and +0.9%, respectively. The small samples limit how much to infer from those timings.

The paced workload ran four producers for ten seconds at 120,000 rows per second. Timing varied substantially in the first two pairs, so the comparison included six more pairs. Each column shows median within-pair changes against main.

| Metric | First 2 | Next 6 | All 8 |
| --- | ---: | ---: | ---: |
| elapsed_s | -0.01% | +0.01% | -0.00% |
| batch_p95_ms | +19.06% | -14.10% | -1.81% |
| live_p95_ms | +33.06% | -16.12% | +8.86% |
| saved_p95_ms | +31.04% | +19.75% | +19.75% |
| seal_ms | +9.33% | +23.01% | +17.25% |
| ingest_cpu_ms | +41.82% | -10.61% | -4.43% |

Both builds completed the target workload with matching live and saved results. Sealing and the saved query p95 were slower in seven of the eight pairs against main. The medians per build were 62.4 and 74.4 ms for sealing and 0.600 and 0.753 ms for saved query p95. Each initial saved sweep contained only nine observations, so p95 was the slowest query in that sweep.

A separate comparison against `449e10c` ran six pairs with `--saved-passes 12`. The first sweep follows a process restart and summary query. The full measurement covers 108 saved queries per run, including that first sweep.

| Metric | Preceding build median | Follow-up median | Paired change | Slower pairs |
| --- | ---: | ---: | ---: | ---: |
| batch_p95_ms | 3.443 | 4.520 | +25.12% | 5/6 |
| live_p95_ms | 2.115 | 2.239 | +10.64% | 4/6 |
| first_saved_p95_ms | 0.682 | 0.748 | +11.96% | 5/6 |
| saved_p95_ms | 0.519 | 0.564 | +12.10% | 5/6 |
| seal_ms | 69.076 | 74.245 | +15.27% | 4/6 |
| ingest_cpu_ms | 459.307 | 674.871 | +10.23% | 5/6 |

### Concurrent paced check

As a diagnostic for varying background load, a local wrapper ran the existing `sustained_run_bench.measure` function in three independent processes on the same host. Each round launched main, the preceding build and the follow-up with 17 ms between scheduled starts, rotating their order. Each process used four producers, ten seconds, 50 ms batches, one synthetic probe every three seconds, live reads and 12 saved passes. The three servers shared host resources, so these measurements supplement the sequential tests. They do not replace them.

| Metric | Main median | Preceding median | Follow-up median | Paired vs main | Paired vs preceding |
| --- | ---: | ---: | ---: | ---: | ---: |
| batch_p95_ms | 3.280 | 2.627 | 2.805 | +3.46% | +2.75% |
| live_p95_ms | 1.094 | 1.285 | 1.283 | +12.40% | -2.21% |
| first_saved_p95_ms | 0.664 | 0.747 | 0.681 | +1.26% | -12.37% |
| saved_p95_ms | 0.480 | 0.552 | 0.492 | +2.30% | -1.59% |
| seal_ms | 140.166 | 139.673 | 137.336 | -3.34% | -0.16% |
| ingest_cpu_ms | 403.565 | 384.892 | 369.482 | -7.77% | -2.46% |

All 12 rounds matched the same saved chart digest. The sequential increases in sealing time and saved query latency against the preceding build did not recur in the concurrent check. Paced live p95 remained higher against main in both comparisons (+8.86% sequential, +12.40% concurrent). The maximum-throughput benchmark showed lower live p95 against main in both sets of 40 pairs. These workloads differ in request pacing, chart interval and background monitoring. The improvements under maximum load do not establish equal or better latency at a fixed arrival rate.

To reproduce the follow-up, use the build commands under [Reproduction](#reproduction) with `NEW` pointing to the follow-up and `BASE` pointing to each baseline in turn. Run the parallel command twice with 40 pairs, and the release comparison once with 48 rounds for each baseline. For the paced workload use main as the baseline and run with two and six pairs.

## Original comparison

Local Apple M4 Pro, macOS arm64, rustc 1.98.1. Baseline `0d94d8a` and candidate `449e10c` used the same release build command and default features. All BreakTest comparisons use the full build. The dataset comparison used the standalone generic build of `139c3ce`. The later COPY optimization is excluded from that build.

### BreakTest release comparison

Before the COPY optimization, 72 paired runs of `139c3ce` showed two statistically significant regressions. Embedded peak throughput fell 1.46% and server ingestion CPU rose 3.26%. The final build reuses per-label response sums and counts for single-location batches, avoiding a second grouping pass. Multi-location batches keep the per-series calculation.

Both comparisons passed the repository performance gate after this change. None of the 20 metrics triggered an alert in either comparison or across the combined sample. The 48-pair comparison ran first, followed by the standard 24-pair CI comparison. The table shows median percentage changes within pairs for each run and for the combined samples. Each pair used the same profile. The harness alternated execution order. Positive throughput changes and negative time and memory changes favor the candidate.

| Mode | Metric | CI 24 | Extended 48 | All 72 | Slower pairs | Combined alert |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| embedded | peak_rows_s | +2.87% | +3.18% | +2.89% | 4 | — |
| embedded | rows_per_s | +13.69% | +2.40% | +4.12% | 17 | — |
| embedded | ingest_cpu_ms | -4.10% | -4.00% | -4.00% | 17 | — |
| embedded | cpu_ms | -4.37% | -0.85% | -1.21% | 22 | — |
| embedded | live_rss_mib | +0.61% | +0.45% | +0.59% | 44 | — |
| embedded | peak_mib | +1.61% | +0.57% | +0.97% | 46 | — |
| embedded | live_p95_us | -3.52% | -3.65% | -3.53% | 30 | — |
| embedded | query_p95_us | +6.86% | +0.25% | +0.25% | 37 | — |
| embedded | seal_ms | -1.75% | -0.34% | -0.34% | 36 | — |
| embedded | bundle_bytes | -0.02% | -0.00% | -0.00% | 26 | — |
| server | peak_rows_s | -1.02% | +4.77% | +3.47% | 30 | — |
| server | rows_per_s | +10.74% | +2.32% | +2.70% | 28 | — |
| server | ingest_cpu_ms | -4.14% | -4.77% | -4.67% | 18 | — |
| server | cpu_ms | -3.35% | -1.74% | -2.11% | 22 | — |
| server | live_rss_mib | +4.03% | -0.23% | +0.42% | 37 | — |
| server | peak_mib | +1.27% | -0.95% | -0.34% | 35 | — |
| server | live_p95_us | -8.34% | +0.27% | -1.79% | 34 | — |
| server | query_p95_us | -28.09% | -3.61% | -10.09% | 27 | — |
| server | seal_ms | +12.03% | -2.56% | -2.30% | 34 | — |
| server | bundle_bytes | -0.00% | +0.00% | -0.00% | 32 | — |

The repository checker uses a one-sided paired sign test with a family-wise significance level of 0.05 across 20 metrics and a 5% margin for embedded peak memory. A pass cannot establish equivalence. Background activity on this shared machine varied considerably. The fixed 300-second block fixture matched payloads and query results. The timed 10-second block runs allowed storage layout variation and checked query digests.

### Additional workloads

These are medians per build. Small samples are useful for checking behavior under load but give limited precision for timing.

| Workload | Pairs | Metric | Main | Candidate |
| --- | ---: | --- | ---: | ---: |
| Four parallel producers | 8 | rows_s | 2,972,176.357 | 2,398,137.895 |
| Four parallel producers | 8 | live_p95_ms | 2.846 | 4.019 |
| Four parallel producers | 8 | sealed_ms | 1.373 | 0.850 |
| Four parallel producers | 8 | cpu_ms | 201.817 | 197.733 |
| Four parallel producers, repeat | 32 | rows_s | 3,673,101.813 | 3,652,902.630 |
| Four parallel producers, repeat | 32 | live_p95_ms | 2.160 | 2.220 |
| Four parallel producers, repeat | 32 | sealed_ms | 0.715 | 0.856 |
| Four parallel producers, repeat | 32 | cpu_ms | 196.884 | 193.464 |
| Four parallel producers, combined | 40 | rows_s | 3,537,432.970 | 3,507,529.786 |
| Four parallel producers, combined | 40 | live_p95_ms | 2.278 | 2.483 |
| Four parallel producers, combined | 40 | sealed_ms | 0.797 | 0.856 |
| Four parallel producers, combined | 40 | cpu_ms | 201.230 | 193.464 |
| Cardinality | 4 | rows_s | 558,773.656 | 606,479.728 |
| Cardinality | 4 | live_p95_ms | 13.917 | 17.884 |
| Cardinality | 4 | saved_p95_ms | 16.833 | 9.228 |
| Cardinality | 4 | cpu_ms | 119.547 | 120.585 |
| Errors | 4 | rows_s | 689,821.931 | 685,904.467 |
| Errors | 4 | live_p95_ms | 11.407 | 9.403 |
| Errors | 4 | saved_p95_ms | 7.621 | 7.488 |
| Errors | 4 | cpu_ms | 61.519 | 63.830 |
| Paced producers | 2 | rows | 1,200,000.000 | 1,200,000.000 |
| Paced producers | 2 | create_ms | 50.490 | 23.621 |
| Paced producers | 2 | elapsed_s | 9.957 | 9.957 |
| Paced producers | 2 | batch_p95_ms | 8.093 | 7.895 |
| Paced producers | 2 | live_p95_ms | 6.222 | 5.705 |
| Paced producers | 2 | saved_p95_ms | 1.963 | 1.496 |
| Paced producers | 2 | seal_ms | 76.523 | 63.071 |
| Paced producers | 2 | ingest_cpu_ms | 441.117 | 407.632 |
| Generic datasets | 20 | append_ms | 13.797 | 12.439 |
| Generic datasets | 20 | flush_ms | 23.917 | 22.295 |
| Generic datasets | 20 | query_ms | 5.851 | 6.161 |
| Generic datasets | 20 | dataset_bytes | 143,036.000 | 143,036.000 |

The eight-pair parallel test showed a large drop that shrank on repeat. Across all 40 pairs, the median **within-pair** throughput change was −1.62% (21 slower pairs), live p95 was +8.44% (23 slower pairs), and CPU time was −3.14%. These results leave uncertainty around concurrent queries. The difference between the two runs also illustrates why medians per build can differ from paired changes. The parallel test has no automated timing gate.

All four tag throughput checks passed. The paced runs used four workers, each run recording 1.2 million rows over ten seconds. Parallel and workload comparisons verified matching aggregate or query results.

## Reproduction

Build each revision with `cargo build --locked --release --example schema_bench --bin breaktest-db`. Copy the example and binary into each comparison directory as `embedded` and `server`. Set `BASE` and `NEW` to those directories. Run from the candidate checkout with 48 and then 24 rounds.

```sh
python3 tools/benchmark_profile.py > profile.json
for rounds in 48 24; do
  BT_BENCH_BLOCK_SECONDS=10 python3 tools/run_profile_bench.py "$BASE" --candidate "$NEW" --baseline-profile --profile profile.json --rounds "$rounds" --live-repeats 12 --record-payload-variation > "comparison-$rounds.json"
  python3 tools/check_run_performance.py "comparison-$rounds.json"
done
python3 tools/check_tag_performance.py "$NEW/server"
python3 tools/parallel_run_bench.py "$BASE" "$NEW" profile.json --seconds 100 --pairs 8
python3 tools/parallel_run_bench.py "$BASE" "$NEW" profile.json --seconds 100 --pairs 32
python3 tools/workload_bench.py "$BASE/server" "$NEW/server" profile.json --seconds 6 --pairs 4
python3 tools/sustained_run_bench.py "$BASE/server" "$NEW/server" "$NEW/embedded" profile.json --seconds 10 --pairs 2 --probe-every 3
cargo build --locked --release --no-default-features --features server,generic --bin breaktest-db
python3 tools/dataset_bench.py "$BASE/server" --candidate target/release/breaktest-db --rounds 20
```
