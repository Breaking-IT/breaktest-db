# Optional BreakTest workload performance

Local Apple M4 Pro, macOS arm64, rustc 1.98.1. Baseline `0d94d8a` and candidate `449e10c` used the same release build command and default features. All BreakTest comparisons use the full build. The dataset comparison used the standalone generic build of `139c3ce`. The later COPY optimization is excluded from that build.

## BreakTest release comparison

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

## Additional workloads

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

Build each revision with `cargo build --locked --release --example schema_bench --bin breaktest-db`. Copy the example and binary into each comparison directory as `embedded` and `server`. Set `BASE` and `NEW` to those directories. Run from the candidate checkout with 24 and then 48 rounds.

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
