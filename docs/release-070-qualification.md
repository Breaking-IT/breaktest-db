# 0.7.0 release qualification

**Status — local candidate only.** See the [upgrade and rollback notes](release-notes/0.7.0.md). The default build passed the local performance gate. Keep Studio opt-in. Repeat on the deployment hardware before shipping.

## Scope of review

The integration at `d030927` merges v0.6.1 (`6b50c48`) into `36ee870`. Compared with v0.6.1 it changes 291 files (+46,709 / −448 lines), including 4,752 added test lines. This is a risk-based review. The highest-risk areas are shared readers, persistence and memory accounting.

| Area | Finding and follow-up |
| --- | --- |
| Monitoring | The v0.6.1 monitoring stores and memory regression test are unchanged. Shared admission now clears additional caches and changes cgroup file accounting. Exercise the Linux memory-pressure test before release. |
| Durable writes | WAL and grouped replay support keyed retries. Old readers cannot replay pending keyed records. Verify the [128-write window](dataset-wal.md) and flush before rollback. |
| Queries | Shared predicates, projections, aggregate execution and run summaries affect existing reads. Compare result hashes alongside timings. New SQL and CSV code ships with default builds. |
| Packaging | The release workflow reuses Linux binaries in containers. Keep the default feature set for both. Exercise optional Studio separately and check actual SQL on every extracted package. |
| Reproducibility | The TSBS instructions previously depended on an untracked image manifest. The three required digests now live alongside the harness. |

## Local evidence

macOS arm64, rustc 1.101.0. Built isolated source archives from the two revisions with locked dependencies, applying the 0.7.0 manifest and lockfile version to the candidate. Used temporary stores throughout.

- Rust debug tests passed for default features (642), selected embedded suites without defaults (441), generic datasets (22), ingest (10), Studio and CLI (9), and Studio-enabled SQL and embedded reopen (27). Counts overlap. The isolated 32-writer admission check passed separately. The optional Studio, pgwire and Parquet test targets compiled together.
- The unmodified v0.6.1 JSON round-trip harness passed against the candidate, including reopen and restore. Python (2), JavaScript (3), Studio browser logic (30), Influx compatibility (7) and Go tests for TSBS and InfluxQL passed.
- Recovery passed both directions for the tested legacy records, including replay, reverse reopen and backup restore. The WAL crash test recovered all 30 acknowledged batches without duplicates. Tag recovery verified 100,000 rows and two copies. These are process crashes. They do not simulate device power loss.
- Calendar rollups matched forced raw reads after restart and the 60-month history check passed. The separate format-2 rejection probe is inapplicable to v0.6.1 because it already supports format 3. Use an actual format-2 reader for that probe.
- Cargo packaged and verified the crate offline. Local macOS arm64 package and tar extraction passed version, CLI and SQL checks. The SQL test creates an offline database, reopens it across commands and verifies a filtered mean of 56.

## Performance

Release builds of `schema_bench` and `breaktest-db` used the public benchmark profile, not the deployed application configurations. The checks compare result hashes, allowing physical layout variation. Reproduce from a directory with `pin/{server,embedded}` and `candidate/{server,embedded}` using the repository tools.

```sh
python3 tools/benchmark_profile.py > profile.json
BT_BENCH_BLOCK_SECONDS=10 python3 tools/run_profile_bench.py pin --candidate candidate \
  --baseline-profile --profile profile.json --rounds 24 --live-repeats 12 \
  --record-payload-variation > comparison.json
python3 tools/check_run_performance.py comparison.json
```

A second 24-pair experiment substituted a Studio-enabled server with no Studio session running. Live server RSS increased in 24/24 pairs (15.66 to 16.36 MiB, paired +5.12%), exceeding the 5% gate. Peak memory fell 12.92%. This compares the whole optional build with v0.6.1 and does not isolate the cost of Studio. The tag throughput check also passed on this build.

The following table covers the **default** build against v0.6.1.

## Native release comparison

Paired median changes are relative to the baseline. Higher throughput is better. The other metrics favor lower values. An alert requires a one-sided sign test with family-wise significance 0.05 across both modes (Bonferroni). Live RSS in either mode and embedded peak memory also require a paired median increase above 5%. Bundle size has a 0.1% margin. A pass does not establish equivalence.

| Mode | Measure | Baseline | Candidate | Paired change | Slower pairs | Alert |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| embedded | peak_rows_s | 6,460,185.348 | 6,449,433.067 | -0.25% | 13/24 |  |
| embedded | rows_per_s | 5,372,396.693 | 5,356,939.144 | -1.11% | 14/24 |  |
| embedded | ingest_cpu_ms | 10.898 | 11.089 | +2.16% | 17/24 |  |
| embedded | cpu_ms | 61.263 | 52.108 | -15.37% | 1/24 |  |
| embedded | live_rss_mib | 24.055 | 24.359 | +1.20% | 17/24 |  |
| embedded | peak_mib | 34.422 | 29.531 | -14.10% | 0/24 |  |
| embedded | live_p95_us | 23.500 | 22.000 | -11.44% | 8/24 |  |
| embedded | query_p95_us | 381.500 | 307.000 | -19.40% | 0/24 |  |
| embedded | seal_ms | 49.423 | 43.354 | -11.63% | 2/24 |  |
| embedded | bundle_bytes | 123,282.000 | 121,221.500 | -1.67% | 0/24 |  |
| server | peak_rows_s | 4,312,101.116 | 4,252,354.292 | -1.27% | 17/24 |  |
| server | rows_per_s | 3,545,059.190 | 3,507,555.619 | +0.05% | 12/24 |  |
| server | ingest_cpu_ms | 11.647 | 11.862 | +0.67% | 18/24 |  |
| server | cpu_ms | 60.698 | 54.178 | -10.72% | 0/24 |  |
| server | live_rss_mib | 15.625 | 16.312 | +4.00% | 23/24 | within margin |
| server | peak_mib | 24.047 | 21.086 | -12.42% | 0/24 |  |
| server | live_p95_us | 213.041 | 212.479 | -0.69% | 12/24 |  |
| server | query_p95_us | 703.604 | 592.958 | -12.59% | 5/24 |  |
| server | seal_ms | 50.365 | 44.414 | -12.03% | 2/24 |  |
| server | bundle_bytes | 124,451.000 | 122,392.000 | -1.66% | 0/24 |  |

## Before tagging

1. Run Linux and Windows CI, including memory limits, previous storage readers and the full release-mode tests. Exercise interrupted keyed writes and recovery on disposable storage.
2. Repeat performance tests with actual Platform and embedded profiles on Linux x86-64. Watch live RSS, ingestion CPU and sustained throughput under concurrent SQL. Keep the existing thresholds.
3. Rehearse native packages on all supported architectures, container smoke tests and Cargo dry runs. Validate upgrades on restored copies with representative downstream JSON requests and dashboards.
4. Review the remaining engine changes and resolve any regression before tagging. Update installation examples when the artifacts become available.
