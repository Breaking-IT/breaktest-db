# 0.7.0 release qualification

**Release candidate under review.** [Linux qualification](benchmarks/release-070-linux.md) passed for both product configurations. The [memory follow-up](benchmarks/release-070-memory.md) supports a narrow 0.7.0 exception for the default workspace build. Keep the 5% threshold unchanged for future builds. See [historical and ingestion benchmarks](benchmarks/release-070-results.md) and [upgrade and rollback notes](release-notes/0.7.0.md).

## Scope of review

The integration at `d030927` merges v0.6.1 (`6b50c48`) into `36ee870`. Compared with v0.6.1 it changes 291 files (+46,709 / −448 lines), including 4,752 added test lines. This is a risk-based review. The highest-risk areas are shared readers, persistence and memory accounting.

| Area | Finding and follow-up |
| --- | --- |
| Monitoring | The monitoring stores retain the v0.6.1 changes. The Linux stress test now uses current admission telemetry for baseline sizing. Both the debug and packaged servers passed rejection and recovery. |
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

## Standalone Studio follow-up

The earlier experiment built the UI into the server executable. Its live RSS increased in 24/24 pairs against v0.6.1 (paired +5.12%). That comparison could not isolate Studio's cost. The release now builds a separate `btdb-studio` archive. Default server and embedded builds exclude the feature.

- Extracted the macOS ARM64 Studio and database archives into separate directories. The same filtered average returned 56 locally and via the packaged default HTTP server. The Studio directory contained only the executable and license.
- Exercised a 75,000-request run using a server built with `run-sql` and no Studio feature. Checked live and sealed remote SQL, sealed offline SQL, grouped queries, percentiles and raw results. The release workflow repeats this on Linux.
- Passed 37 Rust integration tests with Studio enabled and 30 JavaScript tests. Verified the Cargo package with the feature enabled. Repeated the v0.6.1 JSON round trip and bidirectional recovery suite. All 30 acknowledged WAL batches survived the process crash without duplication.

### Comparison with the previous candidate

Each comparison used 24 interleaved pairs per mode on the same Mac. No gate fired against either reference. Relative to the default build at `17a3704`, the server recorded −2.66% throughput, +4.82% live p95 and +6.95% sealed p95. The sealed query was slower in 14 of 24 pairs. The Mach-O executable code sections (`__text`) matched byte for byte for both server and embedded binaries. Repeat timings on deployment hardware. These measurements exclude active Studio sessions.

#### Default builds before and after the split

Paired median changes are relative to the baseline. Higher throughput is better. The other metrics favor lower values. An alert requires a one-sided sign test with family-wise significance 0.05 across both modes (Bonferroni). Live RSS in either mode and embedded peak memory also require a paired median increase above 5%. Bundle size has a 0.1% margin. A pass does not establish equivalence.

| Mode | Measure | Baseline | Candidate | Paired change | Slower pairs | Alert |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| embedded | peak_rows_s | 6,420,455.825 | 6,436,043.821 | +0.85% | 11/24 |  |
| embedded | rows_per_s | 5,282,264.990 | 5,344,025.942 | +0.56% | 10/24 |  |
| embedded | ingest_cpu_ms | 11.238 | 11.152 | +0.14% | 13/24 |  |
| embedded | cpu_ms | 52.367 | 52.073 | -0.18% | 12/24 |  |
| embedded | live_rss_mib | 24.328 | 24.320 | +0.29% | 14/24 |  |
| embedded | peak_mib | 29.688 | 29.844 | +0.23% | 13/24 |  |
| embedded | live_p95_us | 22.500 | 21.000 | -9.28% | 7/24 |  |
| embedded | query_p95_us | 303.500 | 304.500 | +1.19% | 12/24 |  |
| embedded | seal_ms | 43.461 | 43.312 | -0.29% | 11/24 |  |
| embedded | bundle_bytes | 121,224.000 | 121,222.000 | +0.00% | 12/24 |  |
| server | peak_rows_s | 4,225,260.850 | 4,208,017.457 | -0.46% | 14/24 |  |
| server | rows_per_s | 3,478,228.011 | 3,420,194.477 | -2.66% | 15/24 |  |
| server | ingest_cpu_ms | 11.869 | 11.923 | +1.01% | 15/24 |  |
| server | cpu_ms | 54.159 | 54.646 | +0.56% | 14/24 |  |
| server | live_rss_mib | 16.312 | 16.461 | +0.10% | 12/24 |  |
| server | peak_mib | 21.031 | 21.039 | -0.41% | 10/24 |  |
| server | live_p95_us | 215.979 | 224.292 | +4.82% | 17/24 |  |
| server | query_p95_us | 598.709 | 658.917 | +6.95% | 14/24 |  |
| server | seal_ms | 44.494 | 45.063 | +0.10% | 13/24 |  |
| server | bundle_bytes | 122,392.000 | 122,392.500 | +0.00% | 13/24 |  |

### Split candidate against v0.6.1

Paired median changes are relative to the baseline. Higher throughput is better. The other metrics favor lower values. An alert requires a one-sided sign test with family-wise significance 0.05 across both modes (Bonferroni). Live RSS in either mode and embedded peak memory also require a paired median increase above 5%. Bundle size has a 0.1% margin. A pass does not establish equivalence.

| Mode | Measure | Baseline | Candidate | Paired change | Slower pairs | Alert |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| embedded | peak_rows_s | 6,317,672.855 | 6,345,287.732 | +0.20% | 11/24 |  |
| embedded | rows_per_s | 5,306,822.132 | 5,320,696.599 | +0.03% | 12/24 |  |
| embedded | ingest_cpu_ms | 11.122 | 11.199 | +1.75% | 16/24 |  |
| embedded | cpu_ms | 63.284 | 52.263 | -16.55% | 1/24 |  |
| embedded | live_rss_mib | 24.086 | 24.336 | +0.75% | 16/24 |  |
| embedded | peak_mib | 34.516 | 29.633 | -14.11% | 0/24 |  |
| embedded | live_p95_us | 26.000 | 20.000 | -18.33% | 8/24 |  |
| embedded | query_p95_us | 387.500 | 307.500 | -20.28% | 0/24 |  |
| embedded | seal_ms | 49.495 | 43.774 | -11.06% | 2/24 |  |
| embedded | bundle_bytes | 123,283.000 | 121,222.000 | -1.67% | 0/24 |  |
| server | peak_rows_s | 4,210,881.005 | 4,254,112.956 | +0.90% | 8/24 |  |
| server | rows_per_s | 3,459,956.543 | 3,528,916.247 | +2.09% | 9/24 |  |
| server | ingest_cpu_ms | 11.901 | 11.869 | -0.02% | 12/24 |  |
| server | cpu_ms | 62.143 | 54.405 | -11.85% | 1/24 |  |
| server | live_rss_mib | 15.578 | 16.367 | +4.18% | 24/24 | within margin |
| server | peak_mib | 24.062 | 20.922 | -13.29% | 0/24 |  |
| server | live_p95_us | 221.020 | 206.041 | -6.29% | 8/24 |  |
| server | query_p95_us | 688.396 | 594.251 | -13.73% | 4/24 |  |
| server | seal_ms | 52.037 | 46.064 | -10.80% | 8/24 |  |
| server | bundle_bytes | 124,453.500 | 122,393.500 | -1.65% | 0/24 |  |

## Server and CLI naming

The native package now ships separate `btdb` and `btdb-cli` executables alongside a `breaktest-db` compatibility launcher. Studio remains a separate archive. Extracted macOS arm64 packages passed SQL smoke tests. The original v0.6.1 JSON and backup harness passed via the compatibility launcher. The updated harness ran all four writer/reader combinations between `btdb` with its sibling CLI and v0.6.1. The performance tables above predate the server and CLI naming change.

## Final compatibility review

- The v0.6.1 JSON harness exercised reopen and restore in both directions. The review found an analytical dispatch error in the candidate. A two-value fixture (45 and 67) exposed sample variance 242 instead of population variance 121. The corrected planner keeps existing JSON requests on the native statistics path, including filtered medians. Regression tests cover buffered and flushed data, nulls and singleton buckets. SQL retains its documented formulas.
- Cross-version comparisons also exposed raw numeric membership filters reaching a text-only list reader. Dataset JSON now keeps the v0.6.1 fallback for unsupported types and large lists. Direct baseline checks accepted 65,536 values and rejected 65,537. Regression tests cover both boundaries, float and integer membership, null filters and buffered versus flushed reads.
- The optimized `latest_by` reader now returns groups in key order with null first, matching v0.6.1. Two overlapping differential sweeps (1,452 and 2,176 comparisons) matched the baseline after the fixes. These tests use synthetic data with out-of-order writes, nullable fields, grouping and filters before and after flushing.
- BreakTest replay opened 391 historical bundles. The 390 populated runs matched the previous application reader. The remaining zero-duration run retained its statistics and had no chart interval. The application reader fix recognizes both runtime labels and invalidates outdated dashboard projections.
- Platform passed 551 chart checks and a container upgrade and rollback with run, host and monitoring data. Separate isolated historical restorations exercised 51 runs and four multi-GB runs. Empty final tables on two migrated runs were confirmed against the original archive. An upgrade cannot recreate absent source summaries.
- The previous [packaging rehearsal](https://github.com/Breaking-IT/breaktest-db/actions/runs/53270474261) covered Linux and macOS binaries, the optional Studio archive, images and crate verification. Use checks on the final revision for the release decision. A synthetic InfluxDB source exercised dry run, copy, SQL counts and the loopback InfluxQL gateway.

## Approval checklist

1. Check the [draft PR](https://github.com/Breaking-IT/breaktest-db/pull/66) for successful final CI and release rehearsal at the reviewed SHA. Keep publication jobs disabled until release approval.
2. Record the short default-build memory exception. Physical power loss remains untested. Process crashes and backup restore exercise different failure modes.
3. Before any downgrade, flush pending keyed WAL records with 0.7.0 and shut down cleanly. Retain the verified pre-upgrade backup.
4. After publication verify checksums, both application pins, package installation and downstream CI against the actual tag. Rehearse on acceptance before production.
