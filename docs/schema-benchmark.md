# Checking built-in schema performance

Use [the embedded benchmark](../examples/schema_bench.rs) with the same Rust toolchain, release profile, features, machine and filesystem for both revisions. Build the baseline **before** changing the engine. When comparing an older revision lacking this example, copy the same example into that checkout first.

```sh
cargo build --release --locked --example schema_bench
cp target/release/examples/schema_bench target/schema-before
# After changing the engine
cargo build --release --locked --example schema_bench
python3 tools/compare_schema.py target/schema-before target/release/examples/schema_bench \
  --pairs 8 > target/schema-comparison.json
```

The [comparison tool](../tools/compare_schema.py) alternates execution order and starts a fresh process for each sample. It fails on different compressed payload hashes or query results. It reports per-process samples and medians. Higher throughput is better. Lower times and smaller sizes are better. Inspect the distribution and repeat on an idle host before interpreting small timing changes. CI runs a single smoke sample and the [schema contract tests](../tests/schema.rs). Shared runners have no timing threshold.

The fixture prepares 50 compressed COPY batches outside the measured interval. Each batch contains 1,500 requests across 32 sampler names with every seventeenth request failing. Ingestion includes the first schema lookup. Sealing includes finish, finalize and closing the store. A 300-second block holds the entire 50-second workload to avoid timing-dependent checkpoint boundaries. After reopen, the benchmark checks totals and errors, then times 40 distinct one-second raw queries returning 500 rows each. Query timings exclude hashing.

Bundle size includes the marker, indexes and all inventoried files. Metadata lengths may vary slightly. The payload digest combines sorted SHA-256 hashes of non-metadata file contents. The query digest covers serialized responses. The comparison is specific to this workload. It does not establish memory use, sustained checkpoint performance, concurrency, HTTP throughput or monitoring ingestion speed.

## Initial registry comparison, 16 December 2026

Local release builds with default features, baseline `5b1051a` plus the example versus the built-in registry. Each cell shows the baseline and candidate medians. The second series ran after the test suites completed.

| Metric | First 8 pairs | Repeat 12 pairs |
| --- | ---: | ---: |
| Ingest, million rows/s | 2.76 → 3.10 | 2.97 → 3.31 |
| Seal, ms | 85.22 → 86.64 | 77.64 → 77.63 |
| Query P50, ms | 14.62 → 14.46 | 14.09 → 14.07 |
| Query P95, ms | 15.22 → 14.93 | 14.66 → 14.76 |
| Bundle, bytes | 50,669 → 50,669 | 50,669 → 50,669 |

Payload and query hashes matched across both series. The throughput improvement repeated. The small seal and P95 differences changed direction between series. Treat these numbers as local observations, not portable thresholds.

## Continuous monitoring comparison

[The monitoring benchmark](../tools/monitor_bench.py) runs on Linux or macOS with Python 3.12+. Save a release binary before editing the service. The baseline-only invocation works with the original host API.

```sh
cargo build --release --locked
cp target/release/breaktest-db target/monitor-before
python3 tools/monitor_bench.py target/monitor-before --rounds 4 > target/monitor-baseline.json
# After changing the engine
cargo build --release --locked
python3 tools/monitor_bench.py target/monitor-before target/release/breaktest-db \
  --rounds 12 > target/monitor-results.json
```

Each round rotates the starting case. Each case uses a fresh service, data root and Python worker. It writes 46,080 rows across 64 instances and 13 numeric gauges. Twelve one-minute batches keep the workload below the 16-segment merge threshold. The custom definition mirrors the physical types and order of `system_metrics`. Timed ingestion includes loopback HTTP, server decoding, validation and segment publication. Client serialization and registration are excluded. The query returns per-minute averages for 768 groups.

Idle and post-append RSS come from `/status`. Peak RSS comes from OS child high-water accounting after service shutdown and includes querying. Compare on the same OS, since process launch and allocator behavior vary. Storage includes the raw compressed data, indexes, manifests and any registered schema. The tool fails on differences in compressed BTC3 block contents or query output. Indexes contain generated filenames, so their sizes count toward storage but their hashes are excluded. CI checks equivalence on one round of the current service.

### Local results, 16 December 2026

The baseline was the built-in registry build before runtime registration. Four baseline-only trials preceded implementation. Medians below come from the subsequent 12 interleaved rounds per case.

| Measurement | Original host | Updated host | Custom |
| --- | ---: | ---: | ---: |
| Rows per second | 123,201 | 122,966 | 123,439 |
| Idle RSS, MiB | 3.20 | 3.13 | 3.13 |
| Post-append RSS, MiB | 13.00 | 13.15 | 13.38 |
| Peak RSS, MiB | 14.35 | 14.28 | 14.59 |
| Query, ms | 40.77 | 40.96 | 40.73 |
| Stored bytes per row | 21.825 | 21.825 | 21.851 |

All 36 samples matched for compressed data and query results. The custom stream added about 1.2 KiB in total metadata and used 1.7% more median peak RSS than the baseline. This short workload does not measure long-term cardinality growth, compaction throughput, concurrent producers or sustained memory pressure.

## Application profiles and pinned product versions

[The product benchmark](../tools/run_profile_bench.py) tests the two native paths. The Engine baseline uses the embedded library at `383f38e`. The Enterprise baseline uses the service at `5b1051a`. Build the same current example in the Engine baseline checkout and candidate. Place the resulting release examples in the corresponding benchmark directories as `embedded` and the release service executables as `server`. Use the same compiler, release settings and default features. Set `ENGINE_PROFILE` and `ENTERPRISE_PROFILE` to the [application-owned files](datasets.md).

```sh
python3 tools/check_product_profiles.py target/profile-next/server "$ENGINE_PROFILE" "$ENTERPRISE_PROFILE"
python3 tools/run_profile_bench.py target/profile-pins --candidate target/profile-next \
  --profile "$ENGINE_PROFILE" --rounds 12 > target/profile-final.json
python3 tools/run_profile_bench.py target/profile-pins --candidate target/profile-next \
  --profile "$ENTERPRISE_PROFILE" --rounds 16 --server-only --live-repeats 10 > target/profile-repeat.json
BT_BENCH_BLOCK_SECONDS=10 python3 tools/run_profile_bench.py target/profile-pins \
  --candidate target/profile-next --profile "$ENGINE_PROFILE" --rounds 12 \
  --record-payload-variation > target/profile-real.json
```

The two profiles were identical for this comparison. The script alternates process order and checks live and sealed query hashes against the first baseline trial for each mode. The default 300-second block isolates codec equivalence. The 10-second trial records payload variation when checkpoint work can change file boundaries. Only use that option alongside a strict comparison.

### Local comparison on 16 December 2026

Medians across 12 pairs with 300-second blocks. All compressed payload and query digests matched within each mode. The workload covers 75,000 requests, 25 interleaved aggregate queries and 40 sealed raw queries. HTTP timings include a new loopback connection and client decoding for each request.

| Metric | Engine embedded, pin → candidate | Enterprise HTTP, pin → candidate |
| --- | ---: | ---: |
| Bundle bytes | 50,669 → 50,669 | 50,669.5 → 50,669 |
| Decode and ingest thread CPU, ms | 24.31 → 21.48 | 26.13 → 25.42 |
| Process CPU, ms | 662.0 → 647.3 | 92.1 → 93.3 |
| Live RSS, MiB | 23.08 → 23.14 | 17.33 → 17.54 |
| Peak RSS, MiB | 37.39 → 37.81 | 29.55 → 29.54 |
| Peak rows/s, millions | 3.09 → 3.49 | 2.16 → 2.25 |
| Ingest rows/s, millions | 2.93 → 3.29 | 1.84 → 1.90 |
| Live query p95, µs | 51 → 50.5 | 445 → 481 |
| Sealed query p95, ms | 14.70 → 14.39 | 16.03 → 15.84 |
| Seal, ms | 77.61 → 79.97 | 83.69 → 83.97 |

With 16 further HTTP pairs and ten reads per sampling point, median live p95 was 380 → 374 µs. This includes repeated reads of the same range. Live RSS was 17.37 → 17.54 MiB. The initial latency difference needs more evidence under realistic concurrency.

Peak rate uses the fastest five consecutive batch calls. Live RSS comes from status after the last batch. Thread CPU covers decode and ingest only. Process CPU and peak RSS cover the benchmark child, including setup and queries for embedded mode. For HTTP these exclude the client and any separate reader processes. Compare within a mode only. Run the full application with representative load generators, checkpoint durations, concurrent dashboards and Enterprise cleanup before making a production performance claim.

### Product default blocks

Twelve more alternating pairs used the products' 10-second block setting. All measured query results matched. Each baseline itself produced multiple distinct payload digests across runs (four embedded and eight HTTP). Candidates produced four and nine respectively. Embedded sizes ranged from 132,947–137,107 bytes at baseline and 129,316–136,968 bytes with the profile. HTTP ranges were 129,545–154,074 and 129,097–154,127 bytes. The overlapping distributions do not establish a compression improvement or exact byte equivalence.

| Metric | Engine embedded, pin → candidate | Enterprise HTTP, pin → candidate |
| --- | ---: | ---: |
| Median bundle bytes | 136,819.5 → 136,781 | 146,305 → 139,375.5 |
| Decode and ingest thread CPU, ms | 24.45 → 21.08 | 27.82 → 25.18 |
| Process CPU, ms | 209.95 → 208.52 | 79.40 → 77.43 |
| Live RSS, MiB | 24.54 → 24.31 | 17.11 → 17.45 |
| Peak RSS, MiB | 33.04 → 32.98 | 24.98 → 25.29 |
| Peak rows/s, millions | 3.22 → 3.71 | 2.16 → 2.33 |
| Ingest rows/s, millions | 2.72 → 3.11 | 1.72 → 1.85 |
| Live query p95, µs | 53.5 → 51.5 | 465 → 469 |
| Sealed query p95, ms | 3.89 → 3.84 | 4.76 → 4.69 |
| Seal, ms | 59.36 → 62.43 | 63.16 → 66.50 |

Sealing was about 3 ms slower in both modes. The HTTP service also used slightly more memory. Track both in larger release trials. These results compare complete DB revisions, so timing differences cannot be attributed solely to profile registration.

## Generic aggregation and native run performance

The [aggregate endpoint](datasets.md#ad-hoc-server-side-aggregation) applies only to generic datasets. To compare native runs against the prior application pin `55596d9`, build both revisions with the same compiler, using the release server and `schema_bench` in each directory. Use both product profiles for both builds.

```sh
BT_BENCH_BLOCK_SECONDS=10 python3 tools/run_profile_bench.py target/before \
  --candidate target/after --baseline-profile --profile "$ENGINE_PROFILE" \
  --http-profile "$ENTERPRISE_PROFILE" --live-repeats 12 --rounds 16 \
  --record-payload-variation
python3 tools/parallel_run_bench.py target/before target/after "$ENTERPRISE_PROFILE" \
  --workers 4 --pairs 24 --seconds 100
```

Local release medians across 36 alternating pairs with 75,000 requests per run, default ten-second blocks and 40 sealed reads per process. Each embedded trial includes 25 live reads and each HTTP trial includes 300.

| Measure | Embedded baseline | Embedded candidate | HTTP baseline | HTTP candidate |
| --- | ---: | ---: | ---: | ---: |
| Peak ingestion, million rows/s | 3.453 | 3.476 | 2.416 | 2.420 |
| Ingestion thread CPU, ms | 22.26 | 22.16 | 23.16 | 23.42 |
| Process peak RSS, MiB | 34.32 | 34.40 | 25.02 | 25.38 |
| Live query p95, µs | 60 | 61 | 374 | 380 |
| Sealed query p95, ms | 3.958 | 4.018 | 4.881 | 4.976 |

Live and sealed response hashes matched. Independent controlled-layout tests with 300-second blocks produced identical compressed payload hashes. With ten-second blocks, checkpoint timing changed layout. The median paired change in bundle size was −0.1% embedded and under 0.1% HTTP. Across 24 additional pairs with four concurrent producers, throughput was 5.95 million rows/s and live p95 was 0.814 ms for both builds.

HTTP live p95 rose 5.5% in the initial 16 pairs and fell 1.9% in 20 additional pairs. The pooled median of within-pair changes was +2.8% with a descriptive 95% bootstrap interval of −2.5% to +7.4%. This leaves uncertainty about small regressions. Evaluate the full application workflow separately, including the first dashboard and saved statistics on identical sealed files.

### Automatic rollup selection and native decoding

The [automatic planner](datasets.md#automatic-rollup-selection) runs on generic aggregate requests. During a separate comparison against `55596d9`, single-producer HTTP throughput was 3.5% lower by the paired median. The experiment could not attribute this to the planner. Reviewing the native path identified avoidable work. Each distinct series now resolves its label once per batch. Receipt checks hash the boundary and batch incrementally, avoiding a full batch copy.

The following local release measurements compare the revised build with the same product pin and profiles. These are medians over 32 alternating pairs per mode with ten-second blocks. The separate eight-pair pilot is excluded.

| Measure | Embedded pin → revised | HTTP pin → revised |
| --- | ---: | ---: |
| Peak ingestion, million rows/s | 3.380 → 3.611 | 2.330 → 2.475 |
| Ingestion thread CPU, ms | 22.83 → 21.35 | 24.26 → 22.59 |
| Live RSS, MiB | 25.34 → 26.25 | 17.27 → 17.52 |
| Process peak RSS, MiB | 34.17 → 35.11 | 25.41 → 25.60 |
| Live query p95, µs | 67.5 → 64.0 | 398 → 395 |
| Sealed query p95, ms | 4.087 → 4.041 | 5.164 → 5.047 |

With four producers over 40 additional pairs, median throughput changed from 5.78 to 5.98 million rows/s and live p95 from 0.908 to 0.880 ms. All native query digests and controlled-layout compressed payload hashes matched. Default checkpoint boundaries can vary with timing. For this configuration the median paired change in bundle size was −2.7% embedded and effectively zero over HTTP.

Embedded peak RSS increased 2.3% by the median within-pair change, with a descriptive 95% bootstrap interval of +1.2% to +3.4%. Peak RSS was effectively flat over HTTP. The intervals for live and sealed query p95 included zero in both modes. These results cover the native DB on a single development machine. They cannot establish production performance parity.

An additional 32 embedded pairs using the same two executables reproduced the higher peak RSS at saturation. Across all 64 pairs it changed from 34.28 to 34.97 MiB, a paired increase of 2.0% with an interval of +1.0% to +2.5%. Live and sealed p95 medians were 64 → 63 µs and 4.058 → 4.053 ms. In a separate instrumented replay at 300,000 and 750,000 rows/s, peak block buffers matched at 3,228,484 bytes. Peak RSS changes at those rates were within measurement uncertainty. The instrumented replay also changed the unpaced result, so these checks cannot establish the cause of the extra RSS.

In 64 pairs using the RS writer and result readers, peak RSS changed from 51.52 to 51.43 MiB, CPU from 180.55 to 179.68 ms and median saved size from 42,024 to 42,053.5 bytes. Writer readiness took 38.34 → 37.25 ms. Live scatter p95 was 0.903 → 0.889 ms and saved chart p95 was 2.542 → 2.466 ms. The full saved scatter took 3.047 → 3.093 ms. These comparisons cover the storage workflow. Keep the saturation memory finding open for release testing.

### Sustained Enterprise service comparison

Use the [paced service benchmark](../tools/sustained_run_bench.py) alongside the saturation test. Build the candidate fixture generator from the same checkout as the benchmark. Both services must support the supplied application profile, `/snapshot` and `/profile`. Compare release binaries with the same features and compiler. Leave the host free of other builds and benchmarks while timing.

```sh
cargo build --locked --release --example schema_bench --bin breaktest-db
python3 tools/sustained_run_bench.py "$ROLLBACK_DB" target/release/breaktest-db \
  target/release/examples/schema_bench "$ENTERPRISE_PROFILE" \
  --seconds 30 --workers 4 --batch-ms 50 --pairs 4 > sustained.json
```

By default four producers each submit 1,500 requests every 50 ms for 30 seconds of elapsed time. Each process receives the same 3.6 million samples with millisecond timestamps. A client queries the most recently completed two seconds eight times per second. Every query must return the expected count and consistent values. A fresh process reads the saved charts and checks the live results and the ordered digest against the other build. Any service error, dropped sample, gap or inconsistent chart fails the run.

For short trials use `--saved-passes 24` to repeat the saved chart sweep in the reopened process. A ten-second trial has nine saved windows, so the first sweep’s nearest-rank p95 is its maximum. The report keeps that measurement in `first_saved_p95_ms` and calculates `saved_p95_ms` across all 216 reads. Each additional sweep must reproduce the first sweep’s results. The default is one pass. Compare runs with the same pass count and report first-sweep latency separately from repeated reads.

The report includes the batch and chart p95 latencies, CPU on the ingest threads, service CPU through ingestion and finalization, live and peak RSS and logical bundle size. Each pair alternates execution order. Memory and CPU come from the service process and exclude the client and any separate reader processes. The producer rate is fixed by design. Use [the saturation test](../tools/parallel_run_bench.py) separately to measure maximum throughput. Both tests generate disposable data on loopback.

### Phase 1 release checks on 16 December 2026

We compared the working tree with the product dependency `55596d9` on macOS ARM64. Both builds used the same seven-table application profile. The DB service tests used Rust 1.100.1 and the RS product replay used Rust 1.98.1. The table shows medians across the runs in each group. Percentages in the text use the median change within pairs.

| Workload | Product dependency | Candidate |
| --- | ---: | ---: |
| Enterprise service CPU through seal, 120,000 requests/s | 4.12 s | 3.85 s |
| Enterprise service peak RSS through seal | 156.90 MiB | 127.06 MiB |
| Enterprise live two-second chart p95 | 2.901 ms | 2.670 ms |
| Enterprise sealed bundle | 306,536 bytes | 306,526.5 bytes |
| RS writer process CPU with live selections, 24,000 requests/s | 15.09 s | 14.84 s |
| RS writer process peak RSS | 67.23 MiB | 67.00 MiB |
| RS live full-history scatter p95 | 307.44 ms | 300.64 ms |
| RS final writer drain | 51.32 ms | 90.04 ms |
| RS saved chart p95 | 10.763 ms | 10.680 ms |
| RS result directory | 58,861 bytes | 59,726.5 bytes |

Four Enterprise pairs counted 28.8 million requests. All 1,792 live and 232 saved windows matched. The first saved chart pass appeared slower in this small sample. In 128 additional pairs using identical sealed files per pair, the first-pass chart p95 changed by +1.4% with a descriptive 95% bootstrap interval of −1.5% to +4.0%. Warm p95 changed by −0.2%. The service benchmark excludes the controller, network and browser.

Eight pairs using the RS writer and result APIs at `45b12b11` ran for 24 seconds each with 96 full-history selections per run. All 633,600 saved points per run and the per-label statistics matched with zero retries. A further 32 pairs of fresh processes read identical files. Their saved chart, statistics and scatter p95 intervals included zero. Both builds exceeded the 250 ms live refresh interval for repeated full-history selections. Drain was slower in seven of the eight original pairs. It overlapped live reads, and median end-to-end time including reopen changed from 25.55 to 25.42 seconds.

Four more RS pairs timed the individual batch and finish calls at the original rate and query schedule. Live queries overlapped almost the entire writer drain in all eight runs. The median drain changed from 81.14 to 66.71 ms, with a shorter drain in three pairs. From the final batch handoff until both writer and live queries completed, the medians were 586.60 and 587.35 ms. The instrumentation changes timing. This leaves the original drain difference unresolved.

At saturation, peak ingestion increased by 6.1% embedded and 5.4% over HTTP across 16 pairs per mode. Four concurrent producers gained 2.8% across 24 pairs. Embedded peak RSS increased from 33.03 to 33.97 MiB. The paired change of +1.5% had a descriptive 95% interval of −0.1% to +3.8%. Keep the earlier memory finding open. Controlled block layouts produced byte-identical compressed payloads. Normal checkpoint timing and RS runtime observations can change directory size.

Use the [version 1 release checks](operations.md#version-1-release-checks) alongside these measurements. The local historical trial covered original v2 and retained v3 results and reconstructed both sealed v1 marker forms from historical compressed records. A result sealed by an original v1 writer remains unverified.

### Linux x64 follow-up on 16 December 2026

The comparison used Rust 1.100.1 release binaries on the same Linux x86-64 host with eight CPUs available to the benchmark. Each series alternated the product dependency `55596d9` and the candidate. The host also served other workloads. Values are medians, with percent changes computed within pairs before taking the median.

| Metric | Product dependency | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| Embedded peak, million requests/s | 2.738 | 3.057 | +12.0% |
| Embedded peak RSS at saturation, MiB | 35.48 | 36.29 | +1.85% |
| Embedded ingest CPU, ms | 28.81 | 26.25 | −9.9% |
| Embedded seal, ms | 90.58 | 91.55 | +2.7% |
| HTTP peak, million requests/s | 1.777 | 1.818 | +4.6% |
| Four-producer throughput, million requests/s | 3.503 | 3.618 | +3.7% |
| Enterprise CPU through seal, s | 3.512 | 3.349 | −4.6% |
| Enterprise peak RSS, MiB | 169.77 | 172.76 | +1.8% |
| Enterprise live chart p95, ms | 1.578 | 1.509 | −3.8% |
| Enterprise reopened chart p95, ms | 1.132 | 1.027 | −4.9% |
| RS writer process CPU, s | 7.624 | 7.526 | −0.9% |
| RS writer process peak RSS, MiB | 82.30 | 77.58 | −5.7% |
| RS live scatter p95, ms | 152.21 | 147.70 | −2.9% |
| RS writer drain, ms | 39.53 | 44.23 | +21.5% |
| RS end to end including fresh reader, s | 24.602 | 24.612 | +0.04% |

The saturation trials used 24 pairs per workload. Fixed-layout controls produced identical compressed payloads. Embedded peak RSS increased with a descriptive 95% paired bootstrap interval of +0.95% to +3.33%. The sustained Enterprise trial used four pairs at 120,000 requests/s. All 28.8 million requests, 1,792 live queries and 232 saved windows passed the consistency checks. Peak RSS changes ranged from −3.6% to +3.8%. Median sealed size changed from 306,549 to 306,573.5 bytes.

In 16 additional embedded pairs per rate, peak block buffer accounting remained exactly 3,228,484 bytes. Linux reported about one additional MiB of anonymous resident pages after unpaced ingestion. At matched rates of 300,000 and 750,000 requests/s the intervals for the change in live RSS included zero. After reopening and reading the unpaced results, glibc reported 11.66 and 11.65 MiB in use. These observations are consistent with temporary differences in the timing of allocations and background encoding. They do not establish the exact cause of the higher peak.

Four pairs using the actual RS writer produced matching statistics and saved points with zero retries. The live replay had a 4.7 ms increase in median writer drain. We repeated it with individual endpoint timings and changed only the final two seconds of the live selection schedule. In three pairs per schedule, median drain with all 96 selections was 46.13 → 40.67 ms. With the last eight selections omitted it was 5.11 → 4.64 ms. This indicates strong sensitivity to overlapping reads. The candidate did not consistently drain more slowly. A separate 32-pair comparison on identical files found no consistent change in saved chart, statistics or scatter p95.

Median RS directory size changed from 58,782.5 to 61,561.5 bytes in the original four pairs. In a separate instrumented pair, the two runs had identical request counts in each checkpoint. Different wall-clock alignment within ten-second blocks produced 48 versus 40 physical blocks across the streams. Check the compressed payload at fixed boundaries before attributing changes in directory size to compression.

### Phase 2 release checks

The [CI workflow](../.github/workflows/ci.yml) builds both revisions in parallel, checks the compiler versions match and measures both binaries on one runner. The compatibility job uses the same two binaries on a separate runner. The reference is the common product dependency `55596d9`. Its source needs to remain available until both applications move to the next reference. The [generated benchmark profile](../tools/benchmark_profile.py) uses the public positional wire contract. Verify the actual product profiles separately with `tools/check_product_profiles.py`.

The fixed-layout comparison requires exact compressed payloads and query hashes. The ten-second comparison permits differences in block boundaries. It checks query hashes independently of timings. The [performance check](../tools/check_run_performance.py) compares 24 alternating pairs. It flags a consistent adverse direction using a one-sided sign test with a Bonferroni correction across 20 metrics, at a family-wise error rate of 0.05. Ties count against an alert. At 24 pairs this requires at least 20 worse results for a metric.

For live RSS in both modes and peak memory in embedded mode, the median percentage increase across pairs must also exceed 5%. Each pair uses its own baseline. The report marks consistent increases up to and including 5% as within margin.

Correlated observations on a shared runner can distort the test. Review the paired magnitude and repeat any alert on an isolated host. A clean run cannot establish exact equivalence.

The [four-process replay](../tools/workload_bench.py) tests 2,048 distinct sampler labels and a separate workload with 25% failed requests, each with a unique error ID, headers and response details. Each process has its own token, node and location. Registration order varies, so the cross-build comparison sorts by time, sampler and transaction before hashing every chart cell. The error replay compares node and type counts against forced raw reads. The short CI run checks correctness. Use more pairs and longer windows for timing.

The [sustained benchmark](../tools/sustained_run_bench.py) can execute synthetic probes while measuring live performance tests. It checks every probe ID, count and p95 after restarting the service. It records one RSS observation per second from the second complete window onward. Inspect the series, late-run slope and post-seal peak separately. At 250 ms per batch the following test offers 24,000 requests/s for 15 minutes per build. Both commands require `zstd`, Python 3.13 and release binaries.

```sh
python3 tools/workload_bench.py pin/server candidate/server "$ENTERPRISE_PROFILE" \
  --pairs 8 --seconds 10 > workloads.json
python3 tools/sustained_run_bench.py pin/server candidate/server candidate/embedded \
  "$ENTERPRISE_PROFILE" --seconds 900 --workers 4 --batch-ms 250 \
  --pairs 1 --probe-every 5 > mixed.json
python3 tools/check_run_performance.py results/comparison.json
```

The last command reads the ten-second comparison in the workflow’s `native-performance` artifact. The fixed-layout comparison and workload reports are in the `native-compatibility` artifact. The two workload commands use temporary storage and local loopback services.

### Isolating live service overhead

Repeat the mixed command with `--no-live-reads` to remove chart requests while retaining the producers, synthetic monitoring, status sampling, seal, restart and saved chart verification. The JSON reports zero live queries and a null live p95 for this control. Omit `--probe-every` instead to measure the same chart workload without the synthetic probes. Compare identical fixtures, profile settings and CPU placements across builds.

Each sample includes the server's `scopes` snapshot taken before seal. Compare per-call thread CPU and wall time for `full_decode`, `full_ingest`, `query_read` and checkpoint publication. Scopes are inclusive and overlap. Process CPU through seal also includes HTTP dispatch, worker lifetime, background work and finalization. A reduction in decode CPU alone does not establish a lower total cost.

For embedded RS, record the number of points returned by each selection. Full-history scatter requests may fall behind their scheduled interval, increasing the work of later requests. Check every returned point and reopened statistics. Measure writer drain before joining the live reader and time finalization separately. Confirm correctness for raw projections on both buffered and checkpointed data with `cargo test --lib numeric_requests_match_projected_rows_across_checkpoints`.

## Adaptive generic dataset encoding

[The dataset benchmark](../tools/dataset_bench.py) writes 8,192 rows containing microsecond times, repeated nullable states, recurring rooms and unique text identifiers. Each trial starts a fresh service, flushes once and checks every returned value. Segment bytes include the block headers and compressed frames. They exclude the index, seal and dataset metadata.

```sh
python3 tools/dataset_bench.py target/profile-next/server --candidate target/adaptive/server --rounds 12
```

Local medians from 12 alternating pairs on 16 December 2026 follow. The baseline uses the original BTC3 generic dataset writer. The candidate selects encodings by actual compressed size for each column.

| Measurement | Original | Adaptive |
| --- | ---: | ---: |
| Segment bytes | 159,427 | 142,175 |
| Append, ms | 5.43 | 5.37 |
| Flush, ms | 32.78 | 53.78 |
| Raw query, ms | 8.36 | 6.93 |

The adaptive writer saved 10.8% of segment bytes and added 21 ms per flush in this fixture. Timing includes local HTTP overhead. The extra compression attempts run on flush only. Batch size, state changes and value cardinality affect the trade-off.

Native cross-checks used the deterministic 300-second fixture. Compressed payloads and query results matched in five pairs per mode. The first comparison used legacy creation for the baseline and profile creation for the candidate. Peak rates varied in opposite directions, from 3.68 to 3.28 million rows/s embedded and 2.24 to 2.48 million rows/s over HTTP. Repeating embedded with the same application profile for both builds over 12 pairs gave 3.65 → 3.68 million peak rows/s, 20.86 → 20.63 ms ingestion CPU and identical 50,669-byte median bundles. This short comparison does not establish production performance parity.

```sh
BT_STORAGE_PROFILE=1 BT_RUN_PROFILE="$ENGINE_PROFILE" python3 tools/compare_schema.py \
  target/profile-next/embedded target/adaptive/embedded --pairs 12
```

## Native error storage

See the [error detail and screenshot study](error-storage-study.md) for codec comparisons, block boundary effects and reproduction steps.

## Grouped continuous rollups

Run this against a release build with the server feature on an idle host.

```sh
cargo build --locked --release --bin breaktest-db
python3 tools/grouped_rollup_bench.py target/release/breaktest-db --pairs 5
```

The benchmark writes 864,000 generated monitoring samples to a temporary dataset, flushes each simulated hour and reopens the store. It alternates forced raw reads with automatic rollup selection over HTTP. It checks the complete result and the selected plan on every pair. The hourly query groups by four dimensions. The daily query projects two of those dimensions and combines the other groups. Timings include local HTTP and JSON processing and exclude one warmup pair. The fixture contains no customer data.

## Continuous compression

Run on a host with at least four available CPUs for the default three-worker comparison.

```sh
cargo build --locked --release --bin breaktest-db
python3 tools/continuous_compression_bench.py target/release/breaktest-db --workers 3 --pairs 3
```

Each run publishes twelve batches of 36,000 generated rows with hourly and daily grouped summaries. The benchmark alternates serial and parallel runs. It compares SHA-256 digests of every dataset file after shutdown. It reports the median of each run's median HTTP flush latency, excluding the first flush of each run. Append and sample generation time are excluded. The process CPU limit can reduce the requested worker count. Use a separate replay with automatic flushes to measure sustained ingestion and backlog.

### Continuous ingestion stage measurements

A Linux x64 replay measured 2,452,380 monitoring rows with three compression workers. An instrumented release build recorded elapsed and thread CPU times around each stage. The input, profile, block size, compression level and candidate encodings stayed fixed. Three trials per build rotated execution order. Each trial explicitly flushed after 25 input batches of up to 4,096 rows, with a final flush for remaining data. All nine stores had identical file hashes.

| Median CPU seconds | Previous writer | Direct column encoding | Also prepare dense batches |
|---|---:|---:|---:|
| Read and decompress input | 0.27 | 0.26 | 0.25 |
| Parse CSV | 0.89 | 0.88 | 0.92 |
| Validate | 0.11 | 0.11 | 0.11 |
| Convert batch | 1.20 | 1.17 | 0.58 |
| Append to active buffer | 0.83 | 0.82 | 0.04 |
| Reconstruct raw rows for encoding | 0.96 | 0 | 0 |
| Encode raw blocks and release temporaries | 9.54 | 5.39 | 5.50 |
| Global rollups | 0.14 | 0.14 | 0.14 |
| Grouped rollups | 0.43 | 0.40 | 0.40 |
| Whole process | 15.15 | 9.28 | 8.04 |

The raw encoder borrows one column at a time and assigns dictionary IDs in a single pass. Preparing dense batches allows the writer to copy contiguous ranges while respecting the original calendar, row, byte and snapshot boundaries. Total CPU includes all threads. The rows are independent medians, and the worker stages can overlap in elapsed time. Across all candidate encodings, Zstd accounted for about 2.1 CPU seconds per run, already included above. Final sync and catalog publication took about one second of elapsed time with this explicit flush schedule.

These figures describe one input distribution on a shared host. For a reproducible synthetic file comparison, use the continuous compression benchmark above. To measure sustained rates, use automatic flushing and include the final drain in elapsed time. The performance-test saturation benchmark times acceptance of prebuilt binary batches and reports a different rate.

### Adaptive dictionary and run encoding

A follow-up Linux x64 measurement used the dense writer above as its baseline. Both builds wrote the same 2,452,380 monitoring rows with an explicit flush every 25 batches, the same three compression workers and the same compression level. All six file manifests matched by SHA-256. These medians come from three runs per build on a shared host. Compare within this table because host load differed from the earlier measurements.

| CPU seconds | Dense writer | Fused dictionary and run encoding |
|---|---:|---:|
| Adaptive raw encoding | 4.85 | 2.59 |
| Zstd across all candidates, included in total | 1.88 | 1.79 |
| Whole process | 7.16 | 4.82 |

Nearby big-endian timestamps often share the leading bytes that determined dictionary bucket placement. The adaptive writer mixes four- and eight-byte keys before lookup, compares full bytes for equality, and assigns the same first-seen IDs. It builds plain runs and dictionary runs during one traversal. It still compares all compressed candidates in the original order, including ties. No storage format change is needed.

Run the independent byte comparison with `cargo test --locked fused_candidates_match_independent_encoders_byte_for_byte`. It covers null and empty cells, variable-length IDs and run counts, repeated keys, aligned timestamps and long values.
