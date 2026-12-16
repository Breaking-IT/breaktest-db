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
