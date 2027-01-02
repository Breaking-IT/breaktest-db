# Linux x86-64 qualification for BreakTest DB 0.7.0

Compared candidate `52ec8d7` with v0.6.1 (`6b50c48`) on dockerserver using Rust 1.100.1, the GNU target and isolated synthetic stores on ext4. The Docker permissions fix and the memory test correction do not change the benchmark binaries. These are native database workloads using application profiles. They exclude UI, application and container overhead.

[Paired samples and result digests](release-070-linux.csv) include both binary revisions. Each table reports medians per build. Paired change is the median of the individual percentage changes, so it can differ from the ratio of the two medians. Higher throughput is better. Lower times, bytes and memory are better.

See the [sustained workload follow-up](release-070-memory.md) for executable memory, longer replays and corrected server peak measurements. The original concurrent server peaks below can include launcher memory.

## Original release decision

Both product configurations passed the existing performance gate. The default database workspace benchmark still flagged embedded peak RSS, including a narrower miss without default features. Keep the candidate untagged while investigating those results. No performance threshold changed.

The release-profile comparison reduced total CPU by 18.46% for embedded and 9.64% for Platform. Platform live latency rose 1.60% and ingestion CPU rose 2.01% on paired medians. Neither triggered a gate. Live RSS increased in all eight concurrent Platform pairs (+3.52% paired) while median peak RSS was unchanged. Track live memory on longer runs.

## Product workloads

Both applications supplied the same seven-table profile (SHA-256 `cf07d8506203311113c895a3e89d7a4d715c3211513f2013f0dcf0cdb536345a`). The Platform checkout pins v0.6.1. The embedded checkout uses `default-features = false`. No application settings or pins were changed.

The `app` series uses the default release server and builds both embedded drivers with BreakTest's release settings. Each mode alternates the order of the two builds over 24 pairs. Each sample writes 50 synthetic batches of 1,500 requests, makes live queries, seals and reopens the run, then reads 40 windows. Total CPU includes child processes. Peak RSS is the child high-water mark. The [release gate](../../tools/check_run_performance.py) uses a paired sign test with a family-wise correction and a 5% margin for embedded peak RSS and both live RSS measurements.

### Platform over HTTP

| Metric | v0.6.1 | 0.7.0 candidate | Paired change | Worse pairs |
| --- | ---: | ---: | ---: | ---: |
| `rows_per_s` | 2,176,058.740 | 2,200,076.933 | +0.70% | 11/24 |
| `ingest_cpu_ms` | 16.477 | 16.572 | +2.01% | 14/24 |
| `cpu_ms` | 115.304 | 105.545 | -9.64% | 3/24 |
| `live_rss_mib` | 22.330 | 22.623 | +1.83% | 15/24 |
| `peak_mib` | 26.178 | 26.141 | -0.12% | 7/24 |
| `live_p95_us` | 347.777 | 359.123 | +1.60% | 14/24 |
| `query_p95_us` | 972.111 | 871.648 | -8.65% | 3/24 |
| `seal_ms` | 76.617 | 65.558 | -11.50% | 6/24 |
| `bundle_bytes` | 124,458.500 | 122,399.500 | -1.65% | 0/24 |

### BreakTest embedded

| Metric | v0.6.1 | 0.7.0 candidate | Paired change | Worse pairs |
| --- | ---: | ---: | ---: | ---: |
| `rows_per_s` | 3,914,812.999 | 3,930,745.525 | +1.10% | 9/24 |
| `ingest_cpu_ms` | 14.740 | 14.876 | +0.30% | 14/24 |
| `cpu_ms` | 82.182 | 67.356 | -18.46% | 0/24 |
| `live_rss_mib` | 27.867 | 28.037 | -0.10% | 12/24 |
| `peak_mib` | 28.381 | 29.012 | +1.40% | 18/24 |
| `live_p95_us` | 51.500 | 43.000 | -11.45% | 5/24 |
| `query_p95_us` | 484.500 | 372.000 | -23.45% | 1/24 |
| `seal_ms` | 68.255 | 61.317 | -11.01% | 0/24 |
| `bundle_bytes` | 123,284.000 | 121,221.000 | -1.67% | 0/24 |

## Memory controls

- `comparison` used default database features for both embedded binaries, as in the repository CI benchmark. Peak RSS rose from 29.40 to 31.23 MiB (+6.64% paired, worse in 21/24). This exceeded the gate.
- `product` disabled default features for both embedded binaries and kept the database workspace compiler profile. Peak RSS rose from 28.21 to 29.71 MiB (+5.02% paired, worse in 21/24). This also exceeded the gate. An exploratory run overlapping a separate memory stress test was excluded from the tables.
- A separate 12-pair diagnostic sampled Linux process RSS every millisecond. With default features, median file-backed RSS at the sampled peak increased from 11.04 to 12.68 MiB and anonymous RSS increased from 18.32 to 18.95 MiB. Without defaults, file-backed RSS increased from 10.63 to 11.76 MiB and anonymous RSS fell from 18.73 to 18.34 MiB. File-backed pages include code and mapped files. These samples do not establish which mapping caused the increase.

## Concurrent Platform load

The `mixed` series ran eight alternating pairs with four writers, a 50 ms batch interval and six seconds of paced input per trial. Each trial ingested 720,000 requests alongside live charts, analytical queries and synthetic monitoring. Saved chart and analytical result hashes matched. These short trials are descriptive. They do not measure saturation throughput or carry the 24-pair significance test.

| Metric | v0.6.1 | 0.7.0 candidate | Paired change | Worse pairs |
| --- | ---: | ---: | ---: | ---: |
| `batch_p95_ms` | 2.361 | 2.342 | +0.60% | 5/8 |
| `live_p95_ms` | 1.126 | 1.203 | +3.30% | 5/8 |
| `analytical_p95_ms` | 15.348 | 15.518 | +1.59% | 5/8 |
| `saved_p95_ms` | 0.628 | 0.629 | -1.46% | 3/8 |
| `ingest_cpu_ms` | 244.657 | 239.664 | -1.42% | 3/8 |
| `cpu_to_seal_ms` | 1,298.426 | 1,290.007 | +0.65% | 5/8 |
| `peak_mib` | 48.492 | 48.492 | +0.00% | 1/8 |
| `live_rss_mib` | 42.771 | 44.549 | +3.52% | 8/8 |
| `seal_ms` | 73.412 | 71.826 | -3.32% | 2/8 |
| `bundle_bytes` | 251,044.000 | 254,432.000 | +1.03% | 6/8 |

## Packaging and correctness

- Extracted Debian, RPM and tar packages passed version and offline SQL tests. The standalone Studio archive passed its launcher checks. The release image was built from the Linux AMD64 tar package.
- Restrictive extraction permissions initially prevented the unprivileged container from reading the launcher. Docker now sets executable modes explicitly. As UID 1000 the rebuilt image passed a read-only root filesystem test with temporary SQL storage and a filtered average of 56. The Compose smoke test passed authenticated ingestion, forced termination, volume recovery and row checks.
- The Linux Studio archive queried a fresh offline store and the running packaged server through a temporary loopback port. The CLI inserted three rows in each store and both filtered means were 56. This test used the default image entry point with a temporary in-memory data directory.
- Seven Linux CLI and daemon tests passed. The memory-pressure test initially received HTTP 200 instead of 503. It was sizing the limit with an outdated cgroup estimate that counted clean active file cache. The test now obtains the working set from the server with an RSS floor and retains the same headroom, rejection requirement and recovery assertions. Both the debug and packaged servers subsequently returned 503 and resumed reads and ingestion without restarting.
- Both profiles opened successfully. JSON round trips and restore passed in all four writer/reader combinations. Bidirectional recovery covered replay, historical bundles, rollback and WAL recovery. A process crash recovered all 30 acknowledged batches without duplicates. This does not test physical power loss.
- `strict` used four additional pairs per mode with 300-second blocks and strict payload checks. With 10-second blocks the runner allows checkpoint layout variation and still enforces result hashes.

## Reproduction

Build each revision in a separate checkout with its own locked dependencies. Save the default release `btdb` (v0.6.1 uses `breaktest-db`) as `server`. For `app`, build the embedded driver as follows and save `target/release/examples/schema_bench` as `embedded` next to that server.

```sh
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_STRIP=symbols \
  cargo build --release --locked --no-default-features --example schema_bench
```

With those directories named `pin` and `candidate`, and the two application profiles copied locally, run the following from the candidate repository.

```sh
BT_BENCH_BLOCK_SECONDS=10 python3 tools/run_profile_bench.py pin --candidate candidate \
  --profile embedded.json --http-profile platform.json --baseline-profile \
  --rounds 24 --live-repeats 12 --record-payload-variation > app.json
python3 tools/check_run_performance.py app.json
```

For `product`, omit the two compiler overrides. For `comparison`, also omit `--no-default-features`. The concurrent test used the default-feature v0.6.1 fixture generator.

```sh
python3 tools/sustained_run_bench.py pin/server candidate/server pin/embedded platform.json \
  --workers 4 --batch-ms 50 --seconds 6 --pairs 8 --probe-every 2 --analytical > mixed.json
```
