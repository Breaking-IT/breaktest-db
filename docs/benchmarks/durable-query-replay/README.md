# Durable query and performance run benchmarks

1 January 2027 · Linux x86-64 on dockerserver

The two workloads answer different questions. The 10M and 100M tests replay durable dataset writes and measure the native JSON API. The smaller paired tests measure live and sealed performance runs through BreakTest embedded and the service used by Platform. Their seal times are separate from dataset flush times.

| Build | Source | Purpose |
|---|---|---|
| v0.6.0 | `4634a5b` | Released standalone image and matching embedded source |
| Previous | `708afd2` | Worktree immediately before integrating v0.6.0 |
| At start | `7a15484` | Integrated worktree before this tuning pass |
| Current | `0020aea` including `bf85c2c` | Optimized run reader, sealing, WAL and dataset scans |

## Findings

At 100M the new build processed 2.06 times as many rows per second as v0.6.0 and 1.88 times as many as the previous worktree. It used 49% and 47% less server CPU respectively. The 100M ingestion phase alone peaked at 70.86 MiB of sampled anonymous plus shared memory, compared with 80.62 and 86.75 MiB. Most of the reduction against v0.6.0 in the whole-trial peak came during queries.

The largest gains were for recurring dashboards. The 100M grouped trend took 187.13 ms on its first request and had a 5.84 ms median. The current build won 12 of 15 query medians at 100M. Its other three medians were within 0.08 ms of the faster reference. At 10M the largest absolute gap was 0.14 ms for the summary trend. A three-trial comparison cannot establish that small differences will persist.

The 100M query suite used 2.05 CPU seconds on the first pass, down from 22.86 on v0.6.0 and 14.59 on the previous worktree. The reduction in follow-up CPU was larger. The 10M final flush took 34.64 ms compared with 27.80 and 26.63 ms, while the 100M flush took 7.92 ms compared with 8.52 and 27.06 ms. The outstanding batch at the end varies with checkpoint timing.

## Reading the results

Each dataset trial used a fresh, private bind mount and a new container limited to four CPUs and 4 GiB with swap disabled. No existing store was mounted. Trials ran serially. No host caches were dropped. The fixture generated 1,000 requests per second of event time across 20 samplers. A separately loaded summary table contains one row per sampler per second. The server received four streams of 10,000 rows per request, using the default durable JSON writer. No reduced-durability mode was enabled.

- Throughput includes client encoding through the last acknowledgement. CPU is server cgroup time during ingestion, including live reads. The [individual trials](trials.csv) include client CPU, retries and final flush separately.
- Peak memory is the highest sampled anonymous plus shared memory across the trial, at roughly 50 ms intervals. The cgroup high-water mark also includes filesystem cache. Storage measures directory growth on disk after flushing.
- Every 250 ms the client tried a five-second query on an acknowledged prefix. Live reads are summed across trials. Live p95 is the median of the per-trial nearest-rank p95s.
- Latencies are client wall time in milliseconds. There were three passes on each store, each with seven reads for short windows and summary queries, three for other scans and one for the histogram. Each entry is the median within a trial followed by the median across three fresh trials. The starting build had one diagnostic trial per size. Repeat CPU covers a whole pass, using the median of passes two and three.
- Trend queries target 125 time buckets, optionally grouped by sampler. The original histogram test computes P95 and P99 client-side from server counts. The separate SQL and JSON rank tests compute exact percentiles on the server. All reads were checked against generated references. Automatic rollups were disabled.
- The [query measurements](queries.csv) separate first, median and subsequent requests. [Direct reads](direct.csv) cover the SQL and JSON comparisons. [Native runs](runs.csv) include both batches of paired trials and their combined results.

## 10 million requests

| Build | M rows/s | CPU s | Peak MiB | Raw MiB | With summaries MiB | Live reads | Live p95 ms | Repeat CPU s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| v0.6.0 | 0.74 | 9.00 | 92.21 | 85.71 | 86.81 | 150 | 31.06 | 2.45 |
| Previous | 0.81 | 8.28 | 79.75 | 85.31 | 86.41 | 133 | 37.89 | 1.71 |
| At start | 0.73 | 8.98 | 84.77 | 85.71 | 86.81 | 50 | 36.46 | 2.03 |
| Current | 1.53 | 4.58 | 67.92 | 84.44 | 85.54 | 91 | 1.63 | 0.32 |

Current throughput ranged from 0.95 to 1.53 M rows/s. Peak cgroup memory including file cache was 158.8 MiB at the median. Every live read matched the full five-second reference.

| Request, ms | v0.6.0 | Previous | At start | Current | Current first |
|---|---:|---:|---:|---:|---:|
| 5 seconds | 0.387 | 0.492 | 0.471 | 0.490 | 1.14 |
| Total | 0.976 | 1.118 | 1.653 | 1.031 | 1.79 |
| Trend | 16.424 | 6.160 | 18.218 | 1.138 | 3.45 |
| Grouped trend | 27.630 | 23.667 | 27.345 | 2.937 | 22.86 |
| Summary 5 seconds | 0.375 | 0.383 | 0.352 | 0.408 | 0.76 |
| Summary total | 0.312 | 0.316 | 0.307 | 0.341 | 0.81 |
| Summary trend | 1.811 | 1.275 | 1.810 | 1.413 | 1.83 |
| Summary grouped trend | 4.893 | 3.229 | 4.828 | 3.226 | 4.22 |
| Histogram for P95 and P99 | 13.016 | 9.947 | 13.084 | 3.067 | 10.36 |
| Equality | 18.519 | 15.306 | 15.184 | 0.973 | 1.25 |
| Inequality | 30.943 | 14.250 | 15.891 | 0.991 | 1.29 |
| IN | 30.753 | 15.159 | 15.662 | 0.883 | 1.61 |
| Range | 46.689 | 14.943 | 17.201 | 0.997 | 1.49 |
| Combined | 38.674 | 22.221 | 23.338 | 0.906 | 16.86 |
| Prefix | 47.603 | 15.434 | 46.923 | 0.901 | 1.20 |

Current had the lowest median against both reference builds in **10 of 15** query shapes, comparing before rounding. Differences of a few microseconds can be noise. The first request in each phase can use work from earlier phases. Separate filter-first runs below show the cost without a preceding grouped trend or histogram.

## 100 million requests

| Build | M rows/s | CPU s | Peak MiB | Raw MiB | With summaries MiB | Live reads | Live p95 ms | Repeat CPU s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| v0.6.0 | 0.74 | 88.99 | 311.93 | 857.13 | 868.04 | 1493 | 34.31 | 22.37 |
| Previous | 0.81 | 85.04 | 86.78 | 853.14 | 864.03 | 1342 | 38.20 | 14.57 |
| At start | 0.73 | 90.00 | 248.92 | 857.13 | 868.05 | 502 | 34.52 | 17.58 |
| Current | 1.52 | 45.35 | 72.88 | 844.40 | 855.32 | 824 | 1.58 | 0.47 |

Current throughput ranged from 1.26 to 1.53 M rows/s. Peak cgroup memory including file cache was 958.2 MiB at the median. Every live read matched the full five-second reference.

| Request, ms | v0.6.0 | Previous | At start | Current | Current first |
|---|---:|---:|---:|---:|---:|
| 5 seconds | 0.458 | 0.416 | 0.456 | 0.421 | 0.89 |
| Total | 5.549 | 3.985 | 4.006 | 2.814 | 4.22 |
| Trend | 148.202 | 30.113 | 144.665 | 2.878 | 4.05 |
| Grouped trend | 228.266 | 202.068 | 223.453 | 5.843 | 187.13 |
| Summary 5 seconds | 0.376 | 0.389 | 0.392 | 0.385 | 0.81 |
| Summary total | 0.486 | 0.585 | 0.435 | 0.563 | 1.17 |
| Summary trend | 6.890 | 4.963 | 6.412 | 0.743 | 5.93 |
| Summary grouped trend | 14.118 | 7.993 | 14.604 | 2.315 | 11.83 |
| Histogram for P95 and P99 | 106.382 | 74.848 | 100.636 | 5.646 | 68.65 |
| Equality | 174.617 | 138.404 | 142.864 | 2.650 | 3.06 |
| Inequality | 295.933 | 138.775 | 146.467 | 3.008 | 3.68 |
| IN | 294.570 | 136.923 | 146.954 | 3.013 | 3.10 |
| Range | 450.481 | 140.266 | 137.634 | 2.808 | 2.75 |
| Combined | 388.362 | 229.424 | 239.493 | 2.950 | 145.37 |
| Prefix | 465.928 | 141.059 | 454.411 | 2.555 | 2.91 |

Current had the lowest median against both reference builds in **12 of 15** query shapes, comparing before rounding. Differences of a few microseconds can be noise. The first request in each phase can use work from earlier phases. Separate filter-first runs below show the cost without a preceding grouped trend or histogram.

## First reads and reuse across SQL and native JSON

Each suite used a separate new dataset. A first read here means the first request with that shape after loading the data, with the host file cache left alone. Values are wall milliseconds. SQL ran first in the full 100M filter and percentile suites, so subsequent native reads reused eligible state. JSON ran first in the clipped-range suite and the separate 10M filter check.

| Suite | First SQL | Repeat SQL | First JSON | Repeat JSON |
|---|---:|---:|---:|---:|
| 10M combined, JSON first | 1.42 | 0.80 | 17.48 | 0.80 |
| 100M equality | 119.88 | 2.96 | 6.93 | 2.19 |
| 100M range | 66.90 | 2.69 | 7.58 | 2.24 |
| 100M combined | 147.11 | 2.89 | 6.27 | 2.19 |
| 100M clipped, JSON first | 4.90 | 2.65 | 138.41 | 3.19 |
| Clipped, new threshold | 6.72 | 2.72 | 3.27 | 2.49 |
| 10M exact ranks | 8.08 | 0.83 | 1.66 | 0.83 |
| 100M exact ranks | 65.22 | 3.62 | 3.81 | 3.12 |
| 100M filtered exact ranks | 141.64 | 3.82 | 2.81 | 3.25 |

The clipped query skips 2.5% plus 1,337 rows at the start and 2.5% plus 2,937 rows at the end. Changing the threshold from 199 to 399 reuses only the eligible tag distribution. A C++ reference computed count and sum separately for each range. The rank query checks COUNT(*), non-null count, sum, min, max, average, P50, P95 and P99 against independently computed interpolated ranks. Each query ran four times, or five for ranks. Repeat means the median after the first request.

## Native BreakTest runs on Linux

The embedded library runs in process. Platform uses its loopback HTTP service. Each trial ingests 50 batches of 1,500 requests, checks live two-second charts, seals the run and reads 40 slices of 500 requests. Embedded reopens the sealed run. Platform keeps its service process running. CPU here covers the entire child process in milliseconds. RSS is a live sample. All builds agreed on the input and result hashes within each suite. The SQL workload submits four background queries during ingestion that calculate one-second counts, averages and exact P95. The v0.6.0 build has no matching run SQL endpoint.

### Standard

| Product and build | M rows/s | Live p95 µs | Seal ms | CPU ms | RSS MiB | Sealed p50 µs | Sealed p95 µs | Grouped µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Embedded v0.6.0 | 4.46 | 41.00 | 87.70 | 148.27 | 23.14 | 1,152.00 | 1,311.50 | 1,491.75 |
| Embedded Previous | 4.42 | 30.00 | 80.26 | 122.90 | 22.07 | 535.00 | 616.50 | 1,168.12 |
| Embedded At start | 4.42 | 38.50 | 87.44 | 119.09 | 24.01 | 537.00 | 676.00 | 1,328.14 |
| Embedded Current | 4.55 | 30.00 | 61.75 | 85.79 | 24.96 | 535.50 | 655.50 | 117.66 |
| Platform v0.6.0 | 2.52 | 383.90 | 91.38 | 101.04 | 19.07 | 1,479.05 | 2,130.33 | 1,858.30 |
| Platform Previous | 2.51 | 360.70 | 83.71 | 100.62 | 17.12 | 943.66 | 1,322.99 | 1,709.34 |
| Platform At start | 2.52 | 381.42 | 90.48 | 97.29 | 19.60 | 948.79 | 1,433.52 | 1,843.76 |
| Platform Current | 2.50 | 373.63 | 64.78 | 71.86 | 20.61 | 946.93 | 1,299.14 | 617.53 |

### Concurrent SQL

| Product and build | M rows/s | Live p95 µs | Seal ms | CPU ms | RSS MiB | Sealed p50 µs | Sealed p95 µs | Grouped µs | SQL µs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Embedded Previous | 4.05 | 33.00 | 80.43 | 130.45 | 23.08 | 534.50 | 630.50 | 1,165.30 | 1,408.41 |
| Embedded At start | 4.40 | 42.00 | 86.67 | 122.59 | 24.95 | 537.00 | 645.50 | 1,332.83 | 968.24 |
| Embedded Current | 4.50 | 30.00 | 61.01 | 89.36 | 25.27 | 539.00 | 658.50 | 119.63 | 943.16 |
| Platform Previous | 2.34 | 417.21 | 83.87 | 110.06 | 18.58 | 961.50 | 1,484.57 | 1,735.89 | 1,849.14 |
| Platform At start | 2.39 | 405.10 | 90.86 | 102.79 | 20.90 | 957.97 | 1,364.70 | 1,847.41 | 1,369.85 |
| Platform Current | 2.43 | 393.20 | 64.01 | 75.42 | 21.59 | 968.23 | 1,599.28 | 628.98 | 1,342.52 |

The standard fixture also ran locally on macOS in 31 alternating release trials with LTO disabled. Current sealing was 47.92 ms against 66.53 ms on the previous worktree and 74.93 ms at the start. Live p95 was 26 µs against 27 and 33 µs. Local throughput was 4.54 M rows/s against 4.67 and 4.62. Sealed p50 was 471 µs against 453 and 456 µs. The local sample demonstrates a small remaining tradeoff on this workload.

## Remaining tradeoffs

With 36 measured Linux pairs per build and workload, standard embedded live p95 matched the previous worktree. Platform live p95 rose 3.6% against that worktree and fell 2.7% against v0.6.0. With concurrent SQL, Platform's sealed slice p95 rose 7.7% against the previous worktree and 17.2% against the integrated starting point. Its median stayed within 2% of both. Standard live RSS rose by 2.9 MiB embedded and 3.5 MiB on Platform relative to the previous worktree. The RSS figures describe one point in a short run. The two batches had 21 and 15 trials after a warmup, reversing build order on alternating trials.

A second Platform check extended the SQL workload to ten passes over the same 40 slices. Results below are medians across 18 alternating trials, for 21,600 timed HTTP requests. All payload and result hashes matched within this check.

| Build | Sealed p50 µs | Sealed p95 µs | Seal ms |
|---|---:|---:|---:|
| Previous | 949.62 | 1,149.46 | 83.75 |
| At start | 951.92 | 1,139.88 | 90.68 |
| Current | 951.28 | 1,146.31 | 64.47 |

P95 differed by less than 1% in this longer check. This leaves an open question about first access after sealing. A short sequence of distinct reads puts more weight on the cost of the first few slices.

### Comparison with historical results

The earlier 100M comparison on this host measured ClickHouse at 0.62 M rows/s, 151.72 server CPU seconds, 541.94 MiB sampled peak, 4,586.90 MiB raw storage and 37.98 ms live p95. Its equality, range and combined filter medians were 95.46, 77.17 and 134.28 ms. Compressed TimescaleDB reached 14.62 ms for equality and GreptimeDB reached 35.41 ms for the combined predicate. These are historical reference points. Other databases were not rerun here. The first 100M SQL equality and combined reads still took 119.88 and 147.11 ms. Reuse sharply reduces this cost, so dashboard refresh results cannot establish leadership on one-off filters.

## Why the timing changed

- The performance run reader reconstructs missing chart seconds together, shares immutable labels and uses precomputed states on compatible charts. Late corrections and incomplete periods still require exact handling.
- The dataset writer parses typed JSON directly and can publish overlapping prepared writes together. The first publisher starts immediately. The file and directory must both be synced before acknowledgement. Timestamp encoding remains lossless.
- SQL and JSON can share exact group subtotals and integer distributions from complete immutable spans. A range boundary, pending rows or incompatible values can require decoding. Parsed index pages still require digest verification. The shared disposable statistics and page cache has an accounting cap of 1/256 of the process memory limit, up to 12 MiB. Active requests and results have separate costs. See [integer scan statistics](../../datasets.md#integer-scan-statistics).

## Recovery and compatibility

The Rust suite passed 642 tests with six ignored. Additional checks included a million-row restore, writer admission while the publisher was blocked, and 540 SQL, native aggregate and reference-scan checks on 164,377 synthetic rows with late writes, nulls and clipped time windows, split across a forced restart. The first 180 queries were repeated exactly after recovery, followed by 180 with new thresholds, windows and origins. The Python reference independently calculates group totals and interpolated percentiles.

Cross-version crash tests reopened individual and grouped WAL files across v0.6.0 and the candidate in both directions. Thirteen in-flight process kills recovered all 389 acknowledged batches without duplicates. These tests cover process termination, with no simulation of power loss or storage controller failures.

**Rollback matters.** v0.6.0 understands both existing WAL formats. Before reverting to an older writer without grouped replay support, including `708afd2`, stop producers, recover and flush with a group-aware build and confirm no pending writes remain. Setting `BREAKTEST_DB_WAL_GROUP=0` affects only future writes. See [concurrent WAL publication](../../dataset-wal.md#concurrent-wal-publication).

## Reproduction

The [replay tools](../../../tools/durable_replay/) consolidate the drivers used for the measurements. The original fixture and comparison driver are pinned to the local safeguard commit. Extract only the five source files below. The host needs Linux, Docker with cgroup v2, more than 20 GiB free scratch space, a C++17 compiler and Python with NumPy and psycopg. The run used Python 3.14, NumPy 2.6 and psycopg 3.3. The preexisting `breakingit/breaktest-db-standalone:0.6.0` image ID was `sha256:52c3b5c854f45e7a5091b144dc52fd8c30044456bd40e0a7d3445ab0b5a897d4`. Image pulls are disabled.

Build the source controls and candidate for Linux x86-64 with Rust 1.100.1 and `cargo build --release --locked`. Copy the server binaries to the private directory under the labels `previous`, `initial` and `final13` respectively. The tag uses the image directly. For the shorter paired trials, supply `emb_LABEL` and `http_LABEL` for tag, previous, initial, guards13 and repeat13. The last two labels point to identical candidate builds. Use the current `examples/embedded_bench.rs` with `--example embedded_bench --features studio` on all source trees except the tag, which uses `--features breaktest`. Build the HTTP binaries with `--features run-sql` and use the released standalone binary for the HTTP tag.

```sh
set -eu
work=$(mktemp -d "${TMPDIR:-/tmp}/btdb-perfrun.XXXXXXXX")
git archive 6043761:tools scale_request_stores.py request_filters.py compare_request_stores.py memory_probe.py request_fixture.cpp | tar xf - -C "$work"
cp tools/roundtrip.py tools/restore.py tools/run_profile_bench.py tools/durable_replay/*.py tools/durable_replay/oracles.cpp "$work/"
# Populate the fresh directory with the release binaries described above.
cd "$work"
export OPENBLAS_NUM_THREADS=1
g++ -std=c++17 -O3 -march=native -shared -fPIC oracles.cpp -o oracles.so
for n in 10000000 100000000
do
  python3 replay.py initial "$n" a
  for trial in a b c
  do
    for v in tag previous final13
    do
      python3 replay.py "$v" "$n" "$trial"
    done
  done
  python3 replay.py final13 "$n" quantiles --suite quantiles
done
python3 replay.py final13 10000000 jsonfirst --suite jsonfirst
python3 replay.py final13 100000000 sqlfirst --suite sqlfirst
python3 replay.py final13 100000000 sliced --suite sliced
python3 runs.py guards13 --pairs 21
python3 runs.py repeat13 --pairs 15
python3 runs.py guards13 --pairs 18 --http-tail 10
python3 report.py . output --http-tail 10
```

The Linux binaries used for the candidate had these SHA-256 digests.

| Executable | SHA-256 |
|---|---|
| Dataset server | `e66425cfe00f0f85520f0191462d01eb76a54cf95d183bf9eaf762b19d49e057` |
| Embedded example | `332377e136fe7242d23884e2df44a4614cb361ae55e7f2b42af66ab85c0faee4` |
| Platform server | `9081308760049d65d49d434f73c1dfa5979aadf735dcf51dbde4e0878e1eafc7` |

For the independent correctness checks, run the following from the source checkout with the two release executables available.

```sh
PYTHONPATH=tools python3 tools/durable_replay/differential.py target/release/breaktest-db
python3 tools/recovery_compat.py target/release/breaktest-db --previous "$TAGGED_BINARY" --dataset-wal
```
