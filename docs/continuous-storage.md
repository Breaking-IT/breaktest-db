# Continuous storage and native compatibility

## Design and rollout

1. Preserve the native run writer, COPY units, query readers, error details, synthetic monitoring and Enterprise retention. Compare identical Engine and Enterprise profiles on saved pre-change binaries and candidate builds. Keep this independent of container benchmarks.
2. Replay five calendar years of timestamped data against an isolated service root. Measure files, allocated space, append and seal time, memory, restart and recent and historical reads. Distinguish sparse boundary trials from dense one-second histories.
3. Store new continuous datasets in appendable UTC calendar containers. A flush seals independent compressed blocks. A small atomic catalog publishes all tables and summaries together. Each file contains a tree of immutable block indexes. Reads prune by stream and time before decoding. Size rotation bounds files. Late data adds blocks to the correct partition.
4. Keep time in declared integer ticks and choose reversible timestamp encodings per block. Keep all raw rows, including equal timestamps and delayed measurements.
5. Exercise the same profile contract over HTTP and embedded. Existing Enterprise monitoring may depend on immediate acknowledgement, tenant-wide cleanup, screenshot references, run receipts and verified summary coverage. Do not switch that writer or change deletion policy during this rollout.

## Creating a continuous dataset

Use the same admin endpoint from HTTP or `Embedded::admin`. This example buffers until the oldest sample has waited an hour or an earlier limit is reached. The measurements arrive in milliseconds. One-second samples are retained at their original timestamps.

```sh
post_meter() {
  curl --fail-with-body -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data "$2" "$DB_URL/datasets/meter/$1"
}
post_meter create '{
  "version":1,"lifecycle":"continuous",
  "tables":{"power":[["time","timestamp_ms",false],["meter","text",false],["watts","int32",true]]},
  "settings":{"seal_interval_ms":3600000,"max_buffer_bytes":67108864,
              "flush_rows":100000,"partition":"year",
              "max_file_bytes":1073741824,"max_block_rows":8192},
  "rollups":{"power":{"dimension":"meter","field":"watts","intervals":[3600000,86400000]}}
}'
post_meter append '{"table":"power","rows":[[1735689600000,"p1",400],[1735689601000,"p1",600]]}'
post_meter query '{"table":"power","start":1735689600000,"end":1735693200000,"interval":3600000}'
post_meter flush '{}'
post_meter status '{}'
```

The example returns two samples averaging 500 W. Omit the query interval to read the original measurements. A read from the writable instance includes pending and frozen data. A separate read-only instance sees committed data. `flush` seals pending blocks immediately. Only bounded datasets support the final `seal` operation.

| Setting | Meaning |
| --- | --- |
| `seal_interval_ms` or `flush_ms` | Required. 100 ms through seven days of elapsed buffer time. The timer starts on the first pending sample, independent of event time. |
| `flush_rows` | Required. Trigger between 1 and 1,000,000 buffered rows across all tables. |
| `max_buffer_bytes` or `flush_bytes` | Required. Trigger between 1 KiB and 64 MiB of submitted batch JSON. Heap use also includes decoded values, offsets, concurrent requests, frozen buffers, snapshots and compression workspace. |
| `partition` | UTC `year` by default, or `month`. All tables and summary levels in a dataset share containers. Use separate datasets when data requires independent physical retention. |
| `max_file_bytes` | Rotation target, 64 KiB to 1 TiB, default 1 GiB. One indivisible block, its header or an index page can cross the target. |
| `max_block_rows` | 1 through 8,192, default 8,192. Also start a new chunk after roughly 4 MiB. A full chunk can remain buffered until a flush trigger. |

**Failure window.** The client receives an in-memory acknowledgement. Process termination can lose the current uncommitted interval. A slow or failed disk can extend the window. A graceful shutdown attempts to flush. Failed publication leaves the frozen rows available to the writer for retry. The service applies backpressure to subsequent appends on failed flush or excessive backlog. There is no per-sample journal.

When the active buffer reaches twice the row or byte threshold, up to eight callers per dataset can wait for a buffer swap for up to 16 ms per admission check. Buffered requests may check before decoding and again before insertion. A recorded flush error bypasses the wait. On an explicit HTTP 429 backlog response, check the dataset status for an error and retry the rejected batch with backoff if the backlog is temporary. A lost connection can leave the outcome unknown.

## Time representation

Tables declare `timestamp_s`, `timestamp_ms`, `timestamp_us` or `timestamp_ns` as the first required field, named `time`. Timestamps use nonnegative signed 64-bit Unix ticks and must fit the UTC calendar used by the partitioner. The generic API takes no implicit unit guesses. A timestamp ending in zeros does not change the declared unit. Requests with overflowing bounds or inexact microsecond conversions fail. For example, a 1 µs interval cannot be represented in a seconds table. Use `intervals` in table ticks or `intervals_us` in microseconds, never both. Bound and interval examples appear in [the API guide](datasets.md).

The native Engine keeps millisecond precision by default and continues to transmit PostgreSQL microsecond units in COPY. A sample's duration is independent of its time. Existing native run files do not use the generic container codecs.

## Publication and reads

A five-year history with one small dataset and no size rollover has this layout. A period suffix of `00` denotes a whole year. A month partition uses `01` through `12`. The last number is the size shard.

```text
.datasets/dataset-meter/
  profile.json
  writer.lock
  catalog.bt
  period-202000-0000.breaktest-db
  period-202100-0000.breaktest-db
  period-202200-0000.breaktest-db
  period-202300-0000.breaktest-db
  period-202400-0000.breaktest-db
```

The writer holds one ownership lock. It buffers timestamps as integer arrays and other cells as contiguous typed bytes with nullable offsets. Queries share existing chunks. A flush freezes the buffer under a short lock, then releases the lock while encoding. Late arrivals append new immutable blocks to their original calendar partition. No lateness cutoff or deduplication discards data. Equal timestamps preserve their append order. The clock interval is a persistence policy, independent of the measurement resolution.

Every file starts with `BTCONT01` and a profile fingerprint. Per-column BTC4 compression includes plain, dictionary, run-length and dictionary/run-length options. Timestamp candidates include a fixed interval, sparse exceptions, scaled differences and second differences. Integer candidates include packed offsets and deltas. Floating-point columns also try XOR differences on the original bits. The writer compares actual compressed sizes. Each encoding is reversible in the declared precision.

Each table and resolution owns a small set of index roots per file. Every 16 equally tall subtrees merge into one immutable page in the same file. Each reference has a time range, offset, length and SHA-256 digest. The catalog retains the current roots and committed lengths, so a recent read skips unrelated pages and blocks. Raw data and hourly/daily partial states are independently addressable. Aligned rollup buckets read summaries. Unaligned queries use raw samples for incomplete edges. Queries still return at most 100,000 rows or groups.

The writer synchronizes changed files, synchronizes new directory entries and atomically replaces the checksummed catalog. Directory synchronization follows publication. Readers hold an immutable catalog snapshot. Unpublished tails are invisible and are trimmed on writable reopen or retry. A new uncommitted shard is invisible and can be reused. Missing bytes inside a committed prefix, damaged index pages and selected block checksum failures are errors. File headers and lengths are checked on open. Full payload verification is lazy.

## Raw block metadata

Continuous dataset writers enable both options by default for new raw blocks. Set either environment variable to `0` before starting the server or embedded application to disable it independently. Unset the variable or set it to `1` to enable it. The process caches each setting on first use.

| Writer setting | What it adds |
| --- | --- |
| `BREAKTEST_DB_COLUMN_INTEGRITY` | A checksum of the block shape and column headers. Projected reads can verify the headers and selected columns. Damage confined to unselected columns may surface only when those columns or the full block are read. The full block checksum is retained. |
| `BREAKTEST_DB_BLOCK_STATS` | Exact counts and integer sums for eligible columns in blocks with at least 512 rows. Eligible single-bucket totals can skip reading the payload. This does not verify the skipped payload. |

Existing files need no conversion. Readers use available metadata even if the corresponding writer option is off. Blocks without usable statistics, including partially covered blocks and blocks with deletion masks, use the normal scan path. To compare against a raw scan, set both `"use_rollups":false` and `"use_block_stats":false` on the same [aggregate request](datasets.md).

## Compatibility and retention

[Selective maintenance](selective-delete.md) supports calendar-only histories. The first confirmed delete upgrades the catalog to BTCONT03. It tracks dead leaves, partial block masks, retained summary coverage, retired filenames and audit receipts. Payloads retain the BTCONT01 header. A compatible reader is required even after compaction. When raw samples expire independently, only compatible summary queries can answer the full historical range. Use explicit raw reads to inspect the surviving samples.

Upgrade all readers and back up the offline storage root first, including generic datasets with `--offline-include-host-metrics`. Older version 1 profiles without a partition continue to use generations. An explicit admin `POST /datasets/{id}/upgrade` with `{}` switches subsequent continuous writes to yearly containers. Run the operation on the writable owner with no concurrent requests for that dataset. The operation is repeatable. Old readers reject the upgraded profile. The operation leaves all prior generations intact and readable. Existing generation files still have the original scan cost. There is no automatic historical rewrite or deletion.

The DB never infers a retention policy from the time unit, calendar partition or rollup levels. Enterprise retains its per-customer raw and error settings, independent run cleanup and exclusions. Existing native synthetic storage continues to handle assignments, screenshots, retention proofs and retries. Its files are separate from these containers.

## Verification

Run the release build and tests from the project root. `target/continuous-before` and `target/continuous-final` below each contain a saved `server` executable and the `embedded` schema benchmark. Set the two profile variables to the application-owned JSON files identified in [the API guide](datasets.md).

```sh
cargo build --locked --release --example schema_bench --bin breaktest-db
cargo test --release --locked -- --test-threads=1
cargo test --no-default-features --locked -- --test-threads=1
python3 tools/continuous_bench.py target/continuous-before/server --legacy
python3 tools/continuous_bench.py target/continuous-final/server --legacy
python3 tools/continuous_bench.py target/continuous-final/server --dense
python3 tools/continuous_compat.py target/release/breaktest-db --previous target/continuous-before/server
python3 tools/run_profile_bench.py target/continuous-before --candidate target/continuous-final \
  --profile "$ENGINE_PROFILE" --http-profile "$ENTERPRISE_PROFILE" --baseline-profile --rounds 18 --live-repeats 6
BT_BENCH_BLOCK_SECONDS=10 python3 tools/run_profile_bench.py target/continuous-before \
  --candidate target/continuous-final --profile "$ENGINE_PROFILE" --http-profile "$ENTERPRISE_PROFILE" \
  --baseline-profile --rounds 24 --live-repeats 4 --record-payload-variation
python3 tools/parallel_run_bench.py target/continuous-before target/continuous-final \
  "$ENTERPRISE_PROFILE" --pairs 12 --seconds 300
```

[The continuous benchmark](../tools/continuous_bench.py) replays 2020–2024 including both leap days. It writes one batch group per day, explicitly flushes, restarts the server and checks the first and last minute and all daily counts. The fixture has a meter ID, periodic integer power, a slowly varying temperature and an on/off state. The default uses 60 samples per day. Dense mode uses 86,400. `--legacy` selects microsecond input available on both binaries. The storage format is selected by the server version. Timings include local HTTP and file synchronization. Measurements below are local observations, with some workloads running concurrently.

### Sparse replay, 109,620 rows

| Measurement | Previous generations, µs | Containers, µs |
| --- | ---: | ---: |
| Files including metadata and lock | 18,272 | 8 |
| Logical bytes | 5,467,704 | 2,706,247 |
| Filesystem allocation, bytes | 74,838,016 | 2,965,504 |
| Sum of flush calls, s | 117.59 | 42.05 |
| First status after restart, ms | 18.18 | 4.84 |
| Latest minute, ms | 1,729.18 | 0.95 |
| Earliest minute, ms | 310.66 | 1.24 |
| Daily counts across five years, ms | 2,538.77 | 104.03 |

The small [8,192-row text fixture](../tools/dataset_bench.py) showed a different trade-off over eight alternating pairs. Median append time rose from 4.17 to 5.61 ms, flush fell from 51.06 to 35.44 ms and raw query time fell from 6.42 to 6.11 ms. The single data file grew by 30 bytes because of its 40-byte container header. Compressed block bytes fell by 10 and the complete dataset fell from 142,998 to 142,836 bytes. This path converts JSON to column buffers at admission. Native performance data does not traverse it.

[Compatibility checks](../tools/continuous_compat.py) exercise a real legacy writer, an explicit upgrade, downgrade refusal and a separate temporary synthetic tenant. The tenant keeps 60 months of samples until an explicit raw expiry request. The test verifies the run count and archived monthly summary references after expiry. [Dataset tests](../tests/datasets.rs) cover failure injection, invalid committed lengths, file rotation, all four precisions, unaligned ranges, late events, checksums and read-only recovery. In a separate process termination test, both explicitly flushed rows survived and the pending row was lost.

### Query-time aggregation

[Ad hoc aggregation](datasets.md#ad-hoc-server-side-aggregation) is available on existing generic datasets without a storage format change. A request reads the same snapshot as a raw query and can aggregate several fields at a caller-selected resolution. Time pruning uses the existing index. In calendar containers the reader checks the outer SHA-256 digest covering all compressed frames and their headers before decompressing selected columns. Generation files use the selected columns’ checksums. The scanner can compute row offsets directly from a positive constant timestamp stride. Irregular time series and queries requiring first or last values use decoded timestamps.

[Automatic selection](datasets.md#automatic-rollup-selection) also supports optional multi-field rollups on continuous profiles. Format 3 uses additional BTC4 streams in the same calendar files and the same atomic catalog commit. Each row holds a bucket timestamp, row count and one binary column per configured field. A field stores a non-null count, sum and extrema. Integers use 128-bit accumulators. A double-precision sum can continue the preceding flush's accumulator for the same bucket, field and calendar period. In that case the stored sum includes the preceding samples and a prefix count records how many. Counts and extrema always describe the current fragment alone.

The writer retains one last bucket per configured level in memory. It publishes these accumulators with the rest of the snapshot only on a successful commit. A restart loses this optimization for the next overlapping write. Earlier samples in a continuation are always a subset of the samples already read for that bucket. The reader accepts a continued sum only when its prefix count matches the non-null count already seen. Otherwise it recomputes that bucket from raw samples. Adjacent raw ranges are combined. More than 64 disjoint ranges cause one full scan to bound repeated seeks.

With `--aggregate`, the [continuous benchmark](../tools/continuous_bench.py) reports `trend_ms` for per-meter daily summaries, `automatic_ms` for automatic selection and `aggregate_ms` for the same five measures forced through a raw scan. It checks every returned day after restart. The default replays 60 seconds per day. Use `--dense` for every second.

A local release run with `--years 1 --dense --aggregate` stored 31,622,400 one-second readings in 2020. After restart all 366 daily results matched for count, sum, minimum, maximum and average of the integer readings. Automatic selection read 366 existing daily summary blocks and zero raw blocks in 1.64 ms. Forcing a raw scan read 4,026 blocks in 1,085 ms. The separate per-meter query took 24.84 ms. These are single warm measurements on synthetic data. The block counts illustrate the work saved more reliably than the exact timings.

### Dense replay, 157,852,800 rows

The second-resolution version wrote every second from 2020 through 2024. The server sealed blocks on each explicit daily flush. It reopened five UTC files plus the profile, catalog and writer lock. After the restart the first and last minute matched their source values and all 1,827 daily buckets contained exactly 86,400 measurements.

| Measurement | Calendar containers |
| --- | ---: |
| Files including metadata and lock | 8 |
| Logical bytes including raw and two rollups | 13,719,215 |
| Allocated bytes | 15,810,560 |
| End-of-ingest service RSS, MiB | 47.42 |
| Total wall time in append calls, s | 102.11 |
| Total wall time in flush calls, s | 384.52 |
| First status after restart, ms | 2.78 |
| Latest / earliest minute, ms | 1.19 / 1.71 |
| All daily counts, ms | 65.95 |

The synthetic input repeats every 137 seconds for power, every 31 minutes for temperature and every 10 minutes for the switch. Such repetition compresses unusually well. This is a scale, recovery and resolution check. Do not use this byte count as a sizing recommendation for real P1 measurements or screenshots. The full dense fixture was also run on an intermediate build with timestamp encodings but without packed integers, XOR and combined summaries. That version used 36,723,140 logical bytes in eight files. The multiple changes preclude attributing the difference to any single codec.

### Native run gates

[The product runner](../tools/run_profile_bench.py) compares equivalent creation settings with `--baseline-profile` and selects the HTTP definition independently with `--http-profile`. Query digests must match on every trial. The default single-block trial also requires identical non-metadata payload digests. The 10-second comparison records layout variation from asynchronous work and reports bundle bytes separately. On a dedicated host, use `--max-regression-pct` to fail on adverse median changes beyond the chosen limit. No noisy shared-runner timing threshold is assumed.

[The parallel benchmark](../tools/parallel_run_bench.py) uses the current example to generate one common COPY fixture with millisecond timestamps. It drives four HTTP producers and simultaneous live chart reads. Each service receives 1.8 million requests in 300 simulated seconds, replayed at full speed. It checks final totals and the digest of a sealed aggregate query. The live p95 is for repeated reads of the first two seconds. Bundle boundaries and counts of live chart calls vary by scheduling. CPU covers the decode and ingestion threads. RSS comes from service status, excluding separate reader processes.

### Native measurements on 16 December 2026

Both revisions used the same local Rust release configuration and the matching application profiles. The baseline was captured before implementing the containers. The two tables below measure the storage library and the standalone DB serving Enterprise traffic. They exclude the Enterprise controller and dashboard rendering. All measured query digests matched.

The fixed 300-second block trial ran 18 alternating pairs after both continuous replays completed. Every non-metadata payload digest matched its baseline. Live RSS is a snapshot after the last append. Peak RSS covers the entire child process including sealing and queries. Ingestion CPU covers decoding and accepting the 75,000 rows. Lower times and memory are better.

| Median | Embedded before → after | HTTP before → after |
| --- | ---: | ---: |
| Bundle bytes | 50,669 → 50,669 | 50,669 → 50,669 |
| Ingestion CPU, ms | 21.01 → 21.05 | 23.45 → 23.60 |
| Live RSS, MiB | 23.48 → 23.60 | 17.92 → 17.77 |
| Peak RSS, MiB | 37.76 → 38.76 | 31.16 → 30.99 |
| Peak ingestion, million rows/s | 3.585 → 3.573 | 2.431 → 2.402 |
| Live p95, µs | 49 → 47 | 428 → 418 |
| Sealed p95, ms | 14.40 → 14.51 | 16.28 → 16.30 |
| Finalize, ms | 76.93 → 75.78 | 80.54 → 80.71 |

An earlier 10-pair comparison during the replay also saw higher embedded process peak RSS with this oversized block. The ordinary 10-second test is important for interpreting this result. A median change in this workload is not a production performance guarantee.

The normal 10-second configuration was repeated across 24 alternating pairs with four HTTP reads per live sampling point. The earlier 10-pair comparison during replay had shown an 8.8% higher embedded median size. On repeat, the difference was 1.4%. Embedded sizes overlapped at 122,160–137,162 bytes before and 122,158–137,108 after. Seven distinct baseline and six candidate payload layouts occurred. HTTP had 16 baseline and 14 candidate layouts. The fixed-layout test above controls for this variation. The checkpoint comparison cannot establish byte-for-byte equivalence.

| Median | Embedded before → after | HTTP before → after |
| --- | ---: | ---: |
| Bundle bytes | 134,926.5 → 136,781.5 | 153,311 → 144,276 |
| Ingestion CPU, ms | 21.56 → 21.46 | 24.29 → 24.44 |
| Child process CPU, ms | 212.44 → 211.15 | 88.70 → 88.31 |
| Live RSS, MiB | 24.48 → 25.16 | 17.19 → 17.71 |
| Peak RSS, MiB | 33.16 → 34.19 | 25.46 → 25.77 |
| Ingestion, million rows/s | 3.027 → 3.053 | 1.865 → 1.885 |
| Peak ingestion, million rows/s | 3.577 → 3.582 | 2.326 → 2.305 |
| Live p95, µs | 59 → 51 | 437 → 450 |
| Sealed p95, ms | 3.93 → 3.89 | 5.00 → 4.94 |
| Finalize, ms | 66.60 → 64.88 | 62.27 → 64.25 |

In 12 further pairs with four parallel millisecond producers, throughput moved from 5.94 to 5.86 million rows/s, decode and ingest CPU from 623.67 to 624.05 ms, live dashboard p95 from 0.920 to 0.910 ms and live RSS from 45.23 to 42.87 MiB. The sealed query took 0.828 → 0.796 ms. An earlier concurrent replay under background load saw throughput change from 5.39 to 5.24 million rows/s. The benchmark replays simulated time in short bursts. Sustained wall-clock runs remain unmeasured. The HTTP client and other processes affect timings.

**Release decision.** Keep application pins unchanged. The native write and query paths do not invoke the new container writer. The measurements still show small adverse changes in some cases, especially embedded peak RSS and parallel throughput. Confirm the performance budget on dedicated release hardware with real workloads before migrating applications. This build does not move existing Enterprise synthetic tenants into generic storage.

## Preview adaptive compaction

Send `{"maintenance_plan":true}` to `POST /datasets/{id}/status` or the
same operation via `Database::admin`. The opt-in report is null without a
calendar index. It uses a pinned published catalog after releasing the
writer state lock. It does not flush, open data blocks, rewrite files or
change a deletion preview. The catalog scan scales with partitions,
shards and deletion metadata. The first 128 eligible periods appear in
`maintenance_plan.adaptive.candidates`. Totals include all periods even
when `truncated` is true.

The report shares the adaptive compactor's rules. Entire expired periods
can be retired. Other shards need deletion masks and either complete
expiration or at least 10% estimated waste. `rewrite_input_bytes` sums
selected shard lengths. `retire_only_bytes` needs no rewrite.
`estimated_deleted_bytes` weights compressed block bytes by the deleted
row fraction. Savings and temporary space depend on recompression.
Check the catalog commit count, deferred backlog and retired file count
again after writes. Retired files can still be in use by another process
or a backup. Existing readers have no cross-process leases. Keep the
offline purge procedure, even for files that have been retired for days.
There are no new on-disk records, lifecycle defaults or migration steps.
