# Incremental catalogs and consolidated rollups

**Keep both options off by default.** Choose consolidation for repeated grouped queries over small direct commits. Consider incremental publication when write traffic on a populated catalog matters more than peak throughput. Ordinary WAL is still a better starting point for single-writer durability. See [settings and downgrade steps](dataset-wal.md#incremental-catalogs-and-grouped-rollup-consolidation) before enabling either option.

For the follow-up experiment that updates groups during ingestion, see [incremental accumulation](accumulation.md).

## What we measured

The previous implementation is `546cd6a`. The two options in `c17d26e` are independent. “Both” means serial direct commits with `BREAKTEST_DB_DIRECT_DELTA=1` and `BREAKTEST_DB_DIRECT_ROLLUPS=1`. The WAL and buffered columns use the candidate binary. Every main rate includes an explicit flush. Buffered acknowledgements before that flush have weaker durability. All **rates are thousands of rows per second**. Comparisons are within each environment.

The private, anonymized 24-hour `usw_ports` export contains 63,250 rows with nullable PoE readings and traffic counters. Each replay uses declared device, port and PoE mode tags, five-minute and hourly grouped summaries, compressed BTC2 batches and one persistent HTTP connection per sender. These rates exclude pre-encoding. The [per-trial counters](incremental-direct-results.json) also include rates with encoding, per-request acknowledgement latencies, CPU, peak memory, file sizes, query plans, retries and recovery counts. The source machine received no benchmark traffic.

Runs used an Apple M4 Pro, native macOS APFS with Rust 1.98.1 and ARM64 Linux with Rust 1.100.1 on Docker Desktop. Docker used four CPUs, 4 GiB, no swap, disposable Linux volumes and a host client over loopback. Each trial used a fresh server. For the main comparison three rounds alternated case order. Each table reports medians of independently measured counters. Some phases are short enough that scheduling, file sync and VM load can dominate. A small difference does not establish a sustained gain.

## Four senders

| Host | Rows/request | Previous direct | Both | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 58.8 | 59.6 | 27.1 | 948.3 |
| macOS | 1,024 | 226.6 | 191.8 | 100.6 | 1,057.1 |
| macOS | 4,096 | 607.5 | 502.8 | 307.4 | 1,158.0 |
| Docker | 256 | 462.3 | 417.2 | 396.8 | 929.8 |
| Docker | 1,024 | 929.2 | 748.8 | 926.7 | 1,236.2 |
| Docker | 4,096 | 1,663.4 | 1,181.2 | 1,285.3 | 1,345.8 |

The new paths helped read performance more consistently than ingestion. At 4,096 rows on Docker, acknowledgement throughput rose from 1.70M to 1.84M rows/s. The median final flush grew from 0.84 to 19.02 ms, pulling the rate through flush down 29%. On macOS, 1,024-row throughput fell 15% even though server CPU fell from 103 to 95 ms. Each direct acknowledgement still waits for raw data, catalog replacement and directory sync.

### Query time in milliseconds

The first four columns of times show the grouped query with rollups enabled. The last two force the same aggregate over raw data. Each run checked the answer against the CSV and then timed two warm reads per plan. The query filters on a device and groups by port and five-minute interval.

| Host | Rows/request | Previous direct | Both | WAL | Buffered | Previous raw | Both raw |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 7.70 | 2.81 | 2.67 | 2.73 | 5.35 | 5.40 |
| macOS | 1,024 | 12.04 | 2.65 | 2.80 | 2.82 | 5.58 | 5.35 |
| macOS | 4,096 | 7.30 | 2.60 | 2.70 | 2.92 | 5.30 | 5.37 |
| Docker | 256 | 9.40 | 3.92 | 3.86 | 3.92 | 6.88 | 6.39 |
| Docker | 1,024 | 7.56 | 3.96 | 3.81 | 3.96 | 6.72 | 6.66 |
| Docker | 4,096 | 8.60 | 3.87 | 3.86 | 3.88 | 6.26 | 6.12 |

At 1,024 rows, macOS previously read a median of 17 summary blocks and 86 raw blocks, replaying 43 buckets to preserve exact floating-point results. With consolidation it read one summary block and zero raw blocks. These measurements reflect the state **after flush**. Before consolidation, queries can use already summarized buckets before the outstanding range, then read the affected suffix from the durable raw blocks. Late data can move that boundary backwards.

### Resource costs for 256-row batches

The acknowledgement rate ends at the last HTTP response. The p95 is per request, and CPU is cumulative server time through the final flush. Peak memory is process footprint on macOS and cgroup peak including cache in Docker. OS-reported writes can lag writeback and exclude device-level amplification. Stored size sums logical files after flush. The rollup column is query time in milliseconds.

| Host | Batch | Mode | Ack k/s | Flush ms | Ack p95 ms | CPU ms | Peak MiB | Written MiB | Stored MiB | Rollup ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | Previous | 58.8 | 0.67 | 19.28 | 301.4 | 6.6 | 2.09 | 0.98 | 7.70 |
| macOS | 256 | Both | 61.6 | 33.84 | 20.29 | 236.4 | 18.6 | 1.57 | 0.69 | 2.81 |
| macOS | 256 | WAL | 27.8 | 74.78 | 48.84 | 367.7 | 22.5 | 1.61 | 0.64 | 2.67 |
| macOS | 256 | Buffered | 2,729.4 | 43.72 | 0.48 | 70.2 | 22.0 | 0.64 | 0.64 | 2.73 |
| Docker | 256 | Previous | 466.5 | 0.78 | 2.87 | 142.9 | 33.1 | 1.60 | 0.98 | 9.40 |
| Docker | 256 | Both | 476.1 | 18.74 | 2.58 | 122.3 | 39.2 | 1.18 | 0.69 | 3.92 |
| Docker | 256 | WAL | 532.2 | 39.21 | 3.33 | 113.6 | 33.1 | 1.61 | 0.64 | 3.86 |
| Docker | 256 | Buffered | 2,161.2 | 38.76 | 0.62 | 96.3 | 37.3 | 0.64 | 0.64 | 3.92 |

With four writers and small batches, both options together reduced reported writes by about a quarter and stored size by about 30% on both hosts. Holding the last chunks until reduction increased peak memory, especially on macOS. The cache is bounded per dataset. Two independent levels can use a second compression worker when available. Oversized reductions revert to streaming.

## One sender

| Host | Rows/request | Previous direct | Both | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 16.9 | 16.6 | 25.6 | 819.6 |
| macOS | 1,024 | 65.4 | 61.5 | 98.6 | 1,026.3 |
| macOS | 4,096 | 234.9 | 209.7 | 301.4 | 1,137.1 |
| Docker | 256 | 172.3 | 217.2 | 286.5 | 533.0 |
| Docker | 1,024 | 607.7 | 511.0 | 719.7 | 975.9 |
| Docker | 4,096 | 1,081.9 | 851.9 | 1,103.4 | 1,240.3 |

WAL won all six single-sender comparisons against both options together. With one sender at 256 rows on macOS, direct writes fell from 7.16 to 5.23 MiB and stored size from 1.60 to 0.90 MiB. WAL still wrote just 1.59 MiB and stored 0.61 MiB. One direct publication per request leaves little scope to share sync costs.

## Populated catalog

A separate test seeded 24 earlier monthly partitions with 1,024 time-shifted UniFi rows apiece before starting the timer. These are copies from the same capture. It then replayed the full day with four clients and 256-row requests. Stored size includes the seed. CPU and written bytes cover the timed load. The extra three consolidation-only trials ran after the paired trials. Comparing those with “Both” isolates the effect of catalog deltas, subject to run-order variation.

| Host | Batch | Previous direct | Rollups only | Both | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 63.6 | 63.5 | 60.4 | 28.3 | 966.6 |
| Docker | 256 | 450.9 | 403.0 | 418.5 | 435.1 | 899.6 |

| Host | Batch | Mode | Ack k/s | Flush ms | Ack p95 ms | CPU ms | Peak MiB | Written MiB | Stored MiB | Rollup ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | Previous | 63.6 | 0.46 | 17.10 | 244.2 | 7.4 | 2.73 | 1.27 | 8.23 |
| macOS | 256 | Rollups | 65.6 | 33.43 | 17.02 | 178.8 | 18.5 | 1.69 | 1.00 | 2.90 |
| macOS | 256 | Both | 62.7 | 37.81 | 18.53 | 243.5 | 18.4 | 1.57 | 1.02 | 2.72 |
| macOS | 256 | WAL | 29.0 | 55.97 | 45.39 | 291.2 | 24.8 | 1.62 | 0.96 | 2.76 |
| macOS | 256 | Buffered | 3,495.6 | 45.60 | 0.48 | 69.7 | 24.6 | 0.65 | 0.97 | 2.71 |
| Docker | 256 | Previous | 462.9 | 1.12 | 2.78 | 140.4 | 40.5 | 2.30 | 1.19 | 8.40 |
| Docker | 256 | Rollups | 455.4 | 18.09 | 2.71 | 124.2 | 42.4 | 1.30 | 1.00 | 4.15 |
| Docker | 256 | Both | 476.8 | 18.90 | 2.55 | 120.3 | 50.2 | 1.20 | 1.03 | 3.85 |
| Docker | 256 | WAL | 593.9 | 40.55 | 3.34 | 114.7 | 33.5 | 1.62 | 0.97 | 3.88 |
| Docker | 256 | Buffered | 2,055.9 | 39.54 | 0.67 | 94.7 | 37.5 | 0.65 | 0.97 | 3.88 |

With both options, measured writes fell from 2.73 to 1.57 MiB on macOS and from 2.30 to 1.20 MiB in Docker. Most savings came from combining rollups. Relative to consolidation alone, incremental publication saved about 7–8% more write traffic, and added 0.02–0.03 MiB of retained metadata. The incremental option did not deliver a consistent rate or CPU improvement. On macOS, the consolidation-only run also used less CPU time than the combined run.

## Supplemental single runs

### Separate switches on the same candidate

Four senders with no historical seed. The isolated switches show why the improvements should be evaluated separately. Small full catalogs can already fit in a single filesystem block. Incremental frames can increase stored size without saving any block writes. Consolidation reduces repeated summary encoding and read amplification, but adds work at flush.

| Host | Batch | Neither | Delta only | Rollups only | Both |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 62.7 | 57.2 | 57.6 | 56.7 |
| macOS | 1,024 | 206.5 | 202.8 | 187.2 | 191.4 |
| Docker | 256 | 489.4 | 468.2 | 435.9 | 441.7 |
| Docker | 1,024 | 972.0 | 943.6 | 773.6 | 729.9 |

### Four consecutive days

The longer replay shifts the same capture across four adjacent windows for 253,000 rows with four senders. It crosses the consolidation limit repeatedly. Throughput fell on both hosts. The grouped read on the first day improved from 12.57 to 3.64 ms on macOS and from 10.97 to 5.57 ms in Docker.

| Host | Batch | Previous direct | Both | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 1,024 | 247.2 | 209.3 | 110.2 | 1,717.2 |
| Docker | 1,024 | 1,041.4 | 826.8 | 1,329.6 | 1,689.6 |

### Synthetic request rows

Four producers, including encoding and retries. The first three cases use 500 requests each and the last uses 80. The schema has no grouped rollups. A 50,000-row publication also exceeds the incremental threshold. Both settings are enabled in the direct candidate. The test verifies twenty samplers against generated counts, failure totals, response times and bytes. Use the [bulk import study](durable-performance.md) for longer workloads.

| Host | Batch | Previous direct | Both | Previous WAL | WAL | Previous buffered | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 64 | 16.1 | 16.3 | 7.0 | 7.2 | 406.7 | 410.9 |
| macOS | 256 | 68.8 | 66.1 | 26.8 | 28.2 | 1,540.0 | 1,496.6 |
| macOS | 1,024 | 254.7 | 241.1 | 105.5 | 109.5 | 4,236.2 | 4,145.5 |
| macOS | 50,000 | 4,692.8 | 4,580.7 | 3,568.0 | 3,462.9 | 8,495.1 | 8,351.4 |
| Docker | 64 | 100.7 | 93.9 | 115.6 | 116.5 | 231.3 | 249.5 |
| Docker | 256 | 489.3 | 447.4 | 450.2 | 437.4 | 823.4 | 837.7 |
| Docker | 1,024 | 1,432.3 | 1,417.6 | 1,598.3 | 1,627.0 | 2,713.0 | 2,708.0 |
| Docker | 50,000 | 7,636.8 | 7,121.1 | 7,824.5 | 7,728.2 | 8,015.7 | 8,017.4 |

## Verification

The workspace suite passed 413 tests with five ignored. The dataset subset passed 30 without default features and 32 with parallel sync enabled and small-publication scheduling and coalescing disabled. Coverage includes an interrupted catalog swap, a corrupt ancestor, rollover at 64 frames, rotating retry keys, a read-only snapshot, late writes, cancellation-sensitive sums, partial query windows, month changes, compaction, retention and mode changes.

The final 246 trials comprised 198 UniFi replays and 48 synthetic runs. The UniFi replays verified 15,352,732 expected rows after forced process restarts. The 154 durable runs added an untimed burst of one request per sender after the measured flush, up to 4,096 rows each. Buffered checks cover flushed rows only. Every run also checked the grouped query against the original 2,880 groups before and after restart. Forced process restarts do not establish device power-loss behavior.

Both the v0.4.0 binary and the previous metric-tags binary refused each pending catalog type with HTTP 503 and left the catalog unchanged. A current writer recovered each store and published a full checkpoint, after which both older builds read the legacy-compatible fixture successfully. JSON and BTC2 replay and grouped-to-ordinary WAL recovery passed separately against v0.4.0. These downgrade checks use a schema that the old reader already understood.

In the JSON, `four`, `one`, `history`, `isolate`, `repeat` and `fixture` are the final series. The other 234 trials show the earlier serial reduction experiment with both switches enabled unless explicitly overridden. They are excluded from final medians. Part of the initial macOS four-writer sweep overlapped test compilation. The final sweep began after builds and tests completed. The JSON contains counters only.

## Reproduction

Build both commits in separate checkouts using the [release and fixture instructions](durable-performance.md#how-to-reproduce). Set `old`, `new`, `old_image`, `new_image`, `lib` and `csv` to the corresponding binaries, local Docker images, compiled fixture and private capture. Set `v040` to the v0.4.0 binary for the separate legacy replay check. Use the updated tools and leave process overrides unset.

```bash
for runtime in native docker; do
  a="$old"; b="$new"
  if [ "$runtime" = docker ]; then a="$old_image"; b="$new_image"; fi
  replay_unifi() {
    python3 tools/bench_unifi_clients.py "$csv" "$b" --runtime "$runtime" \
      --formats zstd --reads 2 --rounds 1 --writers 4 --modes direct-serial "$@"
  }
  compare_unifi() {
    replay_unifi --previous-direct "$a" --delta 1 --rollups 1 \
      --modes direct-serial wal buffered "$@"
  }
  compare_unifi --batches 256 1024 4096 --rounds 3
  compare_unifi --batches 256 1024 4096 --writers 1 --rounds 3
  compare_unifi --batches 1024 --copies 4
  for setting in 01 10 11 00; do
    replay_unifi --batches 256 1024 --delta "${setting:0:1}" --rollups "${setting:1:1}"
  done
  compare_unifi --history-months 24 --batches 256 --rounds 3
  replay_unifi --history-months 24 --batches 256 --delta 0 --rollups 1 --rounds 3
  for size in 64:32000 256:128000 1024:512000 50000:4000000; do
    python3 tools/bench_dataset_writes.py "$lib" "$a" "$b" --runtime "$runtime" \
      --delta 1 --rollups 1 --writers 4 --paired --modes direct-serial wal buffered \
      --reads 1 --rounds 1 --formats zstd --batch "${size%:*}" --rows "${size#*:}"
  done
done
python3 tools/check_column_compatibility.py "$old" "$new" --catalogs-only
python3 tools/check_column_compatibility.py "$v040" "$new" --direct-catalogs
```
