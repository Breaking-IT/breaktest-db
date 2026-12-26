# Small direct commits on metric-tags

**Keep ordinary WAL as the default for durable continuous datasets.** Direct commits improved most when several clients were writing at once. A single client still paid for a full publication on each request. At 256 rows that meant 248 publications and roughly 1.60 MiB stored for one day of UniFi data, compared with one final publication and 0.61 MiB stored with WAL. WAL also served the rollup query faster.

For a concurrent importer, try `BREAKTEST_DB_DIRECT_COMMIT=1` with durable writes enabled. Leave sync serial initially. At 4,096 rows and four writers, Docker direct reached 1.72M rows/s with 0.65 MiB written, versus 1.29M and 1.04 MiB for ordinary WAL. For small interactive writes, compare grouped WAL as well. See [settings and rollback](dataset-wal.md), [larger imports](durable-performance.md) and [all measured trials](small-direct-results.json).

See the [follow-up on incremental catalogs and rollup consolidation](incremental-direct.md) for measurements of the two newer opt-in settings.

## Real UniFi replay

Measured 26 December 2026 on an Apple M4 Pro, with release builds of `75489b5` (previous) and `b7a7bda` (new). Native runs used macOS APFS and Rust 1.98.1. Linux used Docker Desktop ARM64, Rust 1.100.1 Bookworm, four CPUs, 4 GiB, no swap and a fresh Linux volume. Each trial used a new server and database. Clients ran on the host over loopback. The same anonymized 24-hour `usw_ports` export supplied 63,250 rows with nullable PoE readings and traffic counters. The source received no benchmark traffic.

Each sender reused a connection. Pre-encoded, compressed BTC2 batches included the final partial batch. Tags were device name, port index and PoE mode. The dataset maintained five-minute and hourly grouped rollups. Its 100,000-row, 64 MiB and 60-second thresholds let WAL and buffered modes accumulate the full capture before the final flush. Direct commits had to publish during ingestion. This short workload favors modes that can defer encoding. It also lets a direct writer overlap encoding with subsequent requests, which can improve time through flush even when individual acknowledgements are slower.

### Four senders

Median **thousands of rows/s through explicit flush**. The first two columns of rates compare serial direct commits. The default dataset setting remains buffered unless durability is enabled or overridden. The remaining modes use the new build. Buffered acknowledgements have no crash guarantee before flush. Three trials per cell, with order reversed on alternating rounds. Docker at 256 uses all five trials, including two extra rounds after both direct builds had a slow first run.

| Host | Rows/request | Previous direct | New direct | WAL | Grouped WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 33.9 | 66.9 | 28.3 | 56.2 | 1,006.6 |
| macOS | 1,024 | 123.9 | 229.1 | 112.3 | 216.5 | 1,154.6 |
| macOS | 4,096 | 407.4 | 650.2 | 350.1 | 701.9 | 1,299.6 |
| Docker | 256 | 175.3 | 385.4 | 415.3 | 551.1 | 915.3 |
| Docker | 1,024 | 588.0 | 962.2 | 903.5 | 1,047.1 | 1,270.1 |
| Docker | 4,096 | 1,025.0 | 1,718.8 | 1,293.2 | 1,286.2 | 1,402.3 |

The first Docker 256-row pair ran at 25.4k and 46.9k rows/s, with p95 acknowledgements of 84.5 and 91.3 ms. Both builds sped up on subsequent trials. The counter data cannot identify the cause. The raw counters include client encoding separately. For example, including sequential encoding lowers the Docker 4,096-row direct rate to 988k rows/s, compared with 856k for buffered.

### Resource and query costs

Medians for the same four-sender capture at 1,024 rows per request. CPU is server time through drain. Peak memory is process footprint on macOS and cgroup peak including cache in Docker. Compare within each host. Written bytes are OS counters that can lag writeback and omit device-level amplification. Stored bytes are logical file sizes after flush. Each query time is based on two warm reads per trial after validating the result.

| Host | Mode | Publications | Ack p95 ms | CPU ms | Peak MiB | Written MiB | Stored MiB | Raw ms | Rollups enabled ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | Previous direct | 32 | 35.95 | 133 | 7.1 | 1.22 | 0.72 | 5.26 | 6.54 |
| macOS | New direct | 17 | 21.65 | 93 | 9.6 | 0.93 | 0.68 | 5.41 | 9.98 |
| macOS | WAL | 1 | 40.80 | 108 | 22.5 | 1.11 | 0.62 | 5.21 | 2.57 |
| macOS | Grouped WAL | 1 | 16.92 | 81 | 23.5 | 1.11 | 0.62 | 5.49 | 2.55 |
| macOS | Buffered | 1 | 4.48 | 59 | 22.3 | 0.62 | 0.62 | 5.47 | 2.75 |
| Docker | Previous direct | 32 | 7.87 | 107 | 32.5 | 1.02 | 0.72 | 6.58 | 8.28 |
| Docker | New direct | 17 | 4.94 | 86 | 27.3 | 0.84 | 0.68 | 6.37 | 10.78 |
| Docker | WAL | 1 | 2.91 | 87 | 34.7 | 1.11 | 0.62 | 6.28 | 3.95 |
| Docker | Grouped WAL | 1 | 2.61 | 84 | 35.0 | 1.11 | 0.62 | 6.20 | 3.73 |
| Docker | Buffered | 1 | 2.03 | 80 | 33.9 | 0.62 | 0.62 | 6.27 | 3.96 |

At 256 rows on macOS, the new direct path reduced publications from 124 to 63, CPU from 410 to 228 ms and reported writes from 3.50 to 1.88 MiB. WAL still wrote less at 1.61 MiB. Small publications repeatedly update the catalog, and partially filled blocks compress less efficiently. Avoiding WAL does not guarantee fewer disk writes.

Concurrent appends can split the same bucket over several summaries. Preserving floating-point results can require rereading raw rows. The planner can fall back to a full raw scan for too many disjoint ranges. This happened in two of the three new direct macOS trials at 256 rows. At 1,024 there was no full fallback, yet rollup-enabled reads on both systems were slower than a raw scan. The benchmark records the plan and verifies the result in both cases. Read-heavy installations should include this cost in their decision.

### One sender

Same units. Three trials per cell for 256 and 1,024, one trial for 4,096.

| Host | Rows/request | Previous direct | New direct | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 15.6 | 17.5 | 26.6 | 804.0 |
| macOS | 1,024 | 59.4 | 67.5 | 100.7 | 1,062.6 |
| macOS | 4,096 | 202.4 | 262.5 | 312.4 | 1,134.1 |
| Docker | 256 | 113.9 | 175.1 | 317.6 | 526.3 |
| Docker | 1,024 | 296.5 | 467.7 | 448.0 | 392.4 |
| Docker | 4,096 | 735.9 | 977.5 | 1,143.1 | 839.7 |

WAL was faster in five of six single-sender comparisons. The exception, Docker at 1,024 rows, was especially noisy. New direct ranged from 24k to 617k rows/s, WAL from 333k to 756k and buffered from 115k to 1,019k. The small median difference there is inconclusive.

With one sender there is no concurrent publication to share. At 256 rows, the direct writer issued roughly 7.2 MiB of writes on macOS and 4.7 MiB in Docker, versus about 1.6 MiB for WAL on each. A single eight-sender cross-check also showed that adding producers does not always help. At 1,024 rows, direct reached 408k rows/s on macOS and 915k in Docker. Grouped WAL reached 347k and 1,088k respectively.

## Synthetic request rows

Four senders with client encoding, HTTP, retries and final flush included. Each small case used 500 requests, for 32,000, 128,000 or 512,000 rows. The 50,000-row control used 4M rows. This schema has no grouped rollups. Each trial checked counts, failures, response times and bytes for twenty samplers. These are **single runs in thousands of rows/s**, useful for checking the direction of changes. Short runs, especially the 80-request control, vary with sync time and backlog retries. Use the [100M-row study](durable-performance.md) for sustained bulk rates.

| Host | Rows/request | Previous direct | New direct | Previous WAL | WAL | Grouped WAL | Previous buffered | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 64 | 8.6 | 16.2 | 7.2 | 7.4 | 13.3 | 402.0 | 390.4 |
| macOS | 256 | 36.6 | 67.3 | 29.3 | 27.5 | 54.8 | 935.6 | 733.3 |
| macOS | 1,024 | 148.0 | 263.5 | 87.6 | 92.9 | 183.8 | 1,444.2 | 1,281.5 |
| macOS | 50,000 | 3,565.8 | 4,108.0 | 2,073.9 | 2,761.8 | 2,983.6 | 4,932.9 | 4,041.2 |
| Docker | 64 | 4.8 | 29.4 | 34.6 | 79.4 | 93.4 | 168.6 | 178.0 |
| Docker | 256 | 176.8 | 357.1 | 336.5 | 326.6 | 311.9 | 662.4 | 737.3 |
| Docker | 1,024 | 1,072.4 | 1,062.0 | 1,445.9 | 1,401.2 | 1,800.4 | 2,456.7 | 2,704.1 |
| Docker | 50,000 | 7,794.6 | 7,448.5 | 7,538.7 | 6,788.7 | 6,844.0 | 7,779.1 | 7,139.6 |

On Docker at 1,024 rows, direct used fewer publications (299 to 148), CPU (277 to 212 ms) and reported writes (7.10 to 5.65 MiB) but throughput was nearly unchanged. The Docker 64-row control had an unusually high 117 ms p95 on the previous direct build. Treat that speedup with particular caution. At 50,000 rows Docker direct wrote 34.87 MiB compared with 72.48 MiB for WAL and 34.47 MiB for buffered, even though their rates were within 10% of each other.

## What changed

* The publisher learns the size of recently overlapping small appends. It can wait up to one millisecond for peers after seeing contention. A lone producer starts immediately. A timed-out group reduces the target. Large arrivals clear it.
* Raw blocks and independent grouped levels can encode concurrently under existing worker limits. Only the publisher writes frames. Publication order, sync requirements and the BTC4 reader remain unchanged.
* Short container blocks reuse one Zstandard compressor across candidate encodings, including for WAL and buffered flushes. The writer still picks by compressed size.

The exploratory trials used a 16,384-row prefix for 256-row requests and the full capture otherwise. On Docker, a single 256-row sender went from 106k to 166k rows/s with compressor reuse, cutting server CPU from 107 to 64 ms. Picking by uncompressed length and compressing once reached 198k but increased storage from 0.42 to 0.47 MiB compared with the control. That shortcut was dropped. With four 1,024-row senders on macOS, waits of 0, 250, 500 and 1,000 µs delivered 122k, 190k, 209k and 213k rows/s. Adding compressor reuse and grouped encoding at 500 µs reached 260k. Parallel file syncing had mixed results and remains optional.

## Verification and reproduction

The workspace suite passed 408 tests with five ignored. The dataset subset passed 28 tests without default features and 30 with parallel sync and both small-direct scheduling options disabled. The v0.4.0 compatibility check passed JSON and BTC2 replay, grouped-to-ordinary WAL recovery and clean rollback.

Across 288 UniFi trials including exploratory runs, all 18,209,864 expected rows were verified after forced server restarts. Each of the 242 durable trials sent an extra untimed burst of one request per sender, up to 4,096 rows each, after the measured flush. The test checked pending counts and every row after restart. Buffered recovery checks cover only flushed rows. Both before and after restart, raw and rollup-enabled queries were checked against independent CSV calculations, including 2,880 groups on the full capture. These tests establish process recovery for the cases exercised. They do not simulate device power loss.

In the JSON, `base` is the initial previous-build sweep and `screen` contains exploratory combinations of gathering (`c` plus microseconds), short-block compression (`bulk` or discarded `quick`), concurrent grouped encoding (`small`) and file sync (`parallel`). The final tables combine `multi` with `recheck-docker`, `solo` with `recheck-solo`, and both `requests` files. The extra eight-sender probes are under `eight`. Round numbering restarts in each file. In the scripts `direct-serial` uses normal serial sync and `direct` explicitly requests parallel sync.

Build the two releases from separate checkouts using `cargo build --release --locked --bin breaktest-db` and `docker build -f tools/Dockerfile.bench -t IMAGE .`. Set `old` and `new` to the native binary paths and `old_image` and `new_image` to the Linux images. Use the benchmark tools from this revision. Set `csv` to the private anonymized CSV described in the [optimization audit](optimization-audit.md) and `lib` to the [compiled fixture](durable-performance.md#how-to-reproduce). Leave writer overrides unset.

```bash
for runtime in native docker; do
  a="$old"; b="$new"
  if [ "$runtime" = docker ]; then a="$old_image"; b="$new_image"; fi
  replay_unifi() {
    python3 tools/bench_unifi_clients.py "$csv" "$b" --runtime "$runtime" \
      --formats zstd --reads 2 --previous-direct "$a" "$@"
  }
  replay_unifi --writers 4 --batches 256 1024 4096 --rounds 3 --modes direct-serial wal buffered grouped
  replay_unifi --writers 1 --batches 256 1024 4096 --rounds 1 --modes direct-serial wal buffered
  replay_unifi --writers 8 --batches 256 1024 4096 --rounds 1 --modes direct-serial grouped
  if [ "$runtime" = docker ]; then
    replay_unifi --writers 4 --batches 256 --rounds 2 --modes direct-serial wal buffered grouped
  fi
  replay_unifi --writers 1 --batches 256 1024 --rounds 2 --modes direct-serial wal buffered
  for size in 64:32000 256:128000 1024:512000 50000:4000000; do
    python3 tools/bench_dataset_writes.py "$lib" "$a" "$b" --runtime "$runtime" \
      --writers 4 --paired --modes direct-serial wal buffered grouped --reads 1 \
      --rounds 1 --formats zstd --batch "${size%:*}" --rows "${size#*:}"
  done
done
```
