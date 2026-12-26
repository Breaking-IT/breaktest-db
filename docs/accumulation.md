# Incremental grouped rollups during direct ingestion

**Keep accumulation opt-in.** For a durable writer that already consolidates grouped summaries, this is a good starting point when series recur and flush time or memory is the constraint. Single senders generally do better with WAL. For load tests with replayable input, see the [performance and recovery settings](performance-settings.md). These throughput measurements apply to generic datasets. Native run ingestion uses separate checkpoints.

## How to read the measurements

Rates are **thousands of rows per second through the explicit flush**. Each UniFi cell is the median of three trials. The driver reverses case order in the second round and starts a fresh server and store for each trial. Short runs include filesystem and scheduling noise. Small differences should be treated as inconclusive.

* **Previous** uses serial direct commits from `546cd6a`, with eager summaries.
* **Current** uses `90a7b3a` with incremental catalogs and consolidated rollups enabled. This is the [previous experiment](incremental-direct.md), with both features on.
* **Accumulated** (`0f77a69`) uses the same switches plus `BREAKTEST_DB_DIRECT_ACCUMULATE=1`. Its writer updates groups during ingestion and compresses the finished states at flush. See [settings and recovery](dataset-wal.md#incremental-catalogs-and-grouped-rollup-consolidation).
* **WAL** and **buffered** use the new binary with direct commits disabled. WAL protects acknowledged appends. Buffered writes can lose acknowledged rows before flush.

The source is a private anonymized 24-hour export of 63,250 `usw_ports` rows. No benchmark traffic went to the source. It contains nullable PoE readings and traffic counters, with declared device, port and PoE mode tags. The five-minute and hourly resolutions cover 6,336 and 550 distinct groups respectively. Each sender reuses a loopback HTTP connection. Timed rates exclude preparing compressed BTC2 batches. [Trial counters](accumulation-results.json) include pre-encoding time and rates that include it.

Both environments ran on an Apple M4 Pro with native macOS APFS and ARM64 Linux in Docker Desktop, sequentially. Native Rust was 1.98.1 and the Linux image used Rust 1.100.1 on Bookworm. Docker used four CPUs, 4 GiB RAM, swap disabled, disposable Linux volumes and a macOS client. The two environments have different sync costs. A Docker volume in a VM cannot establish power-loss behavior on bare metal.

## Four senders

| Host | Rows/request | Previous | Current | Accumulated | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 58.1 | 58.6 | 59.8 | 26.1 | 1,007.0 |
| macOS | 1,024 | 237.5 | 215.5 | 225.6 | 103.6 | 1,225.7 |
| macOS | 4,096 | 685.8 | 508.9 | 567.4 | 354.0 | 1,189.0 |
| Docker | 256 | 365.5 | 339.5 | 287.7 | 271.0 | 809.5 |
| Docker | 1,024 | 816.6 | 589.7 | 711.0 | 665.1 | 1,155.9 |
| Docker | 4,096 | 1,369.6 | 981.1 | 1,254.9 | 973.7 | 1,232.2 |

At 1,024 and 4,096 rows, accumulation improved the rate through flush by 4.7% and 11.5% on macOS, and 20.6% and 27.9% in Docker compared with current consolidation. Previous eager direct commits were still faster at both sizes on both hosts. At 256 rows in Docker, the accumulated median was 15.3% lower. Those trials were variable. Current ranged from 226k to 380k rows/s and accumulated from 273k to 440k. All six made 63 publications.

### Where the time and memory went

Ack is throughput before flush in thousands of rows/s. P95 measures individual requests. CPU is server time through flush. Peak memory is the macOS process footprint or Linux cgroup peak including file cache. Written is the change in OS write counters, which can include metadata or miss later writeback. Store is final file size. Compare counters within a host. Medians are calculated independently.

| Host | Batch | Path | Ack | Flush ms | P95 ms | CPU ms | Peak MiB | Written MiB | Store MiB |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | Current | 60.4 | 32.01 | 20.53 | 232.1 | 17.8 | 1.60 | 0.69 |
| macOS | 256 | Accumulated | 61.1 | 23.05 | 20.20 | 184.0 | 13.1 | 1.57 | 0.69 |
| macOS | 1,024 | Previous | 237.7 | 0.27 | 20.51 | 83.8 | 9.7 | 0.93 | 0.68 |
| macOS | 1,024 | Current | 238.0 | 27.79 | 17.54 | 75.5 | 18.9 | 0.86 | 0.62 |
| macOS | 1,024 | Accumulated | 242.4 | 17.34 | 18.52 | 68.9 | 14.3 | 0.86 | 0.62 |
| macOS | 1,024 | WAL | 111.9 | 45.22 | 45.48 | 104.8 | 23.6 | 1.11 | 0.62 |
| macOS | 1,024 | Buffered | 6,916.4 | 42.55 | 4.57 | 55.5 | 23.4 | 0.62 | 0.62 |
| macOS | 4,096 | Current | 691.1 | 28.50 | 38.05 | 58.7 | 20.8 | 0.69 | 0.62 |
| macOS | 4,096 | Accumulated | 673.3 | 17.42 | 40.95 | 48.4 | 19.5 | 0.69 | 0.62 |
| Docker | 256 | Current | 379.3 | 19.55 | 3.78 | 139.7 | 53.4 | 1.18 | 0.69 |
| Docker | 256 | Accumulated | 298.6 | 7.99 | 4.96 | 132.9 | 31.1 | 1.19 | 0.69 |
| Docker | 1,024 | Previous | 824.5 | 0.87 | 5.19 | 89.8 | 30.1 | 0.84 | 0.68 |
| Docker | 1,024 | Current | 775.8 | 22.44 | 8.36 | 89.6 | 42.4 | 0.75 | 0.62 |
| Docker | 1,024 | Accumulated | 775.7 | 7.42 | 8.69 | 76.9 | 28.8 | 0.76 | 0.62 |
| Docker | 1,024 | WAL | 1,163.2 | 41.01 | 4.36 | 91.1 | 33.3 | 1.11 | 0.62 |
| Docker | 1,024 | Buffered | 4,847.0 | 42.15 | 2.52 | 87.5 | 32.4 | 0.62 | 0.62 |
| Docker | 4,096 | Current | 1,498.3 | 23.30 | 17.98 | 81.2 | 45.8 | 0.66 | 0.62 |
| Docker | 4,096 | Accumulated | 1,501.0 | 7.79 | 15.55 | 69.8 | 30.2 | 0.66 | 0.62 |

The largest repeatable benefit was a shorter flush. At 1,024 rows in Docker, acknowledgement rates differed by just 0.1k rows/s. Median flush fell from 22.44 to 7.42 ms. Accumulation lowered peak memory by 6–26% on macOS and 32–42% in Docker across these four-sender cases. Server CPU fell in all six comparisons. Median store size changed by at most 1.3% and write traffic by about 2% or less. This is a comparison with current consolidation. Eager direct commits can still use substantially less memory on macOS.

### Tagged reads

After flush, the query filters one device, groups by port and five-minute interval, and returns counts, average PoE power and sums of both traffic counters. Each trial times two repeated requests per plan after validation. The table shows milliseconds with rollups allowed, plus a forced raw scan on the accumulated build.

| Host | Batch | Previous | Current | Accumulated | WAL | Buffered | Forced raw |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 16.53 | 3.09 | 3.15 | 2.96 | 2.97 | 6.35 |
| macOS | 1,024 | 9.87 | 2.99 | 2.95 | 3.04 | 2.98 | 5.77 |
| macOS | 4,096 | 4.49 | 2.90 | 3.01 | 2.85 | 4.38 | 5.78 |
| Docker | 256 | 8.85 | 4.70 | 3.96 | 4.07 | 3.97 | 6.52 |
| Docker | 1,024 | 11.13 | 4.16 | 4.04 | 4.10 | 4.09 | 6.43 |
| Docker | 4,096 | 9.18 | 3.94 | 4.39 | 5.08 | 4.06 | 7.15 |

All accumulated trials in this table read a single summary block and replayed zero raw buckets. The primary query improvement over eager commits comes from consolidation. Ingestion-time accumulation preserves that behavior.

## One sender

| Host | Rows/request | Previous | Current | Accumulated | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 16.1 | 16.5 | 16.5 | 24.4 | 839.6 |
| macOS | 1,024 | 60.5 | 64.2 | 60.6 | 94.4 | 1,057.1 |
| macOS | 4,096 | 248.6 | 206.0 | 217.6 | 320.0 | 1,076.0 |
| Docker | 256 | 140.8 | 184.3 | 179.9 | 294.4 | 493.4 |
| Docker | 1,024 | 520.4 | 454.2 | 389.6 | 650.0 | 964.7 |
| Docker | 4,096 | 1,094.1 | 812.8 | 936.5 | 1,078.5 | 1,232.9 |

WAL was faster than accumulated direct commits for every single-sender combination. There is little opportunity to amortize a direct publication across concurrent requests.

## Repeated flushes and populated stores

The first comparison shifts the same capture across four adjacent days for 253,000 rows, forcing multiple bounded reductions. There are four senders. Post-flush queries cover the first day.

| Host | Rows/request | Previous | Current | Accumulated | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 1,024 | 225.5 | 211.1 | 211.8 | 97.2 | 1,563.8 |
| Docker | 1,024 | 918.8 | 713.8 | 803.1 | 1,234.9 | 1,579.9 |

The second seeds 24 previous monthly partitions with 1,024 shifted rows each outside the timer. Four senders append the original day.

| Host | Rows/request | Previous | Current | Accumulated | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 56.1 | 52.5 | 53.5 | 23.7 | 878.1 |
| Docker | 256 | 346.8 | 360.9 | 373.0 | 154.6 | 797.0 |

On the repeated replay, peak memory fell from 22.4 to 17.4 MiB on macOS and from 75.0 to 43.9 MiB in Docker. CPU dropped by 18% and 14% respectively. The longer replay can split a bucket across two summaries, requiring raw replay to preserve exact sums. In Docker the median read rose from 4.54 to 5.85 ms. The accumulated run used two summary blocks for the queried day and replayed one bucket. The monthly seed produced only a small change in throughput versus current consolidation.

## Synthetic grouped telemetry

To vary cardinality independently of the capture, the driver interleaves series across a five-minute window of 65,536 samples. Each device has 64 ports. Data includes nulls, counters above 2⁵³ and exactly representable power values. Four senders use 4,096 rows per request. Two windows give 131,072 rows per trial, with three rounds. The longer run uses 16 windows and one round. This tests 1,048,576 rows per path. Every trial checks raw rows, a filtered query for the first device against a Python reference, and recovery after a forced restart. The last two columns are peak MiB.

| Host | Rows | Series | Previous | Current | Accumulated | WAL | Buffered | Current peak | Accumulated peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 131,072 | 64 | 825.1 | 673.0 | 753.2 | 381.3 | 1,877.9 | 19.4 | 15.8 |
| macOS | 131,072 | 4,096 | 620.0 | 591.3 | 616.8 | 374.5 | 1,215.6 | 34.9 | 36.6 |
| macOS | 131,072 | 16,384 | 322.8 | 350.4 | 375.3 | 227.0 | 386.0 | 44.9 | 49.0 |
| macOS | 1,048,576 | 64 | 910.0 | 840.9 | 894.1 | 442.8 | 2,882.2 | 26.3 | 18.7 |
| Docker | 131,072 | 64 | 2,381.3 | 1,963.3 | 2,306.7 | 2,245.8 | 2,716.7 | 49.3 | 24.3 |
| Docker | 131,072 | 4,096 | 811.0 | 1,193.3 | 1,270.8 | 1,211.7 | 1,419.7 | 59.8 | 54.9 |
| Docker | 131,072 | 16,384 | 365.9 | 565.9 | 581.0 | 356.4 | 337.3 | 80.7 | 78.9 |
| Docker | 1,048,576 | 64 | 2,229.3 | 2,137.9 | 2,536.1 | 3,081.5 | 3,205.8 | 68.8 | 31.2 |

For 64 recurring series the three-round median rose 12% on macOS and 17% in Docker compared with current consolidation. With 4,096 series the gains narrowed to 4% and 6%. At 16,384 series, the state exceeds the cache limits and the writer falls back to chunk consolidation. Any apparent advantage there includes publication grouping and timing variation. macOS used more memory at both higher cardinalities. The Linux million-row trial reduced peak memory from 68.8 to 31.2 MiB versus current and wrote 1.26 MiB compared with WAL’s 6.62 MiB. WAL was faster in that trial.

These repeated windows can split a floating-point group across publications. On the million-row run, the selected device query took 7.48 ms on macOS and 8.42 ms in Docker with accumulation, compared with 0.48 and 1.46 ms with WAL. The direct plan read two summary blocks and replayed raw data. The WAL plan used one summary block for that query. Check the actual query plan when groups cross consolidation boundaries.

## Synthetic control

Four senders write 128,000, 512,000 or 4,000,000 generated request rows. This schema has no grouped rollups. It controls for unrelated changes and cannot measure the accumulator's speed. Each case runs three times, including encoding, retries and final flush. The driver verifies counts, failures, response times and bytes for twenty samplers.

| Host | Rows/request | Previous | Current | Accumulated | WAL | Buffered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 256 | 68.8 | 59.9 | 59.2 | 25.1 | 1,282.7 |
| macOS | 1,024 | 250.3 | 191.0 | 214.3 | 108.7 | 4,172.3 |
| macOS | 50,000 | 4,728.9 | 4,693.3 | 4,355.2 | 3,655.6 | 7,935.9 |
| Docker | 256 | 360.5 | 309.2 | 412.6 | 397.0 | 760.7 |
| Docker | 1,024 | 1,031.2 | 1,223.0 | 992.8 | 1,517.5 | 2,489.9 |
| Docker | 50,000 | 6,575.2 | 6,862.9 | 6,789.5 | 7,457.9 | 7,253.9 |

The synthetic control had substantial scheduling and publication-count variation. The first round ran with the real capture tests and two repeat rounds followed the cardinality sweep. For example, the macOS accumulated binary ranged from 1.35M to more than 4M rows/s for 50,000-row requests, which exceed the eligibility threshold. The [bulk benchmark](durable-performance.md) is a better throughput reference for sustained imports.

## Correctness and recovery

The 240 UniFi replays compared all rows and 2,880 query groups before and after a forced process restart, checking 22,377,780 expected rows across the reopened stores. The 192 durable trials added one untimed request per sender after the measured flush, then killed the process. Direct commits had no pending WAL files. WAL recovery included the entire burst. The buffered check covered flushed data only.

Additional checks reopened unfinished full and incremental catalogs across the current and accumulated builds in both directions. After a clean flush both older direct builds read the new UniFi summary blocks without raw replay. Legacy-compatible data passed JSON and BTC2 replay and downgrade checks with v0.4.0. Tests also cover late arrivals, cancellation-sensitive sums, nullable dimensions, period changes, retry after failed catalog staging and overflow at 9,000 distinct dimension values.

The [counter file](accumulation-results.json) contains 430 final trials. The 240 capture trials use the prefixes `one`, `four`, `repeat` and `history`. The 100 generated telemetry trials use `s64`, `s4096`, `s16384` and `million`. The 90 ungrouped request controls use `fixture`. The prototype with a single raw compression lane was superseded and excluded from these comparisons.

## Reproduction

Build the three revisions in separate checkouts using the [release and fixture instructions](durable-performance.md#how-to-reproduce). Use the updated drivers. Set the six binary and local image variables for the three builds, `csv` to the private capture, and `lib` to the compiled request fixture. Leave other process overrides unset.

```bash
for runtime in native docker; do
  a=$previous b=$current c=$candidate
  if [ "$runtime" = docker ]; then
    a=$previous_image b=$current_image c=$candidate_image
  fi
  compare_unifi() {
    python3 tools/bench_unifi_clients.py "$csv" "$c" --build candidate \
      --runtime "$runtime" --previous-direct "$a" --current-direct "$b" \
      --delta 1 --rollups 1 --accumulate 1 --rounds 3 --reads 2 \
      --formats zstd --modes direct-serial wal buffered "$@"
  }
  compare_unifi --writers 4 --batches 256 1024 4096
  compare_unifi --writers 1 --batches 256 1024 4096
  compare_unifi --writers 4 --batches 1024 --copies 4
  compare_unifi --writers 4 --batches 256 --history-months 24
  compare_synthetic() {
    python3 tools/bench_unifi_clients.py "$c" --runtime "$runtime" \
      --previous-direct "$a" --current-direct "$b" --writers 4 --batches 4096 \
      --delta 1 --rollups 1 --accumulate 1 --reads 2 --formats zstd \
      --modes direct-serial wal buffered "$@"
  }
  for n in 64 4096 16384; do
    compare_synthetic --synthetic-series "$n" --copies 2 --rounds 3
  done
  compare_synthetic --synthetic-series 64 --copies 16 --rounds 1
  for size in 256:128000 1024:512000 50000:4000000; do
    for rounds in 1 2; do
      python3 tools/bench_dataset_writes.py "$lib" "$a" "$c" --runtime "$runtime" \
      --paired --current-direct "$b" --writers 4 --rounds "$rounds" --reads 1 \
      --delta 1 --rollups 1 --accumulate 1 --modes direct-serial wal buffered \
      --formats zstd --batch "${size%:*}" --rows "${size#*:}"
    done
  done
done
```
