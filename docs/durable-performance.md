# Durable writes on metric-tags

Measured 26 December 2026 on an Apple M4 Pro. [Per-trial counters](durable-results.json) cover both replay clients, the anonymized UniFi capture and isolated file publications. See the [writer options and rollback procedure](dataset-wal.md).

See the [follow-up on small direct commits](small-direct.md) for updated measurements at 256 to 4,096 rows per request.

## Which settings to use

* **Continuous bulk imports with a low I/O budget** — enable durable writes and `BREAKTEST_DB_DIRECT_COMMIT=1`. Try eight concurrent producers with 50,000-row compressed column batches. Adjust concurrency to the available memory and observe retries. Leave sync serial for this workload. With eight writers, serial direct reached 9.19M rows/s on macOS and 10.53M on Linux. It used less CPU time and peak memory than parallel sync in these single sustained trials. The direct path already supported sharing commits. Increasing concurrency produced a larger gain than changing the sync implementation.
* **Smaller overlapping appends on a high-latency filesystem** — use durable writes with `BREAKTEST_DB_WAL_GROUP=1` and direct commits off. Four senders more than doubled the native UniFi rate at 4,096 rows per request. Grouping still writes the data twice. For an import, try 16,384 rows per batch first.
* **Single producer or fast storage** — the default writer publishes immediately and can combine already waiting writes. Set `BREAKTEST_DB_WAL_GROUP=0` to force individual files. The historical “WAL” measurements below used individual files. “Grouped WAL” used the opt-in gather window. The dataset durability setting and effective runtime overrides are unchanged.

Do not downgrade with pending grouped records. Stop producers, recover and flush with a group-aware build first. A successful durable response still requires publication and the same sync barriers. Forced server kills test process recovery. They cannot establish how a VM, controller or drive behaves during power loss.

## Why the December result changed

The December 19 comparison was real. Compressed WAL reached 8.223M rows/s through drain and buffered reached 8.188M. WAL still cost 26.21 vs 24.34 server CPU seconds and 1,807 vs 858 MiB of block writes. Similar throughput can conceal very different resource costs.

At 8.2M rows/s the server receives a 50,000-row batch every **6.1 ms** on average. Ordinary WAL serializes file creation, sync, rename and directory sync for each batch. When that work fits between arrivals, the client, transport or downstream work can set the pace. When it takes longer, producers queue. Buffered acknowledgements skip those barriers, while background publication and the final flush still cost time.

A standalone test timed the same file operations in a fresh directory, with 160 samples per size and rotating 496 KiB, 992 KiB and 1,984 KiB writes. Payloads were generated outside the timer. The table shows the first pass in milliseconds.

| Filesystem | One batch median | File sync median | Directory sync median | One batch p95 | Four batches in one file median |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native APFS | 9.44 | 4.54 | 4.51 | 15.42 | 11.31 |
| Docker Linux volume | 2.86 | 1.21 | 1.12 | 13.79 | 3.40 |

A second pass later on the same host measured a median of 8.61 ms on APFS and 0.63 ms on Docker, with p95 values of 9.90 and 0.81 ms. These are isolated timings. Phase medians do not add up to a total median. On the very same pre-change Docker image, one pair delivered 6.66M WAL vs 9.22M buffered and the next delivered 8.35M vs 8.34M. The rebuilt December source also showed a gap today, 6.57M vs 8.65M. The measurements support a variable bottleneck. They cannot isolate the historical host load, VM cache state, exact build or disk latency. Free space on the shared host changed during the tests. The first baseline pair also ran near other build and test activity. A single pair is weak evidence of a regression or gain.

In one final paired replay on the rebuilt release, the Docker probe measured 0.56 ms immediately before and 0.58 ms immediately after the pair, with p95 below 0.76 ms each time. **WAL reached 8.26M rows/s and buffered reached 7.99M** through drain. The buffered trial retried 57 batches. This reproduces the earlier near-parity under fast sync conditions. The difference falls within observed variation. WAL still wrote 1,813 MiB vs 862 MiB.

## Replaying the original Linux workload

Linux ARM64 on Docker Desktop with Engine 29.10.1, four CPUs, 4 GiB, swap disabled, disposable Linux volumes, loopback and an external client. The previous image digest was unavailable. The reconstruction uses the package and WAL driver archived at `04e8f44`, with release builds on Rust 1.100.1 Bookworm. The snapshot includes later direct-commit work. The native tests used Rust 1.98.1 on macOS. The generator matches the archived C++ source apart from a comment.

The original driver uses 100M request rows, four producers, compressed BTC2, 50k batches, a live dashboard approximately every 250 ms, database flush and filesystem sync. Medians of three trials per candidate mode follow. Rates include encoding, transport, retry backoff and drain. CPU and block writes cover ingestion through drain. RAM is sampled anonymous plus shared memory. The query column is the median of the three per-run dashboard p95 values.

| Mode | M rows/s | Range | CPU seconds | RAM MiB | Written MiB | Stored MiB | Dashboard p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffered | 8.05 | 8.02–8.71 | 20.04 | 149 | 862 | 856.2 | 3.26 |
| WAL | 6.55 | 5.32–8.87 | 21.99 | 179 | 1,813 | 856.1 | 24.32 |
| Grouped WAL | 7.09 | 6.73–8.43 | 20.75 | 184 | 1,810 | 856.0 | 3.25 |
| Direct, parallel | 7.51 | 7.06–7.96 | 20.12 | 115 | 876 | 857.8 | 1.50 |

Direct reached 93% of buffered throughput and reduced measured writes by 52% relative to WAL. Flushed storage rose 0.19% relative to buffered. The pre-change direct control reached 7.58M in one trial. The direct path deserves credit for the I/O savings. The new parallel sync option alone showed no consistent improvement.

The initial 19 trials passed 959 live probes. Including three final verification trials all 1,111 probes matched. Both initial pre-change runs also ran the full post-load suite. Further comparisons kept the live probes and omitted the extra post-load scans. The raw counters distinguish the archived source (`snapshot`), pre-change metric-tags (`baseline`, `91a639c`), timed variants (`candidate`, engine changes in `80071a1` and `5454f4e`) and final verification (`final`, `5848d91`). Direct in the candidate measurements selects parallel syncing unless labeled direct-serial. The final build requires explicit opt-in for this variant. The separate final-build verification used the committed replay wrapper. Its direct parallel run delivered 6.79M rows/s through drain. The serial 100M tests with eight producers used the final build.

## Batching and concurrency

The second driver omits live reads and filesystem-wide sync. It includes client encoding, connection setup per batch, retries and explicit dataset flush, then verifies each sampler. Compare rates within the same driver. Short runs are medians of three 4M-row tests with rotating order, in millions of rows per second.

| Host and writers | Buffered | WAL | Grouped WAL | Direct, parallel |
| --- | ---: | ---: | ---: | ---: |
| macOS ×4 | 5.62 | 3.37 | 4.47 | 3.84 |
| macOS ×8 | 9.46 | 3.72 | 5.69 | 8.06 |
| Docker ×4 | 7.74 | 7.72 | 7.13 | 7.10 |
| Docker ×8 | 12.16 | 11.60 | 11.18 | 11.15 |

The pre-change four-producer rates for buffered, WAL and direct were 7.12, 2.94 and 4.47 on macOS and 7.73, 7.79 and 6.95 in Docker. Even the unchanged native buffered control varied substantially. Native serial sync reached 4.20M on the candidate. A 0, 250 and 2,000 µs budget to wait for another encoder produced 4.65M, 3.84M and 3.67M with parallel sync. These short trials do not justify a longer wait. The original 250 µs budget remains.

### 100M rows without the dashboard

One trial per case. RAM is Darwin lifetime peak footprint or Linux cgroup peak **including page cache**. Disk counters measure attributed writes. They cannot establish physical SSD wear. The grouped scan is one warm full-range scan after a validation pass.

| Host | Writers | Mode | M rows/s | Server CPU s | RAM MiB | Written MiB | Append p95 ms | Retries | Scan s |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 4 | Buffered | 10.45 | 17.54 | 162 | 863 | 6.0 | 274 | 2.22 |
| macOS | 4 | WAL | 3.50 | 19.81 | 163 | 1817 | 61.6 | 10 | 2.27 |
| macOS | 4 | Grouped WAL | 4.85 | 19.50 | 191 | 1814 | 36.9 | 109 | 2.26 |
| macOS | 4 | Direct, parallel | 4.80 | 18.34 | 118 | 888 | 33.7 | 0 | 2.22 |
| macOS | 8 | Buffered | 10.76 | 19.58 | 215 | 863 | 87.2 | 5696 | 2.26 |
| macOS | 8 | Direct, serial | 9.19 | 17.61 | 179 | 873 | 35.3 | 0 | 2.23 |
| macOS | 8 | Direct, parallel | 9.35 | 17.86 | 195 | 874 | 35.3 | 0 | 2.27 |
| Docker | 8 | Buffered | 12.63 | 22.68 | 1118 | 861 | 20.7 | 48 | 2.34 |
| Docker | 8 | Direct, serial | 10.53 | 21.13 | 1067 | 874 | 20.2 | 0 | 2.25 |
| Docker | 8 | Direct, parallel | 10.49 | 22.82 | 1112 | 873 | 35.7 | 7 | 2.81 |

The four-writer native grouped path improved throughput by 39% over ordinary WAL. Raising concurrency from four to eight nearly doubled native direct throughput. It also raised peak footprint from 118 to 195 MiB. On eight producers, buffered native writes incurred 5,696 backlog retries over 2,000 batches while direct incurred zero. Append p95 includes those retries and skips encoding. The single Docker warm scan was slower on parallel direct than buffered. Shorter repeated queries did not show a consistent penalty. Check query cost again before making a deployment decision.

## Real UniFi replay

The same private 24-hour `usw_ports` export supplied 63,250 rows, including nullable PoE readings and counters. Each trial used one copy, declared tags and grouped rollups. No benchmark traffic was sent to the source device. Four persistent loopback clients shared pre-encoded compressed batches including the last partial batch. Rates below are medians of three trials including explicit flush, in thousands of rows/s.

| Host | Batch | Buffered | WAL | Grouped WAL | Direct, parallel |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 4,096 | 1,096 | 328 | 686 | 376 |
| macOS | 16,384 | 1,232 | 703 | 1,006 | 941 |
| Docker | 4,096 | 1,456 | 1,244 | 1,278 | 1,072 |
| Docker | 16,384 | 1,381 | 1,235 | 1,341 | 1,297 |

At 4,096 rows and four senders on macOS, grouping reduced median server CPU from 69 to 58 ms and per-trial p95 acknowledgement time from 44 to 16 ms. Peak footprint stayed near 24 MiB. One sender reached 308k ordinary vs 316k grouped. On Docker, the single-sender rates were 1,140k and 1,145k. At 16,384 rows the Docker direct path wrote 0.63 MiB vs 0.99 MiB for grouped WAL, using 43 vs 37 MiB peak including cache. With client encoding included sequentially, those rates were 843k and 856k, respectively.

Each run verified every row and checked raw aggregation and rollups, including 2,880 groups. After the measured flush each durable run sent another burst of up to four 4,096-row writes, killed the disposable server and checked every acknowledged row after restart. Buffered recovery checks cover flushed rows only. The 4,096-row four-sender crash bursts typically produced one grouped file for four acknowledgements. Actual file counts, row counts, query times and client costs are in the results file.

## Verification

The default workspace test run passed 401 tests with five ignored. The no-default-features library passed 208 with three ignored. Separate runs passed the 27 dataset tests under each direct sync setting and all 12 Influx WAL tests with grouping enabled. Tests include interrupted publication, byte-identical interleaved shard output, failed staging and shard sync, group corruption and truncation, full queues, duplicate retries, a panicking leader, concurrent flushes, and mixed-format recovery. The compatibility check replayed old JSON, BTC2 and an independently assembled grouped fixture. A group-aware server with grouping disabled recovered and flushed the group before a clean v0.4.0 rollback. Across 84 UniFi trials, 6,173,160 rows including the repeated test data and crash bursts were verified on restart.

## How to reproduce

Use the [dataset durability guide](dataset-wal.md) for mode selection and downgrade requirements. Set `old` to a release binary built from `91a639c`, `old_image` to its Linux equivalent and `csv` to the private anonymized CSV described in the [optimization audit](optimization-audit.md). Python 3.14 or the zstandard module is needed for UniFi. Run benchmarks sequentially and use disposable databases. The Dockerfile is for testing only.

```bash
cargo build --release --locked --bin breaktest-db
new="$PWD/target/release/breaktest-db"
docker build -f tools/Dockerfile.bench -t bt-bench:new .
work=$(mktemp -d)
lib="$work/fixture.so"
c++ -std=c++17 -O3 -DBT_COLUMNS_ZSTD -fPIC -shared tools/request_fixture.cpp -lzstd -o "$lib"
rustc -O tools/bench_sync.rs -o "$work/sync-test"
"$work/sync-test"
docker run --rm --cpus=4 --memory=4g --memory-swap=4g \
  --mount type=volume,destination=/db -v "$PWD/tools:/src:ro" \
  rust:1.100.1-bookworm sh -ec 'rustc -O /src/bench_sync.rs -o /tmp/probe; /tmp/probe --dir /db'
for runtime in native docker; do
  a="$old"; b="$new"
  if [ "$runtime" = docker ]; then a="$old_image"; b=bt-bench:new; fi
  python3 tools/bench_dataset_writes.py "$lib" "$a" "$b" --runtime "$runtime" \
    --paired --formats zstd --modes buffered wal grouped direct --reads 1
  python3 tools/bench_dataset_writes.py "$lib" "$a" "$b" --runtime "$runtime" \
    --writers 8 --rows 100000000 --rounds 1 --reads 1 --formats zstd --modes buffered direct direct-serial
  python3 tools/bench_unifi_clients.py "$csv" "$b" --runtime "$runtime" \
    --batches 4096 --writers 1 4 --modes buffered wal grouped direct --reads 2
  python3 tools/bench_unifi_clients.py "$csv" "$b" --runtime "$runtime" \
    --batches 16384 --writers 4 --modes buffered wal grouped direct --reads 2
done
```

On macOS add `-I"$(brew --prefix zstd)/include" -L"$(brew --prefix zstd)/lib"` if necessary. To measure gather delays, use `--modes direct --gather-us 0` or `2000`. To reproduce the separate 100M tests with live dashboard probes, extract the trusted archive from the original history. This part uses Python 3.13, NumPy 2.5.5 and psycopg with binary dependencies 3.3.2.

```bash
git show 04e8f44:docs/benchmarks/transport-100m/replay.zip > "$work/replay.zip"
unzip -q "$work/replay.zip" -d "$work"
git show 04e8f44:docs/benchmarks/transport-100m/wal/bench.py > "$work/package/bench.py"
for mode in buffered wal grouped direct; do
  python3 tools/bench_wal_replay.py "$work/package" "$lib" bt-bench:new "$mode"
done
```

Use `--full-reads` for the extra post-load query suite. The main measurement ends before that suite. The lightweight driver validates raw counts, failure totals, response times and bytes for each sampler. The original driver also generates a separate 2M-row summary stream after the raw phase. The rates above count raw rows only.
