# Telegraf write comparison, 17 December 2026

Buffered writes reduced disk traffic by 90% compared with synchronous WAL writes in this replay. Final storage differed by less than 1%. Both modes built the same rollup levels. The durable catalog also retained retry metadata.

## Results

Medians across three accelerated replays per configuration. Each latency column reports the median of the three run-level percentiles. TimescaleDB compression ran after ingestion, so both TimescaleDB rows share the same acknowledgment times.

| Store | Batch p50 / p95 (ms) | Replay through checkpoint (s) | Written (MiB) | Write operations | Stored (MiB) | CPU chart p50 / p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| BreakTest DB buffered | 0.87 / 1.17 | 0.785 | 1.60 | 35 | 1.39 | 0.51 / 0.77 |
| BreakTest DB durable | 11.79 / 13.26 | 4.847 | 15.75 | 395 | 1.40 | 0.52 / 0.68 |
| TimescaleDB before compression | 4.29 / 5.54 | 1.745 | 46.00 | 976 | 14.54 | 2.94 / 4.27 |
| TimescaleDB including compression | 4.29 / 5.54 | 2.061 | 52.44 | 1180 | 2.66 | 3.17 / 3.94 |

Totals include final flushes or checkpoints. The last row uses the median of each run's combined ingestion and compression cost. TimescaleDB writes varied from 52.0 to 66.6 MiB including compression. WAL file reuse and checkpoint timing can affect these counters.

## Workload and measurement

- Exported one host's typed fields from 13:00 to 14:00 UTC for CPU, memory, network, Docker container CPU and Docker container memory. There were 50,760 rows in 360 ten-second batches. The same points encoded as uncompressed line protocol occupied 24.54 MiB. Relative to that common input, buffered storage was 17.7× smaller, durable storage 17.6× smaller and compressed TimescaleDB storage 9.2× smaller. These ratios include the effect of replacing repeated line protocol keys.
- Used isolated containers on the same host and disk with three CPUs and 2 GiB per database. Prepared request bodies before timing. Each replay used a fresh dataset or schema and a sequential local client.
- Sent one gzip Influx HTTP request per batch to a release build. Forced a synchronous flush after every 30 batches to reproduce five-minute boundaries during accelerated replay. The buffered median flush took 37.5 ms. Batch latency excludes these explicit flush calls. Stored size sums dataset file lengths including one- and five-minute rollups, catalog and profile.
- Used TimescaleDB 2.32.1 on PostgreSQL 18 with fsync and synchronous commits, five CSV COPY operations in one transaction per batch, two-day chunks and time indexes. Issued CHECKPOINT after ingest and again after compressing all five chunks segmented by host and ordered by time. Stored size sums hypertable_size including indexes. This short window does not predict compression for full two-day chunks.
- Measured Linux cgroup v2 io.stat write bytes and operations attributed to each database on the data device. These counters exclude client I/O and may exclude filesystem journal activity. The comparison covers different acknowledgment guarantees. Buffered writes can lose unflushed data on a crash.
- Verified counts for all five measurements. Timed 50 warm client queries per run for five-minute CPU idle averages and sample counts grouped by host and CPU. All 300 result rows matched exactly. BreakTest DB had grouped rollups available. TimescaleDB aggregated the hypertable directly. This measures the configured paths, including client decoding, without a TimescaleDB continuous aggregate.
