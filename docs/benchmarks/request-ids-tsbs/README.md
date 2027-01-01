# Durable request IDs and TSBS CPU-only on dockerserver

## Request ID cost

The [JSON contract](../../dataset-wal.md#retrying-json-appends) protects the last 128 keyed writes per dataset. Neither the binary frame format nor performance-run ingestion accepts this field.

On Linux x86-64, each run used a new private store, four concurrent producers, 1,000 durable batches of 10,000 rows, live queries, a 512 MiB cgroup with no swap and a four-CPU quota. The [fixture](../../../tools/p0/README.md#request-ids) generates the data within the timed interval. The server CPU and memory figures exclude the client. The baseline was the engine at e02895a. All nine loads passed SIGKILL, restart and per-batch verification, with zero observed OOM kills.

| Median of three | Rows/s | Range of rows/s | CPU s | Sampled anonymous + shared peak MiB | Cgroup peak MiB | Allocated KiB after recovery |
|---|---:|---:|---:|---:|---:|---:|
| Before (old) | 803,493 | 626,260–888,791 | 5.94 | 60.4 | 148.9 | 86,492 |
| After, ordinary JSON (std) | 822,628 | 795,902–854,242 | 5.02 | 59.7 | 148.7 | 86,492 |
| After, with IDs (key) | 772,144 | 507,175–846,692 | 5.86 | 64.8 | 150.0 | 86,508 |

The keyed median was 6.1% lower than ordinary JSON on the same build and 3.9% lower than the baseline. Server CPU was 16.7% higher than ordinary JSON. The keyed client also copies the outgoing JSON to insert the ID. The wide ranges on a shared host make small differences inconclusive. An earlier set overlapped image downloads and was excluded. The [reported runs](append/) used old1, std1, key1, key2, old2, std2, std3, key3, old3 in that order. Disk figures use allocated blocks from du. The WAL adds 133 bytes per keyed record before checkpointing.

Linux binary SHA-256 values

- Before `68f959579ac36ec0980f65c911032d6cd4d6b026b46af2b0680b5a4f4abfe802`
- After `6d839d1883304c4d5b5158b445e04067c44ed20ab157cd74fd409d052a81570a`

### Recovery

In the [16 crash rounds](append/tries.log.jsonl), eight racing a flush, four producers attempted 601 batches. The client saw 595 durable acknowledgements. All 601 were found after restart, including six with no reply. Resending all 601 with the same IDs reported duplicates. A further checkpoint, kill and restart verified 6,010,000 rows by per-batch counts and three sums. Every round reconciled its outstanding writes within the 128-key window.

The separate [Rust fault test](../../../src/engine/datasets/wal/grouped/tests.rs) injected a failure before directory sync and modeled both possible outcomes of an interrupted rename. Recovery preserved the acknowledged prefix and retry wrote the next batch exactly once whether the renamed WAL survived or disappeared. This simulated test ran locally. No power was cut and it does not establish hardware flush guarantees.

## TSBS CPU-only comparison

The [custom runner](../../../tools/tsbs/README.md#matched-peer-runs-on-a-private-linux-host) uses the [TSBS](https://github.com/timescale/tsbs) generator and query fillers at e0bac4d8fe42. Seed 123 produced 864,000 rows for 100 hosts over one day, with ten metrics and ten tags per sample. All seven [runs](tsbs/) have matching source and query fingerprints. Every family had one warm-up and five timed samples. The verifier compared every returned result against the simulator. No optional rollups were enabled. The native and InfluxQL rows both use BreakTest DB with the same line protocol ingestion. Neither uses request IDs.

Each database ran separately with four CPUs, 2 GiB and no swap. CPU covers the server cgroup through generation, loading, count checks and query execution including idle time during client verification. Peak cgroup memory includes cache and shared buffers. No OOM kills were observed. Resources consumed by the load generator, adapters and verifier are outside the server cgroup.

The tables use native for BreakTest DB JSON, influxql for BreakTest DB InfluxQL, influx1 for InfluxDB 1.8.10, influx3 for InfluxDB 3 Core and timescale for TimescaleDB 2.32.1 on PostgreSQL 18. ClickHouse, QuestDB and InfluxDB 3 used the [pinned image digests](../../../tools/compare060/images.json).

| Server | Rows/s | CPU s | Cgroup peak MiB |
|---|---:|---:|---:|
| native | 174,028 | 3.87 | 56.2 |
| influxql | 170,217 | 4.07 | 52.5 |
| influx1 | 155,476 | 35.55 | 355.6 |
| influx3 | 186,534 | 24.27 | 951.5 |
| clickhouse | 31,379 | 14.26 | 410.5 |
| questdb | 22,007 | 25.32 | 872.2 |
| timescale | 234,504 | 6.95 | 806.0 |

| Query P50 in ms | native | influxql | influx1 | influx3 | clickhouse | questdb | timescale |
|---|---:|---:|---:|---:|---:|---:|---:|
| single-groupby-1-1-1 | 1.07 | 0.80 | 1.05 | 9.40 | 4.40 | 9.85 | 1.02 |
| single-groupby-1-1-12 | 2.89 | 2.93 | 2.64 | 74.36 | 4.36 | 9.53 | 34.19 |
| single-groupby-1-8-1 | 1.52 | 0.75 | 1.93 | 9.59 | 5.18 | 7.33 | 7.06 |
| single-groupby-5-1-1 | 1.59 | 0.81 | 1.96 | 9.55 | 3.97 | 7.05 | 0.80 |
| single-groupby-5-1-12 | 5.66 | 4.55 | 8.78 | 72.72 | 5.81 | 9.32 | 4.88 |
| single-groupby-5-8-1 | 2.29 | 1.11 | 4.01 | 10.02 | 6.04 | 8.16 | 1.82 |
| cpu-max-all-1 | 4.41 | 2.94 | 2.26 | 47.49 | 5.82 | 7.49 | 7.89 |
| cpu-max-all-8 | 5.59 | 3.46 | 5.09 | 51.19 | 7.99 | 26.13 | 29.36 |
| double-groupby-1 | 3.35 | 4.43 | 27.16 | 127.84 | 21.02 | 41.59 | 79.94 |
| double-groupby-5 | 5.53 | 8.92 | 100.98 | 129.17 | 36.32 | 21.08 | 96.27 |
| double-groupby-all | 8.83 | 13.81 | 194.49 | 152.15 | 80.68 | 23.81 | 113.15 |
| high-cpu-1 | 4.69 | 5.85 | 4.64 | 191.05 | 7.91 | 14.66 | 4.16 |
| high-cpu-all | 39.36 | 209.20 | 753.82 | 552.58 | 170.00 | 145.22 | 94.00 |
| lastpoint | 1.48 | 1.96 | 27.45 | 499.82 | 327.26 | 1.15 | 1.07 |
| groupby-orderby-limit | 4.12 | 2.79 | 168.30 | 261.51 | 15.68 | 31.15 | 115.81 |

### How to interpret this comparison

BreakTest DB used the least server CPU and cgroup memory in this run. Its native path led the three double-grouping families and the all-host raw threshold query. TimescaleDB led ingestion and latest-point retrieval. InfluxDB 1.8 led the single-host all-metric maximum. Small latency differences from five samples should not be used to rank engines.

This is a small, single-client, warm read workload. It is a useful check on comparable answers, with limited evidence for production rankings. It excludes long retention, compaction after the run, larger cardinalities, concurrent readers and mixed writes. Batch conversion, physical schemas, API round trips and durability differ. ClickHouse used synchronous inserts with fsync_after_insert and client JSON encoding. QuestDB used sync mode. TimescaleDB used COPY into an indexed integer-time hypertable. Others ingested pre-generated line protocol. Ack rates do not establish equivalent persistence.

InfluxDB 3 returned 429 on the latest-point window sort and then on a grouped hash join at this memory setting. The final complete rerun uses two timed queries to fetch per-host maximum timestamps and their matching rows. Native BreakTest uses dictionary decoding for threshold reads. The InfluxQL routes page large reads. All results include the client work to reconstruct the requested rows. This is a matched TSBS-derived test with custom adapters, not an official TSBS leaderboard.
