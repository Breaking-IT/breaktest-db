# TSBS CPU workload at 1,000 and 10,000 hosts

[Measurements by query and server](measurements.md) · [Raw JSONL](logs/) · [Reproduction steps](../../../tools/tsbs/README.md) · [Earlier 100-host comparison](../request-ids-tsbs/)

This is a replay of the TSBS CPU-only simulator and its 15 query families using our own adapters on dockerserver. Each scale represents one day at 10-second intervals with ten CPU fields and ten tags per sample. The 10,000-host fixture contains 86.4 million rows and 864 million field values. Results apply to this workload and these client protocols.

## Why InfluxDB looks faster

| 12-hour maximum for one host, median ms | 100 hosts | 1,000 hosts | 10,000 hosts |
|---|---:|---:|---:|
| BreakTest native JSON | 2.89 | 23.39 | 859.15 |
| InfluxDB 1.8 | 2.64 | 3.24 | 4.13 |
| InfluxDB 3 | 74.36 | 39.40 | 51.85 |

The initial InfluxDB 1.8 run took 4.57 ms for this query before running out of memory later. The complete comparison uses the adjusted run. The older 100-host test had five samples, different paging and different InfluxDB 3 settings and timestamp expressions. Host selection varies with scale. A 12-hour interval still has 4,320 observations per selected host.

InfluxDB 1.8 was already fast for this lookup. InfluxDB 3 used the same image throughout. Its original settings hit the 2 GiB limit in the 1,000-host grouped queries. We disabled file caching, used two DataFusion threads, set 60 WAL files per snapshot and assigned 35% to the execution pool at both larger scales. The WAL flush interval remained 10 ms.

A separate control reloaded the same 1,000-host data once per configuration. Within each load we alternated which filter ran first, with one warm-up pair and ten measured pairs per family. With timestamp bounds, the median 12-hour query went from 93.06 to 40.96 ms and sampled anonymous plus shared memory from 1,909 to 262 MiB. The adjusted server took 41.24 ms with a cast on the time column. The SQL change alone explains little here. The adjusted load also ran slower in the control (150k vs 174k rows/s). Single loads cannot distinguish run variability or isolate each setting.

BreakTest's much larger slowdown merits profiling. The fixture interleaves hosts by timestamp. The [small dictionary summary](../../../src/engine/codec/adaptive/project.rs#L1238) stops at four distinct values or 96 bytes. Blocks containing many hosts cannot use this check to skip a hostname lookup. Measure decoded rows, bytes and cache misses before deciding on an index. Also investigate the [InfluxQL snapshot check](../../../src/engine/datasets/influx_read.rs#L140) above ten million rows.

## Failures and alternate queries

- BreakTest native verified every family at both scales. The InfluxQL gateway returned HTTP 400 on all three grouped means, latest per host and the last five buckets at 10,000 hosts. Its all-host threshold query took 168.4 seconds across 2,160 calls per sample. Native took 4.33 seconds across 432 calls. Both query the same raw store, native first.
- ClickHouse exceeded its memory limit at 10,000 hosts for latest per host using a descending sort and LIMIT 1 BY. A separate grouped argMax replay on the reopened stores verified at both scales, taking 980 ms and 10.37 seconds. See [1,000](logs/max1.jsonl) and [10,000](logs/max10.jsonl). This alternate is excluded from the main tables.
- [InfluxDB 3 original settings](logs/default-core1.jsonl) ran out of memory at 1,000 hosts. The paired control tests only three small-result families.
- InfluxDB 1.8 at 10,000 hosts ran out of memory on [five-field grouped means](logs/default-i10.jsonl), then during [all-host threshold retrieval](logs/grouped-i10.jsonl) after paging wide groups. Docker reported exit 137 and OOM on both. Partial logs end when the cgroup disappeared. The adjusted run sets GOGC=50 and GOMAXPROCS=4 and partitions the two wide grouped averages, latest per host and each all-host threshold page by ten disjoint hostname suffixes. No aggregate spans two partitions.
- An earlier disk guard stopped an InfluxDB 1.8 load and prevented TimescaleDB starting when the system volume filled. Both restarted in fresh directories after space recovered. The test data volume retained ample free space.

## Measurement boundaries

- One server at a time, four CPUs of quota, 2 GiB RAM and no swap per container. Separate loopback endpoints and new data directories. Shared Linux x86-64 host with background activity. BreakTest release binary SHA-256 `6d839d1883304c4d5b5158b445e04067c44ed20ab157cd74fd409d052a81570a` mounted over the standalone image. InfluxDB 1.8.10, TimescaleDB 2.32.1 on PG18 and [pinned images](../../../tools/compare060/images.json) for InfluxDB 3 Core, ClickHouse and QuestDB.
- One synchronous writer, 5,000 rows per request, no rollups. Line protocol except TimescaleDB COPY with a hostname/time index and ClickHouse JSONCompactEachRow sorted by hostname/time with fsync after insert. QuestDB used sync mode. Small synchronous batches can penalize ClickHouse and QuestDB. This measures client throughput through acknowledgement. Additional flush or count checks precede reads. Durability equivalence under power loss was outside this comparison.
- Seed 123. We checked fixture hashes, loaded row counts and logical request hashes across successful paths. The verifier derives expected buckets, host keys, order where specified, raw tags and values directly from simulator points, with integer timestamps and absolute tolerance 1e-9 for aggregates. Coverage is limited to the sampled requests. One warm-up and three timed queries per family include transport and decoding, excluding verification. Sample counts are too small for tail latency conclusions.
- Threshold retrieval across all hosts uses windows of at most 500,000 input points, with additional smaller pages on BreakTest. Native grouped reads keep whole buckets together. InfluxDB 3 latest uses two timed requests. Median sums weight each family once and are dominated by bulk retrieval. Compare individual rows for interactive use.
- CPU is server cgroup CPU seconds, including background work during verification and excluding client costs. Load CPU includes setup and the count check. Read CPU includes warm-ups, three samples and any failed calls. Memory spans load and reads. Anon plus shared is sampled every 100 ms. Total peak includes file cache and can briefly exceed the nominal limit. Disk growth is allocated bytes under the fresh data directory after queries minus startup, including WAL and indexes. Merges and checkpoints can change it. ClickHouse at 10,000 hosts dropped from 1,040 to 868 MiB after reopening.
