# Home Assistant queries against InfluxDB and BreakTest DB

The native Rust integration preserved all raw readings and used substantially less disk. Both reference servers answered the full query mix faster and used less CPU per query. Results depend on the time range and operation. This benchmark covers the [supported Home Assistant query subset](ha-influx.md#query-coverage-and-limits) on standalone databases. It does not measure contention with the BreakTest platform.

BreakTest DB used 71% less storage than InfluxDB 1.8.10 and 88% less than 2.7.12. Bulk ingestion averaged 299,077 points/s over v1 and 359,506 over v2, respectively 21% below and 48% above the paired reference servers. Both runs showed the same direction. In the mixed test both reference servers completed the fixed workload about 12 times faster.

## Result parity

Each database returned all 1,121,280 historical points and all 25,600 subsequently appended points with exactly the original timestamps and values, including text states. Twelve query shapes yielded 41 result rows per API, including 30 daily means. Every timed repetition and every concurrent read returned the same timestamps and values as the corresponding warm-up query.

| Comparison per run | InfluxQL vs 1.8.10 | Flux vs 2.7.12 |
|---|---:|---:|
| Exact timestamps or matching absence of a timestamp | 41/41 | 41/41 |
| Exact decoded values | 39/41 | 41/41 |
| All values exact or within tolerance | 41/41 | 41/41 |
| Matching metadata after aligning column names | 12/12 | 12/12 |
| Byte-identical warm-up response bodies | 0/12 | 0/12 |

Only the two-year InfluxQL sum and mean differed numerically. InfluxDB returned 402090.39999999997 and 22.95036529680365. BreakTest DB returned 402090.4 and 22.950365296803653. The absolute differences were 5.82e-11 and 3.55e-15. Formatting differences included JSON key order, whitespace and Flux column order. Clients comparing serialized bodies or testing aggregates for strict equality should account for those differences.

## Throughput and resource use

Each column summarizes two fresh databases. Figures are the midpoint of the two runs unless shown as a range. Percentiles use nearest rank within a run, then the midpoint of the two percentiles. The pooled read workload gives every query equal weight. Its throughput includes the driver’s result checks.

| Metric | InfluxDB 1.8.10 | BreakTest v1 API | InfluxDB 2.7.12 | BreakTest v2 API |
|---|---:|---:|---:|---:|
| Bulk points/s, range | 370,607–388,030 | 255,341–342,813 | 221,093–264,394 | 321,551–397,460 |
| Bulk CPU seconds | 2.23 | 2.54 | 3.97 | 2.31 |
| Serial queries/s | 702.62 | 42.03 | 269.24 | 27.41 |
| CPU ms/query | 1.29 | 23.28 | 3.77 | 35.88 |
| Data volume after restart, MiB | 7.86 | 2.25 | 18.29 | 2.25 |
| Net data growth, MiB | 7.84 | 2.23 | 18.11 | 2.23 |
| Anonymous MiB after load | 126.26 | 28.55 | 284.71 | 29.56 |
| Anonymous MiB after serial reads | 23.97 | 26.83 | 193.02 | 51.43 |
| Anonymous MiB after mixed traffic | 26.87 | 42.55 | 211.30 | 110.29 |
| Peak MiB including cache | 167.43 | 91.01 | 370.37 | 121.52 |
| Mixed elapsed seconds | 0.28 | 3.48 | 0.54 | 6.50 |
| Mixed CPU seconds | 0.33 | 5.11 | 0.85 | 9.15 |

## HTTP latency

Each cell gives P50 / P95 / P99 in milliseconds. One run includes 1,095 load requests, 1,200 serial reads, 200 mixed reads and 100 mixed writes. Per-query P99 is based on 100 observations per run and is sensitive to host jitter.

| Phase | InfluxDB 1.8.10 | BreakTest v1 API | InfluxDB 2.7.12 | BreakTest v2 API |
|---|---:|---:|---:|---:|
| Bulk writes | 2.23 / 5.04 / 8.03 | 3.13 / 5.05 / 10.72 | 2.96 / 9.12 / 15.70 | 2.67 / 3.74 / 7.86 |
| Serial reads | 0.71 / 3.93 / 5.63 | 3.94 / 90.65 / 99.72 | 2.83 / 6.60 / 8.81 | 4.93 / 106.92 / 113.11 |
| Mixed reads | 1.01 / 5.12 / 6.15 | 3.83 / 86.81 / 168.64 | 3.90 / 7.80 / 10.38 | 6.06 / 217.90 / 240.18 |
| Mixed writes | 1.78 / 4.49 / 6.22 | 2.19 / 4.76 / 17.57 | 3.35 / 6.84 / 10.46 | 2.34 / 3.58 / 4.92 |

| Serial query | InfluxDB 1.8.10 | BreakTest v1 API | InfluxDB 2.7.12 | BreakTest v2 API |
|---|---:|---:|---:|---:|
| Temperature last 1h | 0.55 / 1.21 / 2.80 | 0.85 / 1.17 / 2.25 | 2.47 / 4.01 / 5.38 | 0.83 / 1.22 / 1.75 |
| Temperature first 1d | 0.56 / 0.97 / 1.66 | 0.83 / 1.38 / 2.36 | 2.43 / 3.58 / 4.32 | 0.95 / 1.48 / 2.82 |
| Temperature mean 1d | 0.55 / 1.13 / 2.95 | 0.84 / 1.42 / 1.89 | 2.46 / 3.99 / 4.73 | 0.94 / 1.91 / 5.44 |
| Temperature min 30d | 0.59 / 1.16 / 2.15 | 4.11 / 4.79 / 5.78 | 2.61 / 4.02 / 5.02 | 4.81 / 5.72 / 7.38 |
| Temperature max 30d | 0.61 / 1.36 / 3.12 | 4.11 / 5.03 / 5.70 | 2.60 / 4.39 / 5.06 | 4.74 / 5.71 / 6.36 |
| Humidity mean 30d | 0.60 / 1.19 / 2.30 | 4.08 / 5.09 / 5.58 | 2.55 / 3.56 / 5.10 | 4.73 / 5.56 / 9.15 |
| Mode last 30d | 0.58 / 1.15 / 2.54 | 0.85 / 1.59 / 1.93 | 2.56 / 4.19 / 5.86 | 4.80 / 5.94 / 7.20 |
| Energy last 2y | 2.14 / 3.83 / 5.06 | 0.86 / 1.44 / 3.38 | 4.54 / 7.81 / 8.63 | 100.93 / 111.57 / 127.77 |
| Temperature count 2y | 2.59 / 4.62 / 5.71 | 86.92 / 100.15 / 107.33 | 5.72 / 8.27 / 10.37 | 101.19 / 110.06 / 116.15 |
| Temperature sum 2y | 2.68 / 4.85 / 7.43 | 86.75 / 96.55 / 102.91 | 5.67 / 8.28 / 9.38 | 101.02 / 110.22 / 116.15 |
| Temperature mean 2y | 2.49 / 4.39 / 10.47 | 86.38 / 97.37 / 102.33 | 5.62 / 8.24 / 9.60 | 101.53 / 110.86 / 116.97 |
| Temperature daily mean 30d | 0.69 / 1.95 / 3.31 | 4.14 / 5.04 / 9.07 | 2.76 / 4.08 / 5.28 | 5.01 / 6.27 / 7.57 |

## Repeatability

The first run used InfluxDB 1.x, BreakTest v1, BreakTest v2, then InfluxDB 2.x. The second reversed that order. Each cell below shows the first and second run separately.

| Metric | InfluxDB 1.8.10 | BreakTest v1 API | InfluxDB 2.7.12 | BreakTest v2 API |
|---|---:|---:|---:|---:|
| Bulk points/s | 370,607 / 388,030 | 255,341 / 342,813 | 221,093 / 264,394 | 321,551 / 397,460 |
| Serial P50 ms | 0.85 / 0.58 | 4.04 / 3.84 | 3.03 / 2.63 | 4.85 / 5.01 |
| Serial P95 ms | 4.41 / 3.45 | 95.35 / 85.95 | 6.98 / 6.21 | 103.59 / 110.25 |
| Serial P99 ms | 6.91 / 4.35 | 109.21 / 90.24 | 9.26 / 8.35 | 108.66 / 117.56 |
| Read CPU ms/query | 1.48 / 1.10 | 24.30 / 22.27 | 4.04 / 3.49 | 35.49 / 36.27 |
| Data volume MiB | 7.86 / 7.86 | 2.24 / 2.25 | 18.29 / 18.29 | 2.25 / 2.25 |
| Mixed elapsed seconds | 0.35 / 0.21 | 3.79 / 3.16 | 0.58 / 0.50 | 5.68 / 7.32 |

## Where the time goes

The one-hour latest reading and the two-year mean exercise very different paths. The current [InfluxQL reader](../src/engine/http/influx_query/points.rs) can probe a single timestamp for eligible first/last queries, then read the fields for just that timestamp. For aggregates it constructs a map of matching points before reducing the values. The [Flux implementation](../src/engine/http/influx_query/flux.rs) also builds rows and groups them before applying selectors and reductions. A two-year query in this test touched a series with 17,520 readings.

The first performance work to evaluate is pushing simple reductions and Flux first/last into the storage engine while preserving updates to the same point, tag grouping, time bounds and null handling. The code paths suggest this optimization. The measurements do not isolate the cost of each processing step. Any change should be checked against both this workload and the [separate platform regression benchmark](ha-influx.md#compare-platform-performance).

## Workload and measurement

- Docker Desktop on an Apple M4 Pro, Linux ARM64, Docker Engine 29.10.1 and cgroup v2. Each database had two CPUs, 2 GiB RAM, swap disabled and an empty anonymous volume. Only one benchmark server ran at a time. Other software was running on the host, so the timings are local estimates.
- BreakTest DB used release revision `d350ac2` with `influx-query` and the [HA dataset profile](../tools/ha_influx/store.py), including durable writes and monthly partitions. Both InfluxDB images used a Go parallelism limit of two via `GOMAXPROCS` and a five-second cold cache snapshot interval to flush before measuring disk. InfluxDB 1.x had HTTP logging, internal monitoring and authentication disabled. The other servers used token authentication.
- The [driver](../tools/ha_influx/head_to_head.py) precomputed 110,087,637 bytes of line protocol. The same 64 simulated HA sensors reported hourly over 730 days ending at 2026-01-01 UTC. They represent 16 rooms with temperature, humidity, energy and a text mode, each with domain, entity ID and friendly name tags. The timestamps include fractional seconds. The input SHA-256 was `81c3e2b37aee3a35f2e48e4346e73b232ef1b248902666dfa467ba495859b6c1`.
- One HTTP client wrote 1,095 batches of 1,024 points. Throughput includes waiting for the server to acknowledge each batch. After ten seconds idle the driver restarted the container, waited for readiness plus four seconds and measured allocated blocks with `du -sk` on the data volume. This includes metadata, indexes and any remaining WAL. The separate net figure subtracts the empty database. The regular data is highly compressible. This snapshot does not measure long-term compaction or disk use with varied attributes.
- Each database received the same requests as its counterpart within an API. A single client warmed every query once, then issued 100 seeded, shuffled rounds of 12 queries over fixed UTC bounds. Latency spans the HTTP request through the final response byte on host loopback, excluding client-side parsing. The driver requested uncompressed responses and reused connections when supported. The benchmark excludes HA polling, device traffic and the migration job. The [HA Docker cutover](ha-influx.md#test-a-real-home-assistant-cutover) tests those integration paths separately.
- The mixed test synchronized two readers and one writer at the start of each of 100 rounds. The readers cycled over the same historic queries while the writer appended 256 points per round beyond the fixed query range. Each round waited for its slowest operation. Total time reflects the whole workload, including synchronization. It does not estimate maximum sustained write throughput.
- CPU is the change in cgroup CPU time across the timed phase, including small measurement overhead. Anonymous memory is a snapshot from `memory.stat` at each phase end, excluding filesystem cache. The sampled high-water mark is the highest `memory.peak` observed after load, reads or mixed traffic, including cache and startup. Restart resets cgroup counters. Raw verification ran outside these measurements.
- The [comparison](../tools/ha_influx/compare_runs.py) checks raw readback against every generated timestamp and numeric or string value for each entity. It independently computes expected selectors, counts and aggregates from the source values using `math.fsum` for sums and means. It compares all 12 reference query bodies with their counterparts, decodes ordered rows and checks timestamps exactly. It reports exact numeric differences separately and fails on differences outside Python `math.isclose` with relative and absolute tolerances of 1e-12. Metadata comparison ignores JSON key order and aligns annotated Flux CSV columns by name. Timed reads must reproduce their server's warm-up timestamps and values.

## Reproduce

From the repository root with Python 3.11+ and Docker on Linux cgroup v2 or Docker Desktop, build the release server with the opt-in feature. The tag below identifies the tested code. Run from that revision with the benchmark files available, or update the tag and image mapping together when testing another build.

```sh
sed 's/cargo build --release --locked/cargo build --release --locked --features influx-query/' Dockerfile |
  docker build -f - --target server --build-arg BREAKTEST_ENVIRONMENT=development -t btdb-ha-bench:d350ac2 .
docker pull influxdb:1.8.10
docker pull influxdb:2.7.12
python3 -u -m tools.ha_influx.head_to_head --output target/h2h
python3 -u -m tools.ha_influx.head_to_head --output target/h2h-reverse --servers influx2 btdb2 btdb1 influx1
python3 -m tools.ha_influx.compare_runs target/h2h target/h2h-reverse
```

The driver uses random loopback ports and temporary credentials. It removes its containers and volumes and keeps per-request timings, cgroup samples and response bodies in JSON under the output directory.
