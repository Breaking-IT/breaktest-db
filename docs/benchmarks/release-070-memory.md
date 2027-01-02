# Linux memory and sustained workload follow-up for 0.7.0

Candidate `d900820` versus v0.6.1 (`6b50c48`). Tests used synthetic data on an x86-64 Linux host, Rust 1.100.1, and fresh stores on ext4. The Platform and embedded input schemas are the same seven-table profiles used in [the first qualification](release-070-linux.md). These are database workloads. They exclude the rest of the two applications.

## Decision

The short default build still trips the 5% peak guardrail (+6.21% paired, 22 of 24 pairs higher). Its timed median increased by 1.90 MiB. In separate probes the median sampled RSS gap was 1.69 MiB, of which about 1.28 MiB came from executable mappings. Anonymous RSS increased by 0.39 MiB. This isolates most of the difference to resident binary pages but does not attribute it to a particular feature.

With BreakTest release settings the short peak change was +1.01% (15 of 24 higher). The extra resident executable pages in those builds cost about 0.7–0.8 MiB at all three durations. On the one-hour replay the timed peak was +0.50% and the separate sampled peak was +0.47% after the repeat. Live and reopened p95 improved by 17% and 26%. Platform live RSS was flat (+0.03% across four pairs). These runs show no growing memory penalty relative to v0.6.1 over the tested durations. They cannot rule out a slower leak.

I recommend accepting the short default-build increase as a documented exception for this candidate only. Keep the 5% gate in place. No engine, API or threshold changed. Keep the release untagged until the exception is reviewed and the small, consistent increases in Platform ingestion CPU (+2.07%) and filtered grouping p95 (+2.75%) are checked against the remaining release criteria.

For context, the [earlier equal-limit 10M comparison](query-stores.md) measured 88 MiB for BreakTest, 493 MiB for InfluxDB 1.8 and 689 MiB for ClickHouse. That workload measured end-of-ingest memory excluding cache. Its versions, workload and accounting differ from this study, so it cannot establish a current competitive ratio.

[Per-trial measurements](release-070-memory.csv) include timings, result hashes and separate memory probes. In each table, the two middle columns show medians per version. The last column shows the median of matched percentage changes in alternating order. Higher throughput is better. Lower times and memory are better.

## Embedded memory

| Embedded, MiB | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| Default · peak | 28.807 | 30.705 | +6.21% |
| Default · sampled RSS | 29.609 | 31.295 | +6.54% |
| Default · anonymous | 18.496 | 18.883 | +3.39% |
| Default · file-backed | 11.119 | 12.428 | +11.64% |
| Default · of which executable | 8.715 | 9.998 | +14.73% |
| BreakTest · peak | 28.164 | 28.578 | +1.01% |
| BreakTest · sampled RSS | 28.295 | 29.381 | +4.18% |
| BreakTest · anonymous | 18.049 | 18.482 | +3.03% |
| BreakTest · file-backed | 10.146 | 10.865 | +6.89% |
| BreakTest · of which executable | 7.734 | 8.426 | +9.05% |
| 10 minutes · peak | 32.102 | 34.609 | +2.38% |
| 10 minutes · sampled RSS | 33.264 | 31.998 | +1.28% |
| 10 minutes · anonymous | 22.838 | 20.861 | -1.50% |
| 10 minutes · file-backed | 10.412 | 11.133 | +7.06% |
| 10 minutes · of which executable | 7.783 | 8.527 | +9.51% |
| 1 hour · peak | 40.762 | 40.457 | +0.50% |
| 1 hour · sampled RSS | 41.230 | 41.488 | +0.47% |
| 1 hour · anonymous | 30.867 | 30.443 | -1.82% |
| 1 hour · file-backed | 10.363 | 11.119 | +7.13% |
| 1 hour · of which executable | 7.799 | 8.545 | +9.30% |

Timed embedded peaks use the release gate's child resource usage counter. Live memory comes from the embedded status endpoint (Linux VmRSS). These counters can differ slightly. In five of 144 timed embedded trials the live sample exceeded the reported peak. Keep both raw values when interpreting small differences. For each test the other four rows are from additional instrumented processes. These probes sample Linux `/proc/PID/status` and `smaps` approximately every 2 ms on short tests and 10 ms on streamed tests. They report the sample with the largest RSS, which can miss brief peaks. Each column uses its own median. File-backed memory includes the executable. The executable contribution sums resident pages of the executable mappings less anonymous copy-on-write pages. RSS includes shared pages and is not unique memory cost per process.

### Method

- **Default** repeats the original database workspace configuration, with all default features, 10-second blocks, 50 preloaded batches and the original driver from each revision. **BreakTest** uses the actual embedded release settings with default features disabled, one codegen unit, thin LTO and symbol stripping. Each configuration runs 24 timed pairs and 16 probe pairs.
- **10 minutes and 1 hour** use those same BreakTest settings. Each input second contains 1,500 requests. The driver replays 900,000 or 5.4 million requests as fast as possible, queries each completed two-second window, seals and reopens the store, and reads 40 windows spread across the run. The two durations are simulated time. We ran eight timed and four probe pairs at each duration. The first four hour-long probe pairs all showed higher RSS for the candidate while timed peaks were mixed. We repeated the hour with eight more timed and eight more probe pairs. The tables pool both runs, in chronological order within each sample type.
- Streamed tests generate compressed input once and load one batch at a time outside the dispatch timer. Total process CPU includes loading that input. Short tests keep the original preload. Use the two streamed lengths to assess scaling, since they share the same buffering strategy.
- Each pair checks live and sealed result hashes, exact request totals and the expected count of failed requests. The old and new builds receive the same driver for the streamed tests. Test order alternates within each comparison.

### Short default build

| Metric | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| `rows_per_s` | 3,814,064.107 | 3,801,665.819 | +0.97% |
| `ingest_cpu_ms` | 14.928 | 15.269 | -0.53% |
| `cpu_ms` | 87.594 | 71.096 | -19.06% |
| `live_p95_us` | 51.500 | 41.000 | -15.39% |
| `query_p95_us` | 513.000 | 385.000 | -25.14% |
| `live_rss_mib` | 27.969 | 29.121 | +4.30% |
| `peak_mib` | 28.807 | 30.705 | +6.21% |
| `seal_ms` | 69.789 | 62.141 | -11.80% |
| `bundle_bytes` | 123,284.500 | 121,224.000 | -1.67% |

### Short BreakTest build

| Metric | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| `rows_per_s` | 3,781,772.837 | 3,897,418.864 | +1.03% |
| `ingest_cpu_ms` | 15.155 | 14.950 | -0.25% |
| `cpu_ms` | 89.356 | 70.864 | -19.84% |
| `live_p95_us` | 59.500 | 50.000 | -4.45% |
| `query_p95_us` | 498.000 | 400.000 | -24.35% |
| `live_rss_mib` | 27.654 | 27.574 | -0.25% |
| `peak_mib` | 28.164 | 28.578 | +1.01% |
| `seal_ms` | 72.427 | 63.278 | -9.56% |
| `bundle_bytes` | 123,283.000 | 121,221.500 | -1.67% |

### Ten minutes of embedded data

| Metric | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| `rows_per_s` | 3,634,570.030 | 3,763,288.618 | +3.49% |
| `ingest_cpu_ms` | 188.780 | 183.876 | -2.19% |
| `cpu_ms` | 432.281 | 412.628 | -5.76% |
| `live_p95_us` | 58.500 | 49.500 | -18.52% |
| `query_p95_us` | 537.000 | 397.500 | -30.07% |
| `live_rss_mib` | 32.436 | 33.959 | -0.32% |
| `peak_mib` | 32.102 | 34.609 | +2.38% |
| `seal_ms` | 85.762 | 67.244 | -17.35% |
| `bundle_bytes` | 1,339,616.000 | 1,339,865.000 | +0.01% |

### One hour of embedded data

| Metric | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| `rows_per_s` | 3,727,202.587 | 3,752,556.719 | +0.83% |
| `ingest_cpu_ms` | 1,087.408 | 1,090.045 | +0.30% |
| `cpu_ms` | 2,369.541 | 2,323.940 | -0.71% |
| `live_p95_us` | 55.000 | 47.000 | -17.26% |
| `query_p95_us` | 513.000 | 382.000 | -25.72% |
| `live_rss_mib` | 39.529 | 38.811 | -1.42% |
| `peak_mib` | 40.762 | 40.457 | +0.50% |
| `seal_ms` | 99.683 | 85.531 | -12.83% |
| `bundle_bytes` | 8,007,272.500 | 8,006,155.000 | -0.02% |

## Platform under concurrent writes and reads

Four producers submit 1,500 requests each every 50 ms for 90 wall-clock seconds per trial (120,000 requests/s offered, 10.8 million requests per store). Each trial adds 704 live chart reads, 900 filtered grouping queries on a separate fixed 144,000-row table and nine synthetic monitoring runs, then seals, reopens and checks 89 saved windows. The harness verifies acknowledgement sequence, exact counts, no gaps, no pending records, no HTTP 429 or 5xx responses, and matching results. This is a fixed-rate workload. It does not measure saturation throughput.

The first table combines all four pairs across both passes. Both used identical binaries, profiles and fixture generators. The second table and time bands use only the two pairs with direct peak measurements.

| Metric | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| `elapsed_s` | 89.954 | 89.954 | -0.00% |
| `batch_p95_ms` | 2.495 | 2.524 | +0.73% |
| `live_p95_ms` | 1.239 | 1.250 | +0.02% |
| `analytical_p95_ms` | 16.697 | 17.275 | +2.75% |
| `saved_p95_ms` | 0.591 | 0.560 | -2.13% |
| `full_decode_ms` | 3,204.852 | 3,294.681 | +2.76% |
| `full_ingest_ms` | 826.416 | 835.300 | +1.06% |
| `ingest_cpu_ms` | 4,030.099 | 4,110.463 | +2.07% |
| `cpu_to_seal_ms` | 20,140.041 | 20,263.446 | +0.85% |
| `live_rss_mib` | 51.142 | 51.034 | +0.03% |
| `seal_ms` | 80.629 | 81.266 | +1.45% |
| `bundle_bytes` | 3,714,288.500 | 3,719,795.000 | +0.19% |

The candidate kept up with the offered load. Ingestion CPU and filtered grouping p95 were higher in all four pairs. The median paired increase in decode CPU was 88.5 ms over 10.8 million requests, versus 8.8 ms in the ingest stage. Stage medians do not add exactly. This points to decoding as the first place to investigate. The grouping query uses a separate table, so its latency increase cannot be attributed to decoding from this experiment. Four pairs cannot establish equivalence or a statistically significant regression under the release gate.

| Metric | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| `live_rss_mib` | 51.119 | 50.209 | -1.76% |
| `anonymous_mib` | 38.924 | 36.850 | -5.29% |
| `file_mib` | 12.195 | 13.539 | +11.02% |
| `live_hwm_mib` | 54.791 | 52.352 | -4.43% |
| `seal_hwm_mib` | 52.408 | 50.832 | -3.01% |
| `max_sample_mib` | 54.521 | 52.479 | -3.74% |
| `peak_live_mib` | 54.791 | 52.504 | -4.16% |
| `peak_mib` | 54.791 | 52.504 | -4.16% |

| Server RSS, MiB | v0.6.1 | Candidate | Paired change |
| --- | ---: | ---: | ---: |
| Seconds 2–16 | 42.863 | 44.152 | +3.02% |
| Seconds 17–31 | 47.979 | 48.078 | +0.22% |
| Seconds 32–46 | 50.072 | 49.998 | -0.13% |
| Seconds 47–61 | 52.256 | 51.844 | -0.72% |
| Seconds 62–76 | 53.406 | 50.979 | -4.54% |
| Seconds 77–89 | 54.305 | 51.580 | -5.01% |

### Linux peak measurement correction

In a controlled launch experiment the same tiny Python child reported 11,720 KiB then 77,612 KiB via `getrusage` when the parent held an extra 64 MiB. The child's own `VmHWM` read 9,720 and 9,724 KiB. Linux can preserve a high-water mark from before exec. The first four database runs all reported 62.59 MiB using that inherited metric. Those rows are marked `mixed` in the samples. Do not use their peak values to compare server memory.

The `linux` trials above use the server process's `VmHWM` at the end of ingestion and again after sealing. Linux RSS counters are approximate. On this host some final high-water readings were below earlier RSS samples. We preserved both raw readings and recomputed peaks using the largest observed RSS or high-water reading to that point. The harness now performs this calculation directly. The original counter remains available as `launcher_inclusive_peak_mib`. Live RSS and anonymous/file-backed memory are sampled once per second after the first two seconds. Each time band shows the median of the per-trial medians. The peak comparison is descriptive, with two pairs in opposite order. The short qualification gate remains unchanged.

## Reproduce

Use two source checkouts and save binaries under separate `pin` and `candidate` directories named `embedded` and `server`. For default builds, use each revision's own example and default release settings. Use `breaktest-db` at v0.6.1 and `btdb` at the candidate for the HTTP server. For the embedded product measurements, copy the updated `examples/schema_bench.rs` to both test checkouts and build the example in each. Place those example executables in `app-pin` and `app-candidate` as `embedded`.

```sh
CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_STRIP=symbols \
  cargo build --locked --release --no-default-features --example schema_bench
```

With a fresh scratch directory for temporary stores, run these from the updated tools checkout.

```sh
python3 tools/embedded_memory_bench.py pin candidate embedded.json --rounds 24 --probes 16 --interval-ms 2
python3 tools/embedded_memory_bench.py app-pin app-candidate embedded.json --rounds 24 --probes 16 --interval-ms 2
for seconds in 600 3600; do
  python3 tools/embedded_memory_bench.py app-pin app-candidate embedded.json \
    --seconds "$seconds" --rounds 8 --probes 4 --interval-ms 10
done
python3 tools/embedded_memory_bench.py app-pin app-candidate embedded.json --seconds 3600 --rounds 8 --probes 8 --interval-ms 10
MALLOC_ARENA_MAX=8 python3 tools/sustained_run_bench.py pin/server candidate/server pin/embedded platform.json \
  --workers 4 --batch-ms 50 --seconds 90 --pairs 2 --probe-every 10 --analytical
```
