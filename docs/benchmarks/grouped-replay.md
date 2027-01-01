# Historical grouped rollup consolidation

## Existing Home Assistant data

The benchmark used an isolated copy of 111 calendar files and the original catalog with 12,016 generations. The two test containers each had a four-CPU limit and 3 GiB of memory on the same host. The baseline was the published 0.5.2 binary on the original catalog. The new reader used the consolidated catalog. The writer was stopped during measurements.

The window ended at midnight UTC on December 28, 2026. Each 30-day query requested hourly buckets for one electricity meter. The grouping included both domain and entity unless specified. The two-filter cases also selected the sensor domain. The variable-key case used an entity prefix. The HTTP timings below are medians after one warm-up and three timed queries per case. The baseline and first build alternated order. A final retention guard was then added, and the final build repeated the rebuild and its timed queries. Both rebuilds produced byte-identical catalog and partition files. The final column compares the baseline against the final build.

| Query | 0.5.2 original | Consolidated | Speedup |
| --- | ---: | ---: | ---: |
| 30d AVG | 6,610.60 ms | 7.04 ms | 939.0× |
| 30d SUM | 6,902.10 ms | 6.83 ms | 1010.6× |
| 30d COUNT(value) | 77.65 ms | 6.66 ms | 11.7× |
| 30d COUNT(*) | 75.40 ms | 6.62 ms | 11.4× |
| 30d MIN | 79.10 ms | 7.42 ms | 10.7× |
| 30d MAX | 80.64 ms | 7.64 ms | 10.6× |
| 30d Delta | 78.97 ms | 7.01 ms | 11.3× |
| 30d Rate | 79.19 ms | 6.82 ms | 11.6× |
| 30d All eight together | 6,959.01 ms | 6.95 ms | 1001.3× |
| 30d AVG, both filters | 7,572.79 ms | 6.41 ms | 1181.4× |
| 30d AVG, entity only | 360.45 ms | 6.21 ms | 58.0× |
| 30d AVG, entity only with both filters | 453.95 ms | 6.49 ms | 69.9× |
| 1d AVG | 179.86 ms | 2.55 ms | 70.5× |
| 1d AVG, variable keys | 193.00 ms | 2.58 ms | 74.8× |

The 30-day average returned 718 occupied buckets. The original plan read 2,326 summary blocks, flagged 193 buckets for replay and scanned 9,124 raw blocks. The earlier query improvements alone reduced the median to 158.16 ms in a separate run. After consolidation all eight individual aggregates and the combined query used 34 summary blocks and zero raw blocks. Timing depends on load and cache state.

## Correctness and cost

The test compared hashes of the full JSON columns and ordered rows, excluding execution plans and timing metadata. Every case matched across versions. Forced raw reads independently verified the eight individual results by projecting each measure from a combined raw query. The original 0.5.2 reader also opened the consolidated copy and returned matching results on all 14 cases.

Rebuilding the November and December hourly level took 5.01 and 5.89 seconds respectively. The operation reduced 94,914,989 raw rows to 422,613 hourly summary rows. It published 712,506,327 bytes and retired 718,090,795 bytes. Retired files still occupy disk space until offline purge. The production database was unchanged. See [the maintenance instructions](../datasets.md#consolidating-a-historical-grouped-level).

## Reproduce the synthetic Home Assistant benchmark

From the repository root, run the following commands.

```sh
cargo build --release --bin breaktest-db
python3 tools/ha_grouped_bench.py target/release/breaktest-db
python3 tools/ha_grouped_bench.py target/release/breaktest-db --hours 720
```

The fixture writes 1,200 entities with four readings per hour, flushes hourly and reopens the store. Each case warms both plans, alternates their order for five measured pairs, checks the plan and compares every result against a forced raw scan.

## Compare fixed and independent grouping keys

Run these commands from the checkout containing the benchmark tools. Set `BASE` and `CANDIDATE` to directories containing the release server named `server` and the release `schema_bench` example named `embedded`. Build each revision in a separate target directory. Set `ENGINE` and `PLATFORM` to the corresponding run-profile JSON files.

```sh
python3 tools/bench_fixed_groups.py "$BASE/server" --rounds 10 > base.jsonl
python3 tools/bench_fixed_groups.py "$CANDIDATE/server" --rounds 10 > candidate.jsonl
python3 tools/check_product_profiles.py "$CANDIDATE/server" "$ENGINE" "$PLATFORM"
python3 tools/run_profile_bench.py "$BASE" --candidate "$CANDIDATE" --baseline-profile \
  --profile "$ENGINE" --http-profile "$PLATFORM" --rounds 48 --live-repeats 12 > paired.json
python3 tools/check_run_performance.py paired.json
python3 tools/sustained_run_bench.py "$BASE/server" "$CANDIDATE/server" "$BASE/embedded" \
  "$PLATFORM" --workers 4 --batch-ms 50 --seconds 6 --pairs 6 --probe-every 2 --analytical
```

The dense fixture has 864,000 rows over 24 hours. Every query selects one of five scenarios. It groups by sampler alone, by the fixed scenario and sampler, or by sampler and an independent group. The client alternates raw and automatic execution, compares complete rows and columns, and reports warm-up and timed HTTP durations separately. Compare the SHA-256 digests for each shape between builds. Use `--sparse` to cover 1 hour, 24 hours, 7 days, 30 days and 365 days at one reading per minute. Use `--endpoints` to measure FIRST and LAST together.

The optional `--analytical` workload submits ten forced raw grouped reads per second against 144,000 additional rows on the same server as the live run. It verifies the aggregate on every request and compares its digest across builds. The regular ingestion, live chart, monitoring, finalization and reopen checks remain in effect. Check batch and live chart p95 separately from total process CPU. A faster background scan can still coincide with slower foreground requests.

### Choosing a build for concurrent workloads

Default and featureless builds keep the previous full raw scan for queries with multiple grouping keys. The projected scanner still handles eligible single-key queries, sparse replay and partial rollup edges. Dedicated generic builds (`--no-default-features --features generic,server`) also use it for multi-key raw queries. To opt in on a shared server build, add `--features multi-key-scan` and measure concurrent write and chart latency before deployment.

On Linux ARM64 with four CPUs and 3 GiB, the original projected scan in `04eb73e` cut background query p95 from 22.70 to 6.98 ms compared with `705095a`. Batch p95 increased from 3.33 to 5.02 ms and live chart p95 from 1.21 to 2.37 ms. Both increased in all six pairs despite lower total CPU. These are medians of per-run p95 values from the mixed workload above.
