# Request tag benchmark

These measurements describe the first tagged release candidate. See the
[dynamic tag follow-up](dynamic-tags-performance.md) for the optimized engine.

The DB baseline was `0f76c2c`. Both release binaries ran on the same Apple
M4 Pro with Rust 1.98.1 over loopback HTTP. Each process used a new temporary
store. These timings describe one workstation with other applications running.
They are not service capacity guarantees. See [the UniFi replay](dataset-tags-benchmark.md)
for actual monitoring data and [the producer codec benchmark](../ingest/README.md#codec-benchmark)
for compression costs.

## Concurrent reads and writes

Five rounds rotated the order of the five cases. Each run ingested ten million
requests in batches of 50,000 using one producer. A second client fetched
20 live two-second summaries during ingestion. For tagged cases it also
read the same ranges grouped by service. The harness verified every count.
The table reports the median of each run's measurements.

| Case | POST throughput, M/s | Wall throughput, M/s | Common live read, ms | Sampled peak RSS, KiB |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 10.424 | 8.821 | 0.609 | 108,704 |
| Candidate untagged | 10.673 | 9.006 | 0.629 | 88,880 |
| Static, 100 series | 10.682 | 9.185 | 0.616 | 89,568 |
| Dynamic, 1,000 series | 8.405 | 7.423 | 0.616 | 101,712 |
| Dynamic + service rollup | 7.508 | 6.729 | 0.626 | 87,120 |

POST throughput divides requests by summed batch call durations. Wall time
includes constructing request frames, hashing and waiting for background
reads. RSS comes from periodic ps samples, so brief peaks may be missed.
The small differences between the three 100-series cases are within the
observed variability. The 1,000-series workload lost 19.4% of baseline POST
throughput. The additional service rollup cost about 10.7% relative to the
same dynamic workload. The original targets of 1% untagged and 3% tagged
regression are not established across all workloads.

## 100 million requests per case

Each run replayed 2,000 seconds of synthetic traffic as 2,000 uncompressed,
checksummed native batches. Sixteen deterministic fixtures cycle with new
timestamps. Each has 100 sampler names, ten services, randomized interleaving
and a 2% slow tail. Static tags add five repeated dimensions without splitting
the original series. Dynamic tags add a ten-way cohort split. The rollup case
uses that same split with one-second summaries projected onto service.
The benchmark times an ordinary 60-second dashboard query and whole-run
grouped percentile queries. Times below are medians of five warm HTTP reads.
The oracle checks group counts, means, interpolated P95 and P99 live and
sealed, then repeats the check for one selected service. All pooled P95s
were 97 ms.

| Case | Store bytes | Live dashboard, ms | Sealed dashboard, ms | Sealed group by service, ms | One service, ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 739,039,972 | 6.230 | 6.037 | — | — |
| Candidate untagged | 739,038,846 | 5.942 | 6.028 | — | — |
| Static | 739,046,371 | 6.057 | 6.045 | 552.487 | 59.622 |
| Dynamic | 801,920,544 | 6.220 | 6.122 | 540.550 | 59.535 |
| Dynamic + service rollup | 804,212,221 | 5.973 | 6.130 | 15.065 | 4.701 |

Static tags added about 6.4 KB over baseline. Compaction, checkpoint timing
and receipts can also change the final file sizes slightly. Randomly
interleaved cohorts raised total storage by 8.5%. The projected rollup added
2.29 MB to that workload and made the grouped query about 36 times faster.
The result depends on the number of groups and distinct timing values.
A preliminary full-series rollup on the same workload took 563.9 ms to
query and used 857.8 MB. Choose a narrow projection if maintaining rollups.

In the first 100M pass, POST throughput was 10.48M/s for the baseline,
5.34M/s untagged and 10.05M/s with static tags. The large untagged slowdown
did not repeat. Running the cases in reverse order yielded 11.01M/s static,
11.11M/s untagged and 10.86M/s baseline. The cause of the outlier remains
unknown. Use the rotated five-round comparison above for relative throughput.
The two 1,000-series cases measured 8.37M/s and 7.72M/s with rollups off
and on respectively.

## Reproduction

Build both worktrees with `cargo build --release --bin breaktest-db`.
Run the following commands in the candidate checkout.

```sh
base=../breaktest-db-tags-base/target/release/breaktest-db
new=target/release/breaktest-db
python3 tools/bench_tag_concurrency.py "$base" "$new"
python3 tools/bench_run_tags.py "$new" --baseline "$base" --seconds 2000 --repeats 5 --cases untagged static dynamic rollups
python3 tools/bench_run_tags.py "$new" --baseline "$base" --baseline-last --seconds 2000 --repeats 5 --cases static untagged
```

Server CPU time in the [raw results](run-tags-results.json) covers the entire process, including
the extra queries for tagged cases. The benchmark excludes JavaScript,
generator-side tag resolution and network traffic outside the machine.
