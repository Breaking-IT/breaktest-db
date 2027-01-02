# P0 validation on dockerserver

The recovered store passed both audits of **1,000,000,000 rows** under a 512 MiB Linux cgroup limit with no swap and a four-CPU quota. Two issues surfaced during testing and were fixed locally. The test used only generated data in disposable containers. The remote test stores and containers have been removed.

[Measurements](measurements.json) · [Event logs](logs/) · [Reproduction steps](../../../tools/p0/README.md)

Run `python3 tools/p0/report.py docs/benchmarks/p0-validation/logs` to validate the recorded events and regenerate the measurements. The logs contain test outcomes and timings. Recomputing expected database values requires rerunning the fixture.

## Load and recovery

| Metric | Observation |
|---|---:|
| Four writers, 100,000 durable batches | 1,085.27 s (921,432 rows/s) |
| Server / client CPU | 450.06 / 221.61 CPU seconds |
| Sampled peak anonymous plus shared memory during load | 69.79 MiB |
| File cache at final acknowledgement | 413.11 MiB |
| Kernel memory.peak including cache | 513.93 MiB |
| Observed OOM kills | 0 |
| Allocated store after recovery | 8,853,970,944 bytes (8.85 bytes/row) |
| Live SQL probes, 713 successful | 1.84 ms median, 7.07 ms P95 |
| Live JSON probes, 714 successful | 1.78 ms median, 7.65 ms P95 |

The kernel recorded a transient peak 1.93 MiB above the configured limit. The anonymous memory sample excludes file cache and can miss brief peaks. Each live probe asks for four totals in one 10,000-row interval. Time to readiness after the kill was 0.60 seconds. The large run may have already checkpointed the final write at the kill. The separate crash tests interrupt active writes.

The billion-row load used the starting revision. After both fixes, a separate 10M load with the same limits completed in 6.73 seconds and passed a kill, restart and all 1,000 batch checks. This shorter run cannot establish billion-row throughput for the patched writer.

## Findings and checks

- The initial JSON reader rejected numeric equality and inequality or selected an incompatible percentile reader for inclusive bounds. Commit `0bb172c` handles eq, ne, gte and lte with fractional interpolated percentiles and includes a regression test.
- On the billion-row run, that reader returned HTTP 429 on the grouped scan and a subsequent retry. Linux reported 470,859,776 bytes of active file cache with no dirty or mapped file pages. Commit `7af3a78` accounts for clean active cache while retaining the RSS floor and charging shared, mapped, dirty and writeback pages. Both grouped scans completed under the original limits. The recorded successful whole-store and SQLite runs use this final reader.
- Both readers' completed batch audits agreed with 12,003,321 errors, 110,288,485,263 ms total response time and 25,249,957,336,710 response bytes. The combined predicate matched 6,176,720 rows. Exact P50, P95 and P99 were 78, 303 and 581 ms.
- The final reader passed 6,200 SQL and native JSON comparisons in 100 non-overlapping windows comprising 3M source rows, including both ends of the store, and 20 comparisons across ten longer randomized ranges.
- Local Rust suites passed with 636 default tests (6 ignored), 283 library tests without default features (3 ignored) and 105 Studio-enabled aggregation, SQL and Studio tests (2 ignored). Suites overlap.

### Full billion-row queries on the final reader

| Single observations | SQL | Native JSON |
|---|---:|---:|
| Count and three sums | 168 ms | 193 ms |
| Same totals, block statistics disabled | — | 3.57 s |
| Combined text and numeric predicate | 3.96 s | 3.46 s |
| Count, sum, min, max and three percentiles | 3.04 s | 2.95 s |
| Count and seven sums by sampler | 11.17 s | 11.18 s |

The grouped queries consumed about 43 CPU seconds each. Precomputed block statistics make a substantial difference. Full scans can read more than 8 GiB. Query order, cached pages and background activity differed, so the timings do not establish which API is faster. In the measurements, `corrected_audit` holds the final totals and predicate timings. The `measurements` list contains the original audit followed by the final reader's ranks, groups and longer ranges.

## What the tests cover

The [harness and reproduction instructions](../../../tools/p0/README.md) use the previous benchmark's twelve-column request schema. Each 10,000-row batch has its own deterministic seed to keep the generator's working set bounded. Four writers send durable JSON while a reader alternates SQL and native JSON queries over acknowledged history, including older intervals. The loader checks four totals per probe, waits for each set of 100 batches and never retries an uncertain response. Input generation runs inside the elapsed timer. The client, reference and Docker daemon are outside the database cgroup.

The loaded store uses the unmodified Linux release at `5912413` (SHA-256 `e66425cfe00f0f85520f0191462d01eb76a54cf95d183bf9eaf762b19d49e057`). It is killed with SIGKILL after acknowledgement and before an explicit flush. After reopening, the loader flushes pending work. The original build runs the first post-recovery audit. The intermediate build at `0bb172c` (SHA-256 `2eff93a41e9fdf1dcf59e2601205d2e334d48b9a2089466df7567ef033e42f22`) then opens the same synthetic store with exclusive writer access. After its 429 failure, the final reader at `7af3a78` (SHA-256 `68f959579ac36ec0980f65c911032d6cd4d6b026b46af2b0680b5a4f4abfe802`) opens the same store and repeats the checks. The switch issues per-file cache eviction hints on generated data only. Cold-cache behavior is not guaranteed.

The post-recovery comparisons use three references.

1. The source generator records count, errors, elapsed time and response bytes per ten-second batch. The audit compares each batch separately, in shuffled groups of 5,000 batches. It checks full-range totals with and without block statistics, plus the count and sum of a combined text and numeric predicate.
2. A separate C++ process regenerates the JSON wire data and parses the numeric fields itself. It calculates count and seven sums for each of the 20 samplers and exact response-time frequencies. The verifier derives min, max and interpolated P50, P95 and P99 from those frequencies. The reference and loader share a generator, so an error in the generator could affect both.
3. SQLite calculates expected results over raw regenerated windows and over additive batch facts for longer ranges. The randomized windows cover raw rows through both APIs, descending projections, numeric comparisons, membership, prefix filters, grouped aggregates and interpolated ranks. Floating-point comparisons use a relative tolerance of 1e-12. Whole-store sums are exact integers. The sample checks do not compare every stored cell in all one billion rows.

## Failure tests on the corrected build

- Sixteen process kills interrupted four producers, with explicit flushes racing in eight rounds. Of 608 attempted batches, all 584 acknowledged batches were recovered. Eighteen more were present in full despite a missing acknowledgement. No batch was partial or duplicated according to its count and three sums. A further checkpoint and restart reproduced all 6,020,000 recovered rows. Plain append can duplicate an unknown-outcome write on blind retry.
- Twelve cycles of selective deletion, shuffled late appends, flushes, confirmation retries and restarts passed 416 comparisons against SQLite. During each mutation a read had to match either the full old or the full new grouped result. After publication it had to match the new result.
- An empty 24 MiB sandbox triggered the normal 64 MiB free-space readiness floor. In an 80 MiB private tmpfs, both append and flush returned 503 when full. All 60,000 prior rows remained readable. After releasing space and retrying, all 70,000 rows verified.
- A shortened copy of a pending WAL caused status, SQL and append to fail closed with 503 checksum errors. Restoring the intact file recovered the 30,000 original rows. This required an intact copy.

The tests cover process termination, a damaged record and a simulated out-of-space filesystem. They do not model sudden loss of power, disk-controller behavior or a permanently lost volume. The load overlapped other isolated validation work on a shared host, including the independent reference generator. This is a correctness stress test and cannot support an updated competitor ranking.
