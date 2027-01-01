# FIRST and LAST on Home Assistant history

The benchmark used an isolated copy of the Home Assistant dataset on dockerserver. The snapshot contained 111 files and 12,016 generations. The published 0.5.2 binary used the original catalog. The candidate read rebuilt hourly grouped summaries on the same host. Both readers ran with four CPUs and 3 GiB of memory each. The benchmark writer stopped before timed queries.

## Hourly buckets over 30 days

The query selected one electricity meter in `states`, grouped by `domain` and `entity_id`, from November 28 through December 27, 2026 UTC. Each response contained 718 occupied buckets. Timings are median loopback HTTP latency with profiling and explain enabled, excluding one warm-up per case. Three timed runs alternated reader order.

| Query | 0.5.2 original | Rebuilt summaries | Speedup |
| --- | ---: | ---: | ---: |
| FIRST | 6,382.88 ms | 13.43 ms | 475.3× |
| LAST | 6,495.18 ms | 13.63 ms | 476.5× |
| FIRST + LAST | 6,376.58 ms | 15.56 ms | 409.8× |
| All ten aggregates | 6,626.52 ms | 14.90 ms | 444.7× |

The ten measures were FIRST, LAST, AVG, SUM, COUNT(value), COUNT(*), MIN, MAX, DELTA and RATE. Each timed candidate query read 34 summary blocks and zero raw blocks. These measurements include the benefit of historical consolidation and apply to this workload.

## Rebuild and correctness

- Rebuilding the November and December hourly grouped levels took 11.19 seconds for 94,914,989 raw rows and produced 422,613 summary rows. Older files remained available to the baseline reader.
- Before rebuilding, the candidate replayed 718 buckets from the legacy snapshot in 4.83 seconds for FIRST + LAST. New writes carry the samples automatically.
- Ordered columns and rows matched across timed runs. Both readers also matched with rollups disabled for the ten measures. Additional one-day comparisons covered a projected group, fixed and visible filters, and a prefix matching multiple entities.
- With profiling and explain disabled, the full HTTP response bodies were byte-identical for all four 30-day cases and for FIRST + LAST over a two-day window clipped by half an hour at each end.
- The original 0.5.2 reader also returned matching FIRST + LAST and AVG results on the rebuilt files.

## Filtered endpoint comparison

Run `python3 tools/bench_fixed_groups.py "$BUILD/server" --endpoints --rounds 4` against each release binary. The [grouped fixture](grouped-replay.md#compare-fixed-and-independent-grouping-keys) checks FIRST, LAST and the row count against forced raw results for every query. The two-key query fixes the scenario by equality and groups the remaining samples by sampler. The integration test also covers a singleton inclusion list, numeric and boolean filters on hidden columns, null keys, a zero endpoint, reordered keys and pending writes.

On Linux ARM64 with four CPUs and 3 GiB, the two-key automatic plan took 66.59 ms on the parent PR (#40, `04eb73e`) and 2.03 ms on `ca2b204`. Raw blocks dropped from 120 to zero. With two independent grouping columns the same comparison was 86.65 ms versus 2.48 ms. These are warm medians over four HTTP requests against newly written stores. All compared output digests matched. The short run measures the query path and cannot establish ingestion or tail latency performance.
