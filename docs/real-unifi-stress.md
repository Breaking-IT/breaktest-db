# UniFi tag stress replay

The input for this comparison is a fresh 24-hour read of the existing
UniFi `usw_ports` dataset. Twenty-four hourly query windows returned 63,250
observations from 2,875 poll times, four switches and 12 distinct port
indices. A forced raw count verified the total. The exporter replaced switch
names with local IDs before transfer and normalized integer-valued counters
and port indices. No production writes or deletes were issued. The input
remains private. Supply a [seven-column CSV](dataset-tags-benchmark.md)
with the same layout to repeat the procedure.

Both servers need tagged dataset support. Run from the DB checkout with
paths to two release binaries. Each test launches its own disposable
loopback server and temporary data directory.

```sh
python3 tools/bench_dataset_tags.py "$csv" "$baseline" "$candidate" --tagged-baseline --rounds 6 --reads 7
python3 tools/bench_unifi_stress.py "$csv" "$baseline" "$candidate" --copies 14 --readers 2 --rounds 3
```

The first benchmark compares buffered appends through explicit flush,
on-disk size and grouped query times. The stress benchmark enables durable
writes, loads one window, then repeats the observations with shifted
timestamps over 13 more windows. This produces 885,500 rows from 63,250
distinct input rows. The timed 822,250 rows use pre-encoded batches of up to
4,096 observations. Two reads of the preceding complete window start with
each new window. Every grouped response is checked against a Python reference
for counts, average power and byte sums on one powered switch. Wall time
includes these checks and RSS sampling. Sampled peaks can miss brief spikes.

The final window has no explicit flush. The harness kills its child with
SIGKILL and measures restart through the first correct raw count. It then
previews a cascade deletion of the first window, verifies its scope and
confirms the deletion while appending another window. After a second restart
it retries the committed deletion and checks both automatic and forced raw
queries. Both must show zero rows in the retired interval, exactly 885,500
remaining rows and correct aggregates for the recovered and latest windows.

## Measured results

The first six buffered runs per build measured 838k rows/s on the previous
build and 635k on the candidate. A repeat with the binary arguments
reversed and twelve runs per build measured 920k and 930k respectively.
The initial slowdown did not repeat. Combined medians across all 18 runs
were 913k and 914k rows/s, with identical 635,260-byte stores. Tagged
rollup reads took 2.25 and 2.26 ms, and raw reads took 9.36 and 9.13 ms.
The data does not establish a meaningful change in buffered ingestion.

The durable replay used three alternating runs per build. Every run
recovered the pending last window, verified the aggregate oracle, retired
exactly 63,250 rows on a disposable copy and passed the restart and retry
checks. The [raw observations](tag-scale-results.json) identify the builds
by their actual role, including the reverse-order trials.

| Metric | Previous | Candidate |
| --- | ---: | ---: |
| Durable POST rows/s | 251,929 | 265,039 |
| Wall rows/s | 246,358 | 259,177 |
| Concurrent median read, ms | 9.62 | 6.08 |
| Median of maximum read times, ms | 19.50 | 20.14 |
| Sampled peak RSS, KiB | 36,592 | 38,128 |
| Restart through first count, ms | 110.13 | 107.28 |
| Recovered rows | 885,500 | 885,500 |
| Store bytes before forced stop | 12,243,750 | 12,243,750 |
