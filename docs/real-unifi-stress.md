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
