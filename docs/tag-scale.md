# Dynamic tags under load

The most consistent gains were in new series, rotating dictionaries and
memory use during admission. Creating 40,000 new series still costs more
than reusing them. The 9M/s raw and 8M/s projected fresh-series goals
remain unmet. Using a unique tag per request will exhaust the catalog.
Use metadata for those identifiers.

These tests compare the previous tag implementation at `d1925c5` with
the engine at `1b5667d`. Both release binaries ran on the same Apple
M4 Pro. Traffic used loopback HTTP and temporary stores. New runs take
each build's default encoding. The candidate enables compact columns.
[Raw measurements](tag-scale-results.json) include every round.
These figures describe this machine, including normal scheduler and disk
variation. They do not establish service capacity or a latency guarantee.

## Dictionary changes

Each native request batch contains 50,000 rows, 100 sampler names and
five tag keys. Each series has a ten-way cohort split. The stable,
permuted and rotating cases use three rotated rounds of 120 batches.
A second client reads a two-second dashboard and checks service totals
every ten batches. Fresh runs use five rounds of 40 batches, each adding
1,000 previously unseen series. Rates below use the median of requests
divided by summed batch call time. Wall rates in the JSON include frame
generation and background reads.

| Pattern | Previous M/s | New M/s | Previous sampled MiB | New sampled MiB |
| --- | ---: | ---: | ---: | ---: |
| Fixed IDs | 11.47 | 11.40 | 85.8 | 84.0 |
| Reordered IDs | 11.39 | 11.26 | 86.1 | 87.9 |
| Eight disjoint dictionaries | 9.25 | 10.66 | 116.2 | 106.2 |
| Reordered with service rollup | 10.27 | 10.16 | 99.6 | 90.1 |
| All new | 6.16 | 6.81 | 167.8 | 133.9 |
| All new with service rollup | 5.33 | 6.59 | 177.1 | 125.8 |

A single per-source catalog now reuses multiple admitted dictionaries.
The query index shares repeated key/value pairs and the ingest dictionary
no longer owns a second copy of every series. The measurements include
a small decrease in recurring-tag rates. The previous and new untagged
controls were 11.55 and 11.48M/s. In the benchmark JSON, `compact: false`
means the harness omitted the option and used each build's default.
Rows with `compact: true` explicitly enabled the candidate default.
The table excludes these additional runs. The harness labels the previous untagged control
as original and the previous tagged build as previous.

## Simultaneous writers and a dashboard

Each case sends 12.8 million requests across 256 prebuilt batches split
evenly among independent sources. A reader polls a two-second live
dashboard at 25 ms intervals plus read cost. The harness verifies all
ten services per source after sealing. All 24 runs completed without
retrying a batch. Medians use three runs and exclude setup and sealing.
These are burst rates. At 64 writers each producer sends only four
batches, so the latency samples are sparse.

| Writers | Previous M/s | New M/s | Previous read P95 ms | New read P95 ms | Previous sampled MiB | New sampled MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 11.46 | 11.86 | 1.85 | 1.06 | 113 | 99 |
| 4 | 37.19 | 37.53 | 1.56 | 1.45 | 361 | 364 |
| 16 | 37.61 | 42.04 | 3.68 | 3.54 | 471 | 480 |
| 64 | 31.88 | 36.55 | 9.92 | 9.25 | 622 | 567 |

## One billion requests per build and pattern

The first pair used 20,000 batches cycling 16 fixtures with 1,000 recurring
series and permuted cohort IDs. Service rollups retained exact histograms.
A Python reference checked live, sealed and filtered results including
counts, means and interpolated P95 and P99. Pooled P95 was 97 ms in both.
Query times are medians of three warm reads. Each build ran once.

| Recurring series | Previous | New |
| --- | ---: | ---: |
| POST throughput, M/s | 10.32 | 10.66 |
| Live service query, ms | 227.32 | 143.64 |
| Sealed service query, ms | 157.13 | 143.00 |
| Sealed single service, ms | 61.55 | 42.10 |
| Seal, ms | 1,108 | 740 |
| Store, GB | 8.042 | 7.299 |

The second pair mixed four batches of 100 series, four of 1,000 permuted
series and eight disjoint dictionaries in every cycle. Each store indexed
9,000 tag sets. It served 200 live two-second tag queries and completed four
explicit checkpoints. The harness checked full-range service counts, means
and percentiles before sealing and after a fresh server reopened the store.
Wall throughput includes hashing, checkpoint barriers and waiting for reads.
The RSS series samples the start and each quarter from the reader. These
are single runs and sampling may miss transient peaks.

| Mixed cardinality | Previous | New |
| --- | ---: | ---: |
| POST throughput, M/s | 9.79 | 10.46 |
| Wall throughput, M/s | 8.68 | 9.22 |
| Live tag median, ms | 1.83 | 1.40 |
| Live tag P95, ms | 2.01 | 1.54 |
| Peak sampled RSS, MiB | 186.4 | 163.7 |
| Store, GB | 7.944 | 7.202 |
| Four checkpoints, ms | 57.0, 54.4, 52.1, 54.6 | 49.8, 59.3, 54.4, 52.5 |
| RSS across the run, MiB | 18.7, 165.3, 186.3, 186.0, 186.1 | 18.5, 141.6, 163.2, 163.4, 163.7 |

## Reproduce

Use two absolute binary paths, built with `cargo build --release --bin breaktest-db`.
The historical script's first two arguments deliberately point to the
same previous binary. Run the large cases separately with sufficient
temporary disk space.

```sh
python3 tools/bench_dynamic_tags.py "$old" "$old" "$new" --fresh
python3 tools/bench_dynamic_tags.py "$old" "$old" "$new" --rounds 3 --seconds 120
python3 tools/bench_tag_writers.py "$old" "$new"
for db in "$old" "$new"
do
  python3 tools/bench_run_tags.py "$db" --rotate --seconds 20000 --repeats 3 --cases rollups
  python3 tools/bench_tag_soak.py "$db"
done
python3 tools/tag_recovery.py "$new" --previous "$old"
python3 tools/check_tag_performance.py "$new"
```

[UniFi measurements](real-unifi-stress.md) use the separate continuous
dataset engine. All crash and retention operations run on local disposable
copies. The CI guard compares each tag workload to the same binary's
untagged throughput. Its deliberately broad thresholds flag large regressions
on shared runners. They are separate from optimization targets.
