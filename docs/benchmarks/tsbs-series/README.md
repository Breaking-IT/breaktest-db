# Series lookups and InfluxQL snapshot validation

[Full paired measurements](measurements.md) · [Raw logs](logs/) · [TSBS adapter and reproduction instructions](../../../tools/tsbs/README.md) · [Prior competitor runs](../tsbs-scale/)

At 10,000 hosts the median 12-hour single-host maximum fell from 858.42 to 31.06 ms over JSON and from 796.81 to 30.20 ms over InfluxQL. Both paths verified all 15 families at both scales. The original gateway failed five families at 10,000 hosts. All timing comparisons use freshly loaded stores on dockerserver.

## What changed

- Each worker learns row positions for equality and positive membership filters on repeated text layouts. The key includes physical column, row count and decoded column digest. The decoder still authenticates the current block. Each scan has up to 64 admission attempts, 256 positions per layout and one scratch mask. The mask is intersected with the current visibility and remaining predicates. One fully covered bucket can gather selected integers directly.
- Single text group reductions can reuse up to eight row-to-slot maps per worker for the current time bucket. Partial blocks, filters and deletions bypass that shortcut. Compatible JSON integer aggregates share the InfluxQL executor. No ingest hook, on-disk index or migration is required. Irregular layouts can see smaller gains.
- InfluxQL checks immutable leaves without materializing JSON rows or stopping at ten million observations. The proof still requires dense fields, no unmodeled attributes and strictly advancing timestamps per identity tag. It retains at most 100,000 tag clocks, 8 MiB of tag names and eight reusable layouts. Sparse points, corrections and unsupported snapshots retain the logical fallback. A changed snapshot invalidates the proof. The first request at 10,000 hosts still took 912 ms to validate and run.
- The TSBS client splits wide grouped averages at whole hour boundaries under the existing response limits. A 12-hour window can touch 13 buckets, producing 130,000 grouped rows. This required two, two and four requests per timed sample for one, five and ten measures. The unpaged API still enforces its response limits. All requests are timed and the assembled answer is verified. The independent single-family controls on the original engine failed even with the new paging logic. See [one](logs/control1.jsonl), [five](logs/control5.jsonl) and [ten](logs/controlall.jsonl) measures.

## Measurement and caveats

The [previous methodology](../tsbs-scale/README.md) applies. We ran one disposable server at a time with four CPU cores of quota, 2 GiB and no swap. We used one day of TSBS CPU data, 10-second cadence, seed 123, one synchronous writer, 5,000 rows per request and no rollups. Both scales reused their original fixture hashes. Native JSON ran first, followed by InfluxQL on the same immutable dataset. Each family has one warm-up and three timed samples. The verifier checks loaded counts, keys, timestamps, values, computed measures and ordering where required. Results reflect this replay and include network and decoding costs. Three samples do not establish tail latency.

Load CPU includes setup and the count check. Read CPU includes warm-ups, background work and failed queries. The gateway CPU comparison includes five additional successful families in the final run. Working memory is the sampled peak of anonymous and shared pages over the job. Cgroup peak includes file cache. Disk growth is the difference in allocated bytes from startup to the end of queries. One load per build and scale cannot establish a throughput improvement. Load CPU was effectively flat and disk growth identical. At 10,000 hosts sampled memory grew 9.7 MiB and total peak rose 44.3 MiB. At 1,000 hosts sampled memory fell 6.4 MiB while total peak rose 16.3 MiB.

Remaining costs include the 18.95 s gateway all-host threshold scan across 2,160 calls per sample. JSON took 4.33 s, up 1.2%. JSON's last five minute buckets went from 58.63 to 65.65 ms. The latter workload uses different time spans per sample and the adapter reverses ascending output and truncates it. These cases warrant separate measurement.

## Controls and replay

The intermediate run includes the engine changes before the JSON routing change. On the [10,000-host intermediate run](logs/interim10.jsonl) the gateway verified 15/15 with a 35.31 ms single-host 12-hour query while JSON still needed 867.83 ms. The final rerun includes both changes. See also the [1,000-host intermediate run](logs/interim1.jsonl).

Linux x86-64 release binary SHA-256 values follow.

| Build | SHA-256 |
|---|---|
| Baseline at 76c48e7 | `6d839d1883304c4d5b5158b445e04067c44ed20ab157cd74fd409d052a81570a` |
| Intermediate | `82e6bbd514ef3cd7166e4092c47c5aabd03d94c9f411f009b1276e982069e2ca` |
| Final | `24451abaf4c873e9a6147001048b096d8e7299009a9ed55b1013d9c7a567a11b` |

Use the TSBS client from the corresponding checkout for the baseline and final runs. For the paging controls, reopen only the completed synthetic baseline store with the original engine and use the new client with `-mode influxql -paged -read-only -scale 10000 -fixture f10000 -queries 3 -family double-groupby-1` and the same loopback endpoint and grants. Repeat with suffixes `5` and `all`. To regenerate the tables, run `python3 tools/tsbs/series_report.py docs/benchmarks/tsbs-series/logs`.
