# Dataset optimization audit and v0.4.0 comparison

This audit compares release tag `v0.4.0` (`f5695a0`) with the consolidated
metric-tags engine (`426c49a`). The earlier local binary WAL experiment was
on a separate line of development. The tag, the remote main branch at
`0f76c2c` and the starting metric-tags branch at `284e54e` shared the
same JSON-only dataset WAL file.

## Findings

* With identical durable JSON input and four producers, throughput through
  flush improved by 35% on four million rows and by 23% on 100 million.
  The latter grouped read took 2.20 s, down from 14.27 s. The flushed
  store grew by 1.6%. The longer JSON comparison ran once per build.
* For UniFi with 4,096-row batches, durable JSON increased from 249,790
  to 268,234 rows/s. The raw grouped read dropped from 9.12 to 5.27 ms.
  The rollup read went from 2.16 to 2.27 ms. Direct publication was
  slower at this size. For an import using two large batches, tagged
  compressed columns reached 874,720 rows/s with the log and 913,373
  rows/s with direct publication.
* Keep WAL as the default for durable datasets. Consider direct commits
  for large or overlapping writes after measuring that specific workload.
  The compressed 100-million-row run averaged 9.08M buffered, 3.61M WAL
  and 4.78M direct rows/s. The earlier near-parity result did not repeat
  on this host. Dataset durability remains opt-in.

## What was missing

At the start of the audit, 40 local branch refs and 28 remote branch refs
were checked against `284e54e`. All 28 heads advertised by the remote
matched the local remote-tracking refs. Of the 68 refs, 57 were already
ancestors of the starting commit or pointed to it. Eleven refs contained
14 distinct commits outside its history. The [full branch inventory](optimization-results.json)
records the starting tips and their counts of commits outside that history.

Six worktrees were present. In addition to metric-tags they covered
application storage profiles, the generic service, restart handling,
column-reader performance and metric bucketing. The old docs checkout
was listed as prunable and absent on disk. Its commit was already in
the release. All 294 modified or untracked non-ignored files in the
original application-storage-profiles checkout matched blobs in
`04e8f44`. The other five checkouts were clean. No external checkout
needed a reset, rebase or stash.

| Source commits | Decision |
| --- | --- |
| `04e8f44` | Ported compressed binary WAL, validated column input, direct and grouped publication, coalesced writes, recovery, dense column encoding and integer aggregation. Adapted the snapshot to current runtime overrides, retention, tag aliases and storage. Kept the newer native ingestion, cache, checkpoint and summary implementations. |
| `5d37614` | Combined early filtering and parallel disjoint numeric buckets with the snapshot's dictionary, histogram and integer aggregation paths. Preserve deletion masks and shared query limits. |
| `929cc05`, `6372a3f` | Scale reader permits by compressed bytes and release the decompressor after each scan. Reuse it across frames within the same scan. |
| `3c71011` | Release live writer locks before acknowledging daemon shutdown. |
| `241c10c`, `1dae60d`, `a24289e`, `c0e4932`, `d835357` | Existing equivalents are `1df5d87`, `c14c466`, `90eaf56`, `b67d440` and `51312d6`. Kept subsequent tag improvements. |
| `bdd9585`, `3da157b` | Workload separation and its measurements are independent of the runtime optimizations. Kept the existing application and server APIs. |
| `bc6f1c8`, `cff5a7d` | Left the existing CI memory limit intact and excluded a separate PostgreSQL Telegraf import command. Neither speeds up these write or query paths. |

See [dataset write modes and binary framing](dataset-wal.md). The binary
endpoint now handles the original UniFi schema, including nullable text,
signed counters, 32-bit port indices and floating-point power. For a
compatible profile, the clean rollback check covers legacy JSON logs,
mixed writer versions, pending binary WAL and direct commits. **Recover
and flush on the new writer before rollback.** An old binary cannot
replay a pending binary log or open a profile declaring new tag roles.
For native compact request bundles, follow the separate
[run format instructions](operations.md#changing-request-column-formats).

## Measurement conditions

All servers were local release builds on one Apple M4 Pro with Rust 1.98.1.
Each test used a new disposable store and loopback HTTP. The v0.4.0
binary came from a clean Git archive of the release, built with its own
lockfile. The [results file](optimization-results.json) contains individual
trials. Throughput below includes the final explicit database flush for
the dataset tests, except where a replay intentionally leaves a pending
window for crash recovery. A buffered acknowledgement alone can lose
recent rows on a crash. These native macOS measurements do not replicate
the earlier Linux container quota or filesystem, so use the paired
comparisons within this audit. Times and sampled memory vary with host load.

## Real UniFi replay

Reused the private 24-hour `usw_ports` export from the
[earlier replay](real-unifi-stress.md), with 63,250 anonymized observations.
No source database calls are in the timer. The seven columns, timestamps,
nulls, integer counters and power readings stayed intact. The legacy profile
has grouped rollups on the same three dimensions at five minutes and one
hour. The tagged variant also declares the keys for discovery and queries
through the tag aliases. Version 0.4.0 supports the legacy profile and JSON.
Only rows marked legacy JSON give a same-API release comparison.

Each trial uses a single writer, pre-encoded payloads and an explicit flush.
The larger batch cap splits the same input into two batches instead of
sixteen. Medians use five rounds at 4,096 and three at 50,000, varying
case order. Acknowledgement rate excludes final publication. Query columns
are medians of warm reads for one switch grouped by port and five-minute
bucket. The assembled groups were checked independently for counts, average
power and exact byte sums. Every trial reopens after a forced process stop
and matches the full raw row multiset. The durable cases also verify one
extra acknowledged batch after that stop.

| Batch cap | Build | Profile | Wire | Mode | Ack rows per s | Flushed rows per s | Raw ms | Rollup ms | Stored bytes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4,096 | v0.4.0 | legacy | JSON | buffered | 2,600,682 | 905,337 | 9.09 | 2.22 | 635,201 |
| 4,096 | new | legacy | JSON | buffered | 2,598,003 | 919,035 | 5.27 | 2.36 | 643,456 |
| 4,096 | new | tagged | JSON | buffered | 2,624,926 | 945,472 | 5.28 | 2.38 | 643,515 |
| 4,096 | new | tagged | BTC Zstd | buffered | 5,493,312 | 1,103,218 | 5.26 | 2.35 | 643,515 |
| 4,096 | new | tagged | BTC plain | buffered | 4,931,197 | 1,020,115 | 5.19 | 2.36 | 643,515 |
| 4,096 | v0.4.0 | legacy | JSON | wal | 335,956 | 249,790 | 9.12 | 2.16 | 635,259 |
| 4,096 | new | legacy | JSON | wal | 345,975 | 268,234 | 5.27 | 2.27 | 643,514 |
| 4,096 | new | tagged | JSON | wal | 345,659 | 263,578 | 5.07 | 2.23 | 643,573 |
| 4,096 | new | tagged | BTC Zstd | wal | 399,830 | 286,274 | 5.0 | 2.23 | 643,573 |
| 4,096 | new | tagged | BTC plain | wal | 395,746 | 287,535 | 5.18 | 2.37 | 643,573 |
| 4,096 | new | tagged | JSON | direct | 198,974 | 198,766 | 4.92 | 5.57 | 676,545 |
| 4,096 | new | tagged | BTC Zstd | direct | 203,382 | 203,144 | 5.07 | 5.79 | 676,545 |
| 4,096 | new | tagged | BTC plain | direct | 203,332 | 203,096 | 5.16 | 5.89 | 676,545 |
| 50,000 | v0.4.0 | legacy | JSON | buffered | 2,867,251 | 960,485 | 8.72 | 2.32 | 635,201 |
| 50,000 | new | legacy | JSON | buffered | 2,941,638 | 987,625 | 4.86 | 2.1 | 643,456 |
| 50,000 | new | tagged | JSON | buffered | 2,614,933 | 916,275 | 5.45 | 2.38 | 643,515 |
| 50,000 | new | tagged | BTC Zstd | buffered | 7,559,384 | 1,239,677 | 5.16 | 2.5 | 643,515 |
| 50,000 | v0.4.0 | legacy | JSON | wal | 1,261,036 | 613,711 | 9.13 | 2.62 | 635,258 |
| 50,000 | new | legacy | JSON | wal | 1,245,888 | 665,358 | 5.23 | 2.47 | 643,513 |
| 50,000 | new | tagged | JSON | wal | 1,269,352 | 679,448 | 5.15 | 2.36 | 643,572 |
| 50,000 | new | tagged | BTC Zstd | wal | 2,335,787 | 874,720 | 5.34 | 2.48 | 643,572 |
| 50,000 | new | tagged | JSON | direct | 751,856 | 748,893 | 5.02 | 2.64 | 644,078 |
| 50,000 | new | tagged | BTC Zstd | direct | 916,767 | 913,373 | 4.88 | 2.72 | 644,078 |

Small batches still pay the cost of synchronous publication. The larger
batches amortize it. Compressed column input saves JSON decoding and can
reuse the pre-encoded log payload. Direct commits publish the final blocks
on each acknowledgement and can create more fragments with a single
writer. They remain opt-in. The reported wire throughput excludes UniFi
client encoding. An actual exporter also has to get and encode the points.

### Recovery, retention and concurrent dashboard reads

| Profile | Build | Timed rows per s | Wall rows per s | Read ms | Peak sampled MiB | Restart to raw count ms | Bytes before stop |
| --- | --- | --- | --- | --- | --- | --- | --- |
| legacy | v0.4.0 | 269,388 | 263,119 | 6.58 | 35.6 | 103.85 | 12,243,691 |
| legacy | new | 277,884 | 271,115 | 6.39 | 35.8 | 76.29 | 8,757,737 |
| tagged | pre-audit | 272,013 | 265,624 | 8.41 | 34.6 | 110.44 | 12,243,750 |
| tagged | new | 279,081 | 272,198 | 6.55 | 37.6 | 83.74 | 8,757,796 |

Each row above uses the median of three runs of 14 shifted windows per
database. After loading one untimed window, two readers check the preceding
window as data arrives. The last window remains pending at process death.
The replay verifies all 885,500 rows, retires 63,250 rows while appending
a replacement window, restarts again and retries the same deletion. The
storage measurement here includes the uncheckpointed WAL and therefore
differs from final storage size. The tagged control is the saved pre-audit
metric-tags binary, since v0.4.0 lacks tagged dataset profiles.

## Four producers on a request-shaped dataset

The C++ fixture from the saved snapshot generates deterministic requests
covering 20 samplers and three locations. Each dataset row has a timestamp,
four text dimensions and seven signed counters. Four local writers each
send 50,000 rows per call. The timer includes encoding on the client,
backoff on HTTP 429, and the final flush. Input generation and query
checks are outside it. All counts, errors, duration totals and received
bytes are verified per sampler against the original fixture. Full-range
grouped query times cover all four aggregates. The three rounds at
4 million rows used three warm reads per trial.

| Build | Wire | Mode | Ack M per s | Flushed M per s | Stored MB | Grouped ms | 429 retries |
| --- | --- | --- | --- | --- | --- | --- | --- |
| v0.4.0 | JSON | buffered | 2.939 | 2.723 | 35.33 | 548.78 | 169 |
| new | JSON | buffered | 5.95 | 5.69 | 35.92 | 71.32 | 0 |
| v0.4.0 | JSON | wal | 1.91 | 1.835 | 35.34 | 552.76 | 0 |
| new | JSON | wal | 2.511 | 2.48 | 35.91 | 68.35 | 0 |
| new | JSON | direct | 3.407 | 3.406 | 35.98 | 69.7 | 0 |
| new | BTC Zstd | buffered | 9.152 | 8.401 | 35.91 | 70.79 | 0 |
| new | BTC Zstd | wal | 3.443 | 3.381 | 35.91 | 69.95 | 0 |
| new | BTC Zstd | direct | 4.485 | 4.483 | 35.98 | 68.66 | 0 |
| new | BTC plain | buffered | 11.277 | 10.308 | 35.9 | 71.35 | 39 |
| new | BTC plain | wal | 3.118 | 3.071 | 35.92 | 69.13 | 0 |
| new | BTC plain | direct | 5.092 | 5.09 | 35.98 | 70.12 | 0 |

The buffered baseline often hit the flush backlog limit. Throughput
includes that backoff. The new dense encoder spends less time comparing
compressed representations. This tradeoff increased stored bytes for
these datasets. Using the same schema and native JSON client isolates
the change in server behavior. The binary cases also change the client
and transport. The server accepted every batch by the end of each
trial, including retries. The raw measurements include each trial’s
retry count.

### At 100 million rows

The long run uses the same generator, four producers and 50,000 rows
per batch. The JSON WAL pair is one trial per build. The new column
transport uses two trials per mode. Each trial runs an initial and a warm
aggregate and verifies both. Values for two trials are midpoints.
The server was local on macOS, with a different storage and scheduling
environment from the earlier container benchmarks. There was no
concurrent reader during this load.

| Build | Wire | Mode | Ack M per s | Flushed M per s | Stored MB | Grouped ms | 429 retries |
| --- | --- | --- | --- | --- | --- | --- | --- |
| v0.4.0 | JSON | wal | 2.282 | 2.278 | 883.11 | 14270.78 | 153 |
| new | JSON | wal | 2.798 | 2.796 | 897.55 | 2204.53 | 0 |
| new | BTC Zstd | buffered | 9.096 | 9.08 | 897.45 | 2177.24 | 122.0 |
| new | BTC Zstd | wal | 3.61 | 3.607 | 897.56 | 2160.06 | 10.0 |
| new | BTC Zstd | direct | 4.776 | 4.776 | 899.45 | 2155.54 | 0.0 |

The compressed path saves client transfer bytes. It still synchronizes
a log record per acknowledged append with WAL enabled. Direct mode
can group overlapping requests. The buffered setting can acknowledge
before persistence. None of these measurements establishes that durable
and buffered throughput are generally equivalent.

## Native performance runs

The native comparison uses the separate run writer. Its POST rates omit
frame generation and sealing. These are checkpointed acknowledgements.
The baseline and untagged candidate receive the same native v1 requests.
The other two rows add five keys and 1,000 recurring series with reordered
IDs using native v2. Each trial sends ten million requests in 200 batches.
The dashboard covers 60 seconds. The harness verifies summary totals and
pooled P95, plus service counts, means and percentiles for tagged cases.

| Build | POST M per s | Stored MB | Seal ms | Live dashboard ms | Sealed dashboard ms |
| --- | --- | --- | --- | --- | --- |
| v0.4.0 | 11.1 | 73.95 | 78.93 | 5.79 | 6.06 |
| new untagged | 11.96 | 66.52 | 67.33 | 6.33 | 6.57 |
| new dynamic | 11.85 | 72.82 | 50.31 | 6.14 | 6.46 |
| new with rollups | 11.6 | 73.05 | 74.24 | 6.47 | 6.55 |

The pooled P95 remained 97 ms in all twelve trials. The concurrent
tag performance guard passed all four thresholds. A separate generic
rollup check with 864,000 rows used five pairs of warm reads per build.
Four-dimensional grouping took 268.38 to 265.06 ms raw and 10.17 to
10.31 ms from rollups, comparing v0.4.0 with the candidate. Projecting
two dimensions took 143.26 to 142.61 ms raw and 2.45 to 2.73 ms from
rollups. The single-dimension numeric improvements measured above
do not generalize to every query shape.

## Validation

The final local workspace run passed 393 tests with five ignored. A
separate no-default-features run covering the library and six integration
targets passed 282 with four ignored. The release-mode admission test
with 32 blocked writers also passed when run separately. Cross-version
WAL crash recovery and clean rollback passed for the release's original
dataset profile. Native runs passed recovery, coverage, backup and restore
checks with legacy output selected for the v0.4.0 reader. The new CI
job checks the original release commit independently of the older native
compatibility pin. These are local results on macOS.

## Reproduce

Use two absolute paths for the server binaries and a local anonymized
CSV as described in the [UniFi replay guide](real-unifi-stress.md).
Both servers were built with `cargo build --release --locked --bin breaktest-db`.
The C++17 fixture needs the Zstandard development headers and library.
Pass their include and library paths if they are outside the default
compiler search path. The Python encoder uses Python 3.14+ or the
`zstandard` module.

```sh
c++ -std=c++17 -O3 -DBT_COLUMNS_ZSTD -fPIC -shared tools/request_fixture.cpp -lzstd -o /tmp/bt-fixture.so
python3 tools/check_column_compatibility.py "$old" "$new"
python3 tools/bench_dataset_writes.py /tmp/bt-fixture.so "$old" "$new" --formats json zstd plain
python3 tools/bench_dataset_writes.py /tmp/bt-fixture.so "$old" "$new" --modes wal --formats json --rows 100000000 --rounds 1 --reads 1
python3 tools/bench_dataset_writes.py /tmp/bt-fixture.so "$old" "$new" --formats zstd --rows 100000000 --rounds 2 --reads 1
python3 tools/bench_unifi_columns.py "$csv" "$old" "$new" --modes buffered wal direct --formats json zstd plain --rounds 5 --reads 5
python3 tools/bench_unifi_columns.py "$csv" "$old" "$new" --modes buffered wal direct --formats json zstd --batch 50000 --rounds 3 --reads 3
python3 tools/bench_unifi_stress.py "$csv" "$old" "$new" --legacy-schema
python3 tools/bench_unifi_stress.py "$csv" "$tags_before" "$new"
python3 tools/bench_run_tags.py "$new" --baseline "$old" --cases untagged dynamic rollups --rotate --seconds 200
python3 tools/bench_run_tags.py "$new" --baseline "$old" --baseline-last --cases rollups dynamic untagged --rotate --seconds 200
python3 tools/bench_run_tags.py "$new" --baseline "$old" --cases dynamic untagged rollups --rotate --seconds 200
python3 tools/check_tag_performance.py "$new"
python3 tools/grouped_rollup_bench.py "$old" --pairs 5
python3 tools/grouped_rollup_bench.py "$new" --pairs 5
```
