# Dynamic tag performance

With 1,000 recurring series and reordered tag IDs, the candidate sustained
11.47 million requests/s. That was 35.3% above the previous tagged build
and within 1.5% of the same candidate without tags. The original untagged
engine reached 10.48 million/s. Series creation remains more expensive
than reuse. Use tags for repeated dimensions and sparse metadata for
unique IDs. See [settings and compatibility](run-tags.md).

These are local measurements on one Apple M4 Pro with Rust 1.98.1.
[Raw measurements](dynamic-tags-results.json) cover the original untagged
engine `0f76c2c`, previous tagged build `2b6f469` and candidate `14154b1`.
The [UniFi replay](dataset-tags-benchmark.md) covers a separate dataset
ingestion path. All results below use synthetic native request batches.

## One writer with live dashboard reads

Five rounds rotate the case order. Each case uses a fresh temporary
store and a single local HTTP writer. Ten million requests arrive in
200 checksummed plain batches of 50,000. Each batch represents one second.
A reader checks 20 two-second summaries and, when tagged, also checks
the grouped counts for ten services. All counts must match. Values below
are medians across the five runs. POST throughput uses summed call time.
Wall throughput includes generating checksums and waiting for background
reads. The common query time excludes the extra tag query. RSS is sampled
during reads and can miss peaks.

Plain has 100 samplers. Tagged cases split each sampler across ten cohorts
with five tags per series. Stable uses fixed dictionary IDs. Permuted
rotates cohort assignments between batches while retaining the same set of
series. Churn cycles eight disjoint dictionaries totaling 8,000 series.
Each rollup groups by service at one-second resolution and retains success
for exact error counts. Compact enables dense request payload columns.

| Build | Workload | POST M/s | Wall M/s | Live summary ms | Peak RSS KiB |
| --- | --- | ---: | ---: | ---: | ---: |
| Original | plain | 10.481 | 8.892 | 0.633 | 110,656 |
| Candidate | plain | 11.311 | 9.446 | 0.639 | 100,464 |
| Previous | stable | 8.448 | 7.455 | 0.640 | 105,888 |
| Candidate | stable | 11.398 | 9.598 | 0.637 | 98,016 |
| Previous | permuted | 8.478 | 7.491 | 0.619 | 99,840 |
| Candidate | permuted | 11.471 | 9.657 | 0.637 | 98,976 |
| Previous | churn | 8.267 | 7.311 | 0.622 | 124,656 |
| Candidate | churn | 9.477 | 8.204 | 0.626 | 130,160 |
| Previous | permuted + rollup | 7.565 | 6.775 | 0.653 | 94,112 |
| Candidate | permuted + rollup | 10.597 | 9.080 | 0.647 | 97,392 |
| Candidate | permuted + compact | 11.467 | 9.654 | 0.632 | 98,080 |
| Candidate | permuted + rollup + compact | 10.519 | 9.007 | 0.638 | 93,392 |

Round five slowed down across several cases. The candidate with permuted
IDs ranged from 8.41 to 11.52M/s and the original plain build from 8.37
to 10.53M/s. All runs are included. The small differences between the
candidate's plain and recurring-tag cases are within the observed variation.

## Every batch adds new series

Forty batches create 40,000 distinct series across two million requests.
This separate five-round test has four concurrent reads per run. It stays
within default tag limits. The plain reference has no custom dimensions.

| Build | Workload | POST M/s | Wall M/s | Live summary ms | Peak RSS KiB |
| --- | --- | ---: | ---: | ---: | ---: |
| Original | plain | 9.933 | 8.303 | 0.718 | 79,600 |
| Previous | fresh | 5.538 | 5.048 | 0.611 | 165,344 |
| Candidate | fresh | 6.166 | 5.575 | 0.619 | 176,256 |
| Previous | fresh + rollup | 1.548 | 1.511 | 0.662 | 167,632 |
| Candidate | fresh + rollup | 5.378 | 4.933 | 0.631 | 180,144 |

The projected rollup improves 3.47× when the dictionary grows every batch.
Raw ingestion improves 11.3% but still falls well short of untagged throughput.
Fresh series incur admission, indexing and allocation costs. Sampled memory
also rises. The fixed-size cache cannot eliminate those costs.

## Storage and query accuracy at 100 million requests

Each case below ran once with 2,000 batches cycling through 16 timing
fixtures, permuted cohorts and a 2% slow tail. Each query reports the median
of three warm reads after one initial call. The dashboard covers 60 seconds.
Grouped and filtered queries cover the entire sealed run. A Python reference
independently checks counts, errors, means and interpolated P95 and P99 live
and sealed, including a sealed single-service filter. Every pooled P95 was
97 ms. Small timing differences can reflect host load.

| Build | Store bytes | Live dashboard ms | Sealed dashboard ms | By service ms | One service ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 739,047,515 | 6.331 | 5.925 | — | — |
| Previous | 801,940,304 | 6.505 | 6.075 | 539.201 | 59.783 |
| Previous + rollup | 804,234,710 | 6.125 | 5.983 | 14.875 | 4.788 |
| Candidate | 801,943,029 | 6.367 | 6.187 | 379.356 | 55.094 |
| Candidate + rollup | 804,232,082 | 6.362 | 6.222 | 14.921 | 4.760 |
| Candidate + compact | 727,687,437 | 6.402 | 6.128 | 380.091 | 54.676 |
| Candidate + rollup + compact | 729,981,917 | 6.462 | 6.197 | 15.069 | 4.889 |

Whole-range raw grouping now uses direct counters for durations from
0 through 255 ms for up to 1,024 selected groups. Longer durations and
negative values retain the exact general histogram. The 100M-row raw
service query fell from 539 to 379 ms. Before this final change it took
566 ms. Other bucketed queries retain their existing accumulation path.

With 100M requests, default tagged storage is 8.5% larger than the original
plain store. Compact storage is 1.5% smaller than that plain store, or 1.2%
smaller with service rollups enabled. The default layout preserves the
earlier column encoding. Compact uses a
new encoding for fully populated byte counts and latency. It requires updated
readers and remains opt-in. Raw timing scans still read series, timestamp
and elapsed columns. Narrow projected rollups provide the largest query gain
for aligned ranges.

## What changed

* The decoder borrows validated wire strings and moves one-to-one tag sets
  directly into keys. Repeated dictionaries resolve by exact series and
  tag bytes. Mappings become usable only after admission. The server skips
  cache construction for eight batches after repeated misses.
* Chart counters share sampler and location across tag variants. A single
  location can use the existing elapsed totals. Hot histogram buckets use
  direct counters with exact sparse overflow.
* Value limits are checked on the incoming delta. Live postings extend in
  place when no reader holds an old snapshot. Projected rollups resolve only
  the new suffix and compare actual values even on hash matches.
* The companion BreakTest writer at `a56d234c` probes up to four adjacent
  cache entries. Eight interleaved release runs per version, each reporting
  a median of nine two-million-row samples, measured 17.49 to 13.90 ns/row
  for 100 rotating prepared labels. Untagged measured 12.29 to 12.18 ns/row
  and static labels 12.17 to 13.18 ns/row. These isolate label collection
  and exclude JavaScript, transport and server time.

In a separate five-round trial with eight disjoint dictionaries, rebuilding
the cache on every miss gave 8.61M/s and backing off gave 9.06M/s.
Before incremental indexing, deferring index construction to queries reached
6.72M/s for all-new series without rollups. Maintaining an active index on
writes costs some of that gain while avoiding repeated full index builds.
We kept sampler-based block ordering to preserve filtered query pruning.
The producer also tested a JavaScript label intern table and left it out
because high churn became slower.

## Reproduce

Build the three DB revisions separately using
`cargo build --release --bin breaktest-db`. Set the three shell variables
to absolute binary paths. Run from the candidate checkout.

```sh
python3 tools/bench_dynamic_tags.py "$original" "$previous" "$candidate"
python3 tools/bench_dynamic_tags.py "$original" "$previous" "$candidate" --fresh
python3 tools/bench_run_tags.py "$previous" --baseline "$original" --cases dynamic rollups --seconds 2000 --repeats 3 --rotate
python3 tools/bench_run_tags.py "$candidate" --cases dynamic rollups --seconds 2000 --repeats 3 --rotate --compact
python3 tools/bench_run_tags.py "$candidate" --cases dynamic rollups --seconds 2000 --repeats 3 --rotate
```

Run the producer measurement from each BreakTest checkout with
`cargo test --release -p bt-writer-db bench_tag_collection -- --ignored --nocapture`.
The prior writer revision was `052df30f`.
