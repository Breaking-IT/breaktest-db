# Generic analytics experiment

The baseline combines main at `705095a` with #40 at `8f19ced`, #41 at
`6fea387`, #42 at `b1d396e` and #43 at `b7ce83a`. Its Git tree is
`f5c56dc1a0817f7e32f93836792e55a8372a67b1`. Build both revisions
with the same compiler, release profile and default features. Run the
following from the candidate checkout with `BASE` set to the absolute
path of the baseline checkout.

```sh
(cd "$BASE" && cargo build --locked --release --bin breaktest-db)
cargo build --locked --release --bin breaktest-db
for fixture in "2000 4" "200000 16" "1000000 4096"
do
  set -- $fixture
  python3 tools/bench_analytics.py "$BASE/target/release/breaktest-db" \
    target/release/breaktest-db --rows "$1" --devices "$2" --ingest-pairs 8 --pairs 21
done
# Run in each checkout in baseline, candidate, candidate, baseline order.
python3 tools/tsbs/bench.py -scale 32 -queries 12
```

The HTTP harness uses fresh temporary continuous datasets, irregular
millisecond timestamps, recurring signed integer sensor readings and
nulls. It includes client-side row generation, encoding, transport and
flush in ingest time. It records file lengths after flush and the first
request separately from alternating warm pairs. The OS page cache is
uncontrolled. Queries include response decoding. Every measured pair
checks result equality. The three-condition test compares one request
against three separate filtered reads on an unchanged dataset. The
first implementation copied each predicate value and was 25% slower
on a million rows. The revised path matches borrowed bytes as the
column is decoded. These are local observations, with no CI thresholds
derived from them.

## Scope decisions

- Reuse the current planner's complete interiors, raw boundary replay,
  FIRST/LAST handling and deferred suffixes. A mixed percentile and
  average still reads raw data once. Splitting them would add a second
  read and complicate exact floating-point order.
- Use one aggregate request for multiple conditions on the same grouping.
  Independent batch queries and a typed streaming cursor need a shared
  admission budget and explicit snapshot lifetime. The existing columnar
  format and raw top-k already cover compact responses and row extrema.
- Keep exact nearest-rank selection. Persisted histograms or sketches
  need versioned merge, deletion, backfill, recovery and retention rules
  plus cardinality measurements. No approximation or new write cost is
  justified by the raw-query results. Time-weighted interpolation across
  gaps and counter resets needs a separate contract.
- Avoid a result cache, new codecs and automatic lifecycle policies.
  These experiments do not establish reuse rates, compression wins or
  safe expiration coverage. The catalog preview recommends only known
  adaptive candidates. Legacy readers and backups do not hold leases,
  so online purge remains unsafe.
- Fixed per-series chart budgets avoid a cardinality pre-scan. Output
  limits still reject excessive dimensions. No visual sample thinning,
  cross-level rollup rewrites, new worker pool or automatic retention.

## Suggested changelog

Add conditional measures, sample and population statistics, bucket
windows, chart point budgets, plan-only aggregate previews and read-only
adaptive maintenance estimates. Speed up full-span integer reductions
and ungrouped sample reads. No storage migration or new configuration.

## Measurements on Apple silicon

These macOS default-feature release builds used Rust 1.98.1. Numbers
are median paired percentage changes in elapsed time, excluding the
first request. Negative latency changes are faster. Ingestion reports
throughput, where positive is faster. The grouped sensor query uses an unconstrained device key.

| Rows / devices | Average | Four percentiles | Stddev | Grouped stddev | Three conditions | Ingest rows/s |
|---|---:|---:|---:|---:|---:|---:|
| 2,000 / 4 | −0.40% | −2.68% | −4.50% | +1.79% | −55.07% | −2.92% |
| 200,000 / 16 | −28.64% | −22.21% | −24.33% | +0.59% | −5.44% | −2.10% |
| 1,000,000 / 4,096 | −30.59% | −23.13% | −23.41% | −0.33% | −5.34% | +0.61% |

The million-row warm median fell from 4.40 to 3.02 ms for average, 28.06
to 21.53 ms for four percentiles, and 41.39 to 39.02 ms for three
conditions. File lengths were unchanged at all three scales. Eight
ingestion pairs are insufficient to resolve small differences including
the two slower cases. This change does not modify the write path.

Native TSBS over 32 hosts and 276,480 rows used identical request and
fixture fingerprints across both builds. Warm median high-cpu-all went
from 13.11 to 12.52 ms, high-cpu-1 from 1.81 to 1.67 ms and
double-groupby-all from 5.11 to 4.93 ms. The slowest relative change
was groupby-orderby-limit at 2.37 to 2.41 ms (+1.8%). These 24 warm
observations per family preceded the optional conditional labels. Most
of those queries do not exercise the new measures. Do not extrapolate
small differences to larger scales or to InfluxQL.

The initial mixed test with concurrent writers and charts raised an
alert on grouped analytical p95 (+2.90%, slower in 13 of 16 pairs).
It exposed redundant allocation of fixed grouping keys in the fallback
scanner. An experimental build tested those predicates on dictionary entries
before materializing the surviving groups. Its analytical p95 improved
32.11%, but write and chart p95 rose 34.29% and 63.38% respectively.
The fixed cadence makes contention sensitive to timing. This is not
evidence of a specific scheduling cause. The experiment was discarded.
Shared builds retain the existing multi-key scan policy.

## Product checks and merge decision

**Hold for mixed-workload investigation.** Local Linux ARM64 release
measurements used four CPUs, 3 GiB and the integrated baseline above.
On 24 paired product profiles, embedded throughput rose 1.68% and
server throughput rose 0.59%. Server live p95 fell 2.32% and saved p95
rose 1.29%. The product profile checker raised no alerts.

Use the [product harness](product-ci.md) for a more demanding workload.
The following example assumes release builds in BASE and CANDIDATE
with server and embedded binaries and the same generated HTTP profile.

```sh
for passes in 1 12
do
  python3 tools/sustained_run_bench.py "$BASE/server" "$CANDIDATE/server" \
    "$BASE/embedded" "$HTTP_PROFILE" --workers 4 --batch-ms 50 --seconds 6 \
    --pairs 16 --analytical --probe-every 2 --saved-passes "$passes" > "mixed-$passes.json"
  python3 tools/product_comparison.py --mixed "mixed-$passes.json"
done
```

| Saved reads per store | Write p95 | Live p95 | Saved p95 | Grouped analytical p95 |
|---|---:|---:|---:|---:|
| 5 | −6.69% | +1.88% | +18.61% | −4.09% |
| 60 | +29.44% | +0.17% | +13.03% | +3.21% |

Each row is a separate 16-pair experiment on the same binaries. The
second triggered alerts on writes and grouped reads (14 of 16 slower
pairs for each). The extra saved reads occur after ingestion, so they
do not by themselves explain that difference. Both runs passed digest
checks. Pooling first-pass reads across 32 pairs gives +24.02% saved
p95, +8.03% writes, +1.88% live and +0.20% analytical. The pooled sign
test raised no alerts, which does not establish equivalence. Isolate
the query changes on a dedicated runner and verify tail latency before
adopting these changes on shared servers.
