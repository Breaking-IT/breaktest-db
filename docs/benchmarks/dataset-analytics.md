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
