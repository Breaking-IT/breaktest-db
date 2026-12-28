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

## Shared predicates and rollup-aware charts

The follow-up compares A (main at `bf6bb1a`), B (the original #44 at
`686f406` integrated with A, tree `124a3b1b`) and C (the revised code at
`9bb0621`). Use separate checkouts and build the default server with
`cargo build --release --locked --bin breaktest-db`. Set A, B and C to
absolute binary paths. The local machine used an Apple M4 Pro, 14 CPU
cores, 48 GiB RAM, macOS 27.3 and Rust 1.98.1. The Linux product
comparison used the Docker limits described above and Rust 1.100.1.

```sh
for rows in 3600 432000
do
  python3 tools/bench_resolution.py "$B" "$C" --rows "$rows" --pairs 15
done
for binary in "$A" "$B"
do
  python3 tools/bench_analytics.py "$binary" "$C" --rows 200000 --devices 4096 --ingest-pairs 5 --pairs 15
done
# In checkouts A B C C B A in order
python3 tools/tsbs/bench.py -scale 32 -queries 10
cargo test --locked --no-default-features --features generic --test aggregation four_conditional_ranks -- --ignored
```

The chart harness launches a fresh process for each case, records the
first request separately and alternates warm pairs. The OS page cache is
uncontrolled. Resident size is sampled at the end of each case with
`ps` and includes the server and allocator. It is not a peak or a direct
measure of vector size. In the 1,060,000-sample budget test one exact
vector uses 8,480,000 payload bytes. Four independent buffers need
33,920,000 bytes and correctly exceed 32 MiB. Sharing saves 75% of
the sample payload. Different normalized filters or target fields still
require separate buffers. Time to compile distinct predicates and their
comparison is bounded by the existing 64-output cap.

Each chart variant matched forced raw execution at its own selected
interval. The 432,000-reading chart changed from 120 to 300 seconds,
trading detail for fewer points and less raw work. Other paired queries
returned identical rows. With only 15 warm samples p95 and p99 both
select the maximum. These are exploratory timings, especially for
sub-millisecond requests.

The table labels ordinary, one, four and different refer to four ordinary
percentiles, one conditional percentile, four ranks with one condition
and four different conditions. Mixed combines count, average, maximum
and a percentile on one predicate. Unrelated uses different predicates.
## Sensor charts and conditions over 3600 rows

|Case|B p50 ms|C p50 ms|Paired change|B/C p95 ms|B/C p99 ms|B/C end RSS KiB|B/C raw blocks|B/C summary blocks|B/C rows|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|ordinary|0.315|0.303|-3.16%|0.878/0.472|0.878/0.472|6096/5888|1/1|0/0|1/1|
|one|0.349|0.360|+6.46%|0.597/0.615|0.597/0.615|5968/5984|1/1|0/0|1/1|
|four|0.487|0.370|-24.21%|0.916/0.622|0.916/0.622|6432/6272|1/1|0/0|1/1|
|different|0.462|0.469|-4.73%|0.714/0.598|0.714/0.598|6160/6272|1/1|0/0|1/1|
|mixed|0.461|0.422|-12.37%|0.601/0.585|0.601/0.585|5984/6256|1/1|0/0|1/1|
|unrelated|0.401|0.409|+2.01%|0.466/0.583|0.466/0.583|5984/6112|1/1|0/0|1/1|
|chart|0.266|0.249|-8.02%|0.343/0.44|0.343/0.44|5664/5760|1/0|0/1|30/12|
|group_chart|0.376|0.295|-20.75%|0.406/0.366|0.406/0.366|6064/6224|1/0|0/1|240/96|
## Sensor charts and conditions over 432000 rows

|Case|B p50 ms|C p50 ms|Paired change|B/C p95 ms|B/C p99 ms|B/C end RSS KiB|B/C raw blocks|B/C summary blocks|B/C rows|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|ordinary|8.713|8.701|-0.92%|9.292/9.097|9.292/9.097|14800/14816|56/56|0/0|1/1|
|one|11.819|11.706|-0.90%|12.808/12.12|12.808/12.12|14160/14160|56/56|0/0|1/1|
|four|24.638|11.437|-53.61%|26.095/12.097|26.095/12.097|35648/11616|56/56|0/0|1/1|
|different|19.067|17.754|-6.55%|19.762/19.008|19.762/19.008|37728/29968|56/56|0/0|1/1|
|mixed|23.365|16.849|-27.76%|23.923/18.12|23.923/18.12|14032/14496|56/56|0/0|1/1|
|unrelated|20.189|19.182|-4.95%|20.684/20.08|20.684/20.08|14080/12064|56/56|0/0|1/1|
|chart|3.733|0.924|-75.35%|4.017/1.069|4.017/1.069|9264/7616|56/0|0/5|3600/1440|
|group_chart|15.147|5.246|-66.08%|15.996/7.66|15.996/7.66|22288/17584|56/0|0/5|28800/11520|

## 200,000 readings, 4,096 devices

Against main, flush-inclusive throughput changed by -0.70% over five pairs. Warm HTTP latency changes across fifteen pairs were avg -21.63%, percentiles -22.00%, grouped +0.51%, stddev -22.33%, three_conditions -12.29%.

Against prior, flush-inclusive throughput changed by -1.61% over five pairs. Warm HTTP latency changes across fifteen pairs were avg +1.56%, percentiles -0.71%, grouped +2.13%, stddev +0.34%, three_conditions -12.62%.

## Native TSBS (two 32-host runs each, ten requests per family per run)

|Family|A p50 ms|B p50 ms|C p50 ms|C vs A|C vs B|
|---|---:|---:|---:|---:|---:|
|single-groupby-1-1-1|0.442|0.364|0.431|-2.43%|+18.49%|
|single-groupby-1-1-12|1.698|1.724|1.861|+9.56%|+7.90%|
|single-groupby-1-8-1|0.383|0.406|0.418|+9.21%|+3.05%|
|single-groupby-5-1-1|0.523|0.525|0.526|+0.45%|+0.15%|
|single-groupby-5-1-12|2.325|2.334|2.439|+4.89%|+4.50%|
|single-groupby-5-8-1|0.438|0.415|0.476|+8.76%|+14.78%|
|cpu-max-all-1|1.309|1.191|1.313|+0.33%|+10.26%|
|cpu-max-all-8|1.308|1.310|1.417|+8.39%|+8.21%|
|double-groupby-1|1.994|2.154|2.108|+5.68%|-2.17%|
|double-groupby-5|3.204|3.602|3.386|+5.67%|-6.00%|
|double-groupby-all|4.764|5.333|5.047|+5.95%|-5.37%|
|high-cpu-1|1.731|1.858|1.682|-2.82%|-9.45%|
|high-cpu-all|12.243|12.491|12.695|+3.69%|+1.63%|
|lastpoint|0.306|0.316|0.304|-0.80%|-3.88%|
|groupby-orderby-limit|2.153|2.349|2.233|+3.69%|-4.94%|

### Product decision after the revision

The 24-pair C vs A run changed embedded and server throughput by +0.04%
and +0.77%. Server live p95 changed by +0.66% and saved p95 by −1.63%.
The 16-pair mixed run showed +0.83% write, +3.37% live, +12.39% saved
and +0.49% analytical p95. No statistical alert fired. Keep the release
hold given the previous alerts, repeated positive mixed saved p95 and
slower TSBS families. The smallest single-groupby timing changed by
tens of microseconds. The raw threshold families do not directly call
the conditional path. Separate execution, scheduling and transport
costs on a dedicated runner before drawing causal conclusions. These
tests do not establish non-regression.

The full local suites passed 172 generic-only, 231 generic-server and 495
default tests. The added extreme-range and million-value budget checks
also passed independently. Platform passed 554 tests. BreakTest passed
53 on a fresh isolated spool after the stalled-receiver fixture missed
its disk-spill assertion during the first run. Clippy completed with
warnings including long function signatures. No schema, write format,
retention policy, default resolution or migration changed.
