# Historical telemetry validation

Baseline A is PR #44 at `12c76df`. B uses the engine at `22b01fb`. Later commits add tests, tools and documentation. Use two clean checkouts and matching locked release builds with default features. BASE should be an absolute path. All new stores are disposable.

```sh
(cd "$BASE" && cargo build --locked --release --bin breaktest-db)
cargo build --locked --release --bin breaktest-db
a="$BASE/target/release/breaktest-db"
b="$PWD/target/release/breaktest-db"
for fixture in "3600 12" "432000 12" "86400 900"
do
  set -- $fixture
  python3 tools/bench_history.py "$a" "$b" --rows "$1" --levels "$2" --pairs 31
done
python3 tools/study_frequency.py
for path in "$BASE" . . "$BASE"
do
  python3 "$path/tools/tsbs/bench.py" -scale 32 -queries 10
done
python3 tools/bench_analytics.py "$a" "$b" --rows 200000 --devices 4096 --ingest-pairs 5 --pairs 15
```

Local timing uses an Apple M4 Pro, 48 GiB and Rust 1.98.1. Product measurements use Linux ARM64 containers limited to four CPUs and 3 GiB with Rust 1.100.1. Use [the existing product harness](product-ci.md) substituting the two local builds and matching product profiles. The profile test uses 24 pairs and the mixed test uses 16 pairs of six seconds per binary with four workers, 50 ms batches, analytical reads and a two-second probe interval.

History compares four raw percentile measures with the same ranks from a grouped level by device and reading. B returns additional counts and IQR. Ordinary repeats identical raw measures without the optional level on either side. Dashboard compares four HTTP calls with one fused call on raw stores. The harness asserts every projected result matches and checks results again after consolidation. It alternates order after a first call, including HTTP, decoding and local scheduling. Fresh processes do not imply a cold OS cache. With 31 pairs, p99 is the slowest observed request. Ingestion and consolidation are single observations per fixture and include client overhead. File sizes include all store files immediately after flush. Payload sizes are compact JSON re-encodings.

## Design decisions and remaining experiments

* **State size.** Grouped counts reuse the durable summary format with no second publication protocol. For 12 repeated levels dense counters could cost only 96 bytes per group before metadata, but the schema permits sparse signed and unsigned 64-bit outliers. Dense arrays need checked span arithmetic, an overflow map and a persistent type/version before they can replace these general tuples. The current reader limits occupied keys. A separate per-field disk quota, multiple independent dimension sets and automatic selection for ordinary percentile requests remain open.
* **Approximation.** The offline experiment merges 100 chunks of 1,000 signed readings with 1% relative logarithmic bins. It needed 12, 2,304 and 10,000 bins for discrete, ten-decade and hundred-decade inputs. Maximum observed reconstruction error was 1% before capping. On this Python run log mapping and merging took 9.9–20.6 ms versus 1.7–3.9 ms for direct counts. These are prototype costs with different merge work. A 256-bin cap would require collapsing tails or rejecting both wide cases. DDSketch-style bins suit relative value accuracy with a defined range. KLL addresses rank error and t-digest targets tails with merge-order sensitivity. Neither was benchmarked here. Before exposing any of them, specify a separate approximation contract, versioned state and deletion rebuild policy, then test merge order and error across partitions. No sketch ships.
* **Statistics and windows.** IQR and exact distinct counts reuse integer frequencies. The current raw sample model has isolated bucket slots. Cross-bucket energy would need neighboring samples beyond the request, their nulls and evidence that retention left the boundary intact. Time-based moving windows need a separate elapsed-time option from existing row counts. Moving extrema need typed comparisons preserving adjacent large integers. Associated-value extrema need a persisted tie rule across compacted fragments. State durations, further moving functions and per-group top-k remain open.
* **Execution.** Fused panels share one query budget. Independent scales and filters need a way to partition scans without changing coverage or allowing a raw-only measure to invalidate retained panels. Hard cancellation would require I/O and decoder checkpoints, including specialized histograms. No per-panel worker pool or persistent query log was added. The existing grouped scanner caches dictionary codes and slots within a block. Broader caches must distinguish snapshot, deletion mask and deferred suffix. The existing 16-shard second-touch cache already admits projected columns up to 2 MiB under memory pressure checks. New cache layers require hit-rate and eviction measurements.
* **Inspection and operations.** Index roots give physical leaf counts but cannot separate compressed column, dictionary, endpoint or WAL sizes. An optional deep inspection needs a byte budget and resumable cursor pinned to a catalog. The current advisor uses masks and backlog, with no workload-based retention or codec changes. Automatic expiry needs a per-table watermark and a policy for late data and partially covered levels. Offline purge remains necessary because a read-only process can retain an earlier catalog and open its shard later. Process-local references cannot prove absence of those readers. Online reclamation needs cross-process leases and crash recovery.
* **Scope.** There is no new CLI, ingestion protocol, file format, threshold change or dedicated query language. No production data was used. The tests exercise existing recovery and interruption paths alongside new differential cases. Forced cancellation of blocked I/O, concurrent writes during consolidation, multi-process reclamation and a full comparison of sketch implementations remain unmeasured.

## Suggested release notes

Optional exact frequency tables for recurring integer measurements can answer historical percentile and heatmap requests from configured grouped levels. Irregular readings support step and linear integrals, weighted means and sparse derivatives. Related dashboard panels can share work, and embedded or HTTP readers can inspect committed streams. Existing datasets require no migration. Enabling a new grouped level requires replay into a new profile.

## Interpretation

Choose grouped frequencies for recurring discrete values under a tested storage budget. At 432,000 observations, four ranks required five summary blocks instead of 56 raw blocks. Warm p50 fell from 33.50 to 1.17 ms. The optional profile grew the highly regular compressed fixture by 2.26 times. With 900 levels per device per hour, consolidation still produced 84,865 summary rows for 86,400 readings. Physical file length grew about 56 times, ingest fell to 811k rows/s and rank queries slowed in every pair. Keep ordinary raw percentiles for these high-cardinality signals. The synthetic time and value patterns compress unusually well. Measure with real data before extrapolating storage ratios.

Dashboard scans fell from 224 to 56 raw blocks on the large fixture, with a corresponding reduction in response bytes. They still pay the cost of the slowest measure. The separate raw percentile control changed by less than 1% in each fixture. Some existing workloads slowed, including sensor standard deviation and several TSBS single-group cases.

Run `python3 tools/tsbs/bench.py -scale 32 -queries 10 -stages` for the diagnostic split. In a separate B run alongside local test compilation, high-cpu-all issued 20 HTTP calls for ten windows. The median decoded body total was 667,959 bytes per window. HTTP including service work took 70.5% of elapsed time, leaving 29.5% outside the HTTP calls including dictionary reconstruction. For high-cpu-1 the corresponding values were 1,831 bytes and 93.6% inside HTTP. For double-groupby-all they were 84,230 bytes and 84.6%. The threshold adapter requests every CPU column, splitting windows to fit the 100,000-row cap. Neither replacing this query with counts nor dropping columns preserves the workload. Decoder-only CPU and seek costs still need isolating before changing the raw scanner. The small TSBS changes below do not demonstrate a scan optimization.
## Paired query results

Numbers separated by a slash are A/B. The change is the median of within-pair changes. Block counts are sums across each set of HTTP requests.

| Rows | Query | First ms | p50 ms | p95 ms | p99 ms | Change | Slower pairs | Raw blocks | Summary blocks | Response bytes |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|3600|history|4.96/4.582|0.683/0.299|0.864/0.367|0.902/0.519|-56.28%|0/31|1/0|0/1|319/381|
|3600|ordinary|0.713/1.423|0.545/0.537|0.638/0.648|0.67/0.72|+0.70%|18/31|1/1|0/0|319/319|
|3600|dashboard|3.306/1.146|1.385/0.538|1.554/0.577|1.568/0.624|-61.12%|0/31|4/1|0/0|1260/500|
|432000|history|42.556/1.967|33.5/1.168|35.944/1.382|38.792/1.408|-96.51%|0/31|56/0|0/5|668/981|
|432000|ordinary|33.902/34.597|34.021/33.838|35.415/34.796|36.161/36.025|-0.19%|14/31|56/56|0/0|668/668|
|432000|dashboard|74.894/39.013|74.61/39.76|79.2/40.765|80.663/41.598|-47.04%|0/31|224/56|0/0|2574/1010|
|86400|history|9.694/16.118|6.555/14.093|7.211/15.7|7.279/16.189|+114.23%|31/31|11/0|0/15|352/438|
|86400|ordinary|6.953/6.963|6.57/6.561|7.191/7.029|7.395/7.6|+0.09%|16/31|11/11|0/0|352/352|
|86400|dashboard|16.724/7.966|14.741/7.723|15.81/8.361|16.744/8.708|-47.61%|0/31|44/11|0/0|1286/524|

## Write and storage tradeoffs

Three numbers give A raw, B raw and B grouped. Open includes process creation, readiness polling and status. Consolidation is on B grouped.

| Rows | Levels per device | Bytes/reading | Rows/s | Flush ms | Open ms | Consolidate ms | Summary rows |
|---:|---:|---:|---:|---:|---:|---:|---:|
|3600|12|0.273/0.273/0.609|154968.123/142769.804/144258.222|15.875/16.614/17.427|69.296/66.327/66.856|14.71|52|
|432000|12|0.07/0.07/0.158|2238105.692/2192916.121/2149194.473|13.756/16.071/20.953|66.093/63.082/64.39|53.41|6240|
|86400|900|0.073/0.073/4.141|1443359.805/1348408.415/810584.188|14.456/15.73/62.613|66.675/64.148/60.612|90.19|84865|

## Irregular sensors

For 200,000 readings from 4,096 devices the median flush-inclusive throughput change was 0.12% over five pairs. Warm HTTP latency changes across fifteen pairs were avg +1.15%, percentiles +1.00%, grouped +0.74%, stddev +6.38%, three_conditions -13.16%.

## Native TSBS

Two 32-host runs each, ten requests per family per run. Changes compare pooled medians.

|Family|A p50 ms|B p50 ms|B vs A|
|---|---:|---:|---:|
|single-groupby-1-1-1|0.381|0.393|+3.18%|
|single-groupby-1-1-12|1.763|1.686|-4.36%|
|single-groupby-1-8-1|0.348|0.326|-6.10%|
|single-groupby-5-1-1|0.471|0.511|+8.34%|
|single-groupby-5-1-12|2.436|2.370|-2.73%|
|single-groupby-5-8-1|0.428|0.459|+7.19%|
|cpu-max-all-1|1.348|1.260|-6.52%|
|cpu-max-all-8|1.410|1.283|-9.01%|
|double-groupby-1|2.094|2.030|-3.09%|
|double-groupby-5|3.346|3.299|-1.42%|
|double-groupby-all|4.972|4.852|-2.42%|
|high-cpu-1|1.687|1.663|-1.43%|
|high-cpu-all|12.035|11.845|-1.58%|
|lastpoint|0.297|0.305|+2.66%|
|groupby-orderby-limit|2.176|2.092|-3.86%|

## Native release comparison

Paired median changes are relative to the baseline. Higher throughput is better. The other metrics favor lower values. An alert requires a one-sided sign test with family-wise significance 0.05 across both modes (Bonferroni). Live RSS in either mode and embedded peak memory also require a paired median increase above 5%. Bundle size has a 0.1% margin. A pass does not establish equivalence.

| Mode | Measure | Baseline | Candidate | Paired change | Slower pairs | Alert |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| embedded | peak_rows_s | 4,550,802.551 | 4,497,604.767 | -0.37% | 13/24 |  |
| embedded | rows_per_s | 3,659,719.992 | 3,700,236.717 | +2.10% | 7/24 |  |
| embedded | ingest_cpu_ms | 16.856 | 16.586 | -1.75% | 4/24 |  |
| embedded | cpu_ms | 68.089 | 68.055 | -0.33% | 11/24 |  |
| embedded | live_rss_mib | 25.311 | 24.279 | -4.70% | 3/24 |  |
| embedded | peak_mib | 29.426 | 28.475 | -3.20% | 3/24 |  |
| embedded | live_p95_us | 45.000 | 46.000 | -3.44% | 10/24 |  |
| embedded | query_p95_us | 385.500 | 391.500 | -0.24% | 11/24 |  |
| embedded | seal_ms | 13.279 | 13.222 | -0.01% | 12/24 |  |
| embedded | bundle_bytes | 125,219.500 | 125,220.000 | +0.00% | 12/24 |  |
| server | peak_rows_s | 3,417,864.700 | 3,421,259.150 | +2.05% | 6/24 |  |
| server | rows_per_s | 2,730,841.651 | 2,709,723.111 | +0.43% | 10/24 |  |
| server | ingest_cpu_ms | 16.691 | 16.549 | -0.80% | 7/24 |  |
| server | cpu_ms | 69.356 | 70.112 | -0.56% | 10/24 |  |
| server | live_rss_mib | 20.566 | 19.787 | -4.86% | 5/24 |  |
| server | peak_mib | 24.812 | 24.283 | -1.98% | 7/24 |  |
| server | live_p95_us | 255.521 | 247.416 | -2.29% | 10/24 |  |
| server | query_p95_us | 806.021 | 822.916 | +3.58% | 16/24 |  |
| server | seal_ms | 15.517 | 15.435 | -0.03% | 11/24 |  |
| server | bundle_bytes | 125,224.000 | 125,225.000 | +0.00% | 14/24 |  |

### Concurrent ingestion, charts and grouped reads

Positive changes mean slower requests. Review uses a one-sided paired sign test with a 5% family-wise error rate over four latency measures.

| p95 (ms) | Baseline | Candidate | Paired change | Slower pairs | Alert |
| --- | ---: | ---: | ---: | ---: | --- |
| batch_p95_ms | 4.625 | 4.354 | -5.98% | 7/16 |  |
| live_p95_ms | 1.804 | 1.379 | -16.67% | 6/16 |  |
| saved_p95_ms | 0.586 | 0.737 | +23.76% | 9/16 |  |
| analytical_p95_ms | 21.839 | 22.152 | +1.82% | 11/16 |  |

## Verification and release risk

The final local suites passed with 181 generic-only tests, 240 generic-server tests and 503 default tests. The ignored million-row shared distribution budget case passed separately. Go adapter tests passed. Generic Clippy completed with 31 library warnings. A new consolidation test initially asked a yearly fixture to compact a monthly period. It now creates a monthly partition explicitly. All tests used disposable stores.

The BreakTest integration and library selection passed 53 tests, using the same disposable writer compatibility fixture as #44. The platform chart and native real-time selection passed 554 tests. No product sources or dependency pins were changed in either product checkout.

The local profile and six-second mixed tests raised no paired statistical alerts. Saved p95 still rose in both cases. In the mixed run, five saved queries per fresh process make p95 the maximum of those five reads. They run after sealing in a new process. They do not measure an active writer contending with the saved reader.

The x86 [release comparison on b6e4123](https://github.com/Breaking-IT/breaktest-db/actions/runs/52283943347/job/161691974614) failed on server live RSS against 55596d9, up 6.22% with 20 of 24 pairs higher. [PR #44 had the same alert](https://github.com/Breaking-IT/breaktest-db/actions/runs/52281358319/job/161683491272) at +5.49%. Those separate runner observations cannot establish an incremental effect from this PR. Keep both drafts out of a release pending memory attribution and saved latency review.

### Saved-reader follow-up

Repeat the mixed command with `--saved-passes 40`, retaining 16 alternating pairs. Each process reads 200 saved windows and verifies each sweep against the first. The median of paired changes and the median latencies summarize different distributions.

| p95 (ms) | A median | B median | Paired change | Slower pairs |
|---|---:|---:|---:|---:|
| First five saved reads | 0.694 | 0.735 | +15.91% | 11/16 |
| All 200 saved reads | 0.503 | 0.526 | +2.45% | 11/16 |
| Writes | 4.615 | 4.128 | −12.50% | 3/16 |
| Live | 1.970 | 1.597 | −17.90% | 6/16 |
| Analytical | 22.117 | 22.409 | +1.19% | 10/16 |

The larger positive change was concentrated in the initial sweep. The combined measure includes that sweep. Neither is proof of a specific cache or startup cause. The standard four-measure test raised no alert. Keep the first sweep visible in subsequent runs and measure time opening a sealed bundle separately from chart execution before changing the reader.
