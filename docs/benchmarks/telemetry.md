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
