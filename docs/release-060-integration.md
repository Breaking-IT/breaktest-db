# Integrating the 0.6.0 release

The starting commit was `80f9786`. The uncommitted project files were saved locally at `6043761` before integration. The full checkpoint includes local benchmark artifacts and is intended for local recovery only. No running service or archived store was upgraded.

## Commit audit

[Audit ledger](release-060-audit.csv) lists every non-merge commit in `80f9786..v0.6.0`, including full IDs. Integration used the tagged tree `4634a5b` as its base so that the 98 merge commits and their conflict resolutions are included too.

For each of 224 commits, the audit compared each touched path's post-commit blob with the final release, then compared the release blob with both the checkpoint and the integrated tree. A deletion that remains deleted counts as retained. Area labels come from commit subjects. The comparison measures file contents. A later edit to a file can leave an earlier fix intact, so these counts do not measure missing fixes or prove semantic equivalence.

* 151 commits touched at least one release file absent from the checkpoint.
* Another 72 touched files whose contents differed. One had no outstanding path differences.
* The checkpoint lacked 233 of the 437 release paths. Integration preserves all 437, including 401 byte-identical files. The ledger lists the remaining paths for review.

## Durability and compatibility

* The release owns WAL replay, grouped publication, checkpoint rotation, receipts, version checks, retention, repair, compaction, schema evolution and restore. This includes the changes in `5454f4e`, `cb2b48e`, `fa6b0ef`, `90090f9` and subsequent updates. No new fields are serialized into the disk index.
* SQL and native JSON share dataset ownership. Database namespaces use separate writer keys per table. The release handles calendar queries, maintenance and advanced rollups. SQL and the extended native query operators retain their analytical reader. Both readers use the published shard names. The analytical reader verifies historical and masked leaves before padding or filtering, skips fully removed leaves and separates cache entries by visible contents.
* The run reader keeps release coverage checks, the optional IPC timeout, early termination for bounded numeric scans, short integer decoding and bounded group accumulation. Bundle publication waits for the checkpoint worker even if summary creation panics. File and directory syncs remain enabled.
* SQL namespace JSON aggregates retain 0–1 percentile fractions. On the legacy dataset route integer percentages retain the release interpretation. Use a floating-point fraction such as 0.95 for the fractional form.
* The release and extended planners remain separate. New query operators need coverage on both paths. Partially deleted analytical blocks can incur a decode and re-encode until compacted.

## Verification

The full Rust test run used `cargo test --locked --features studio,pgwire,parquet-export,influx-native --lib --tests --no-fail-fast -- --test-threads=4`. 624 passed and 6 were ignored. Additional checks compiled tests and examples with defaults disabled for the featureless, generic, server plus generic, SQL and Studio configurations.

The cross-version harness `tools/recovery_compat.py` used an independently built v0.6.0 binary as the previous writer and reader. Recovery, replay coverage, v2 and reconstructed v1 restore passed in both directions. The bounded generation append, rollback and restore check passed. All fixtures were temporary. The Studio and JavaScript tests including DuckDB Parquet validation, Python client tests, Go InfluxQL tests and performance-report tests passed.

## Local embedded measurements

The same 75,000-request example ran on macOS in both builds, with Studio enabled and release LTO disabled for both. The checkpoint used `schema_bench` and the integration used the identical driver saved as `embedded_bench`. The release's own `schema_bench` is unchanged. Set `BT_BENCH_AGGREGATES=1` and `BT_BENCH_GROUPED=1`, then repeat with `BT_BENCH_LIVE_SQL=1` for the concurrent case. Seven alternating pairs followed one warm-up pair per mode. Values are medians, with concurrent SQL latency pooled across four requests per run. Payload and result hashes matched. CPU counters returned zero on this host and are omitted.

| Metric | Checkpoint | Integrated |
| --- | ---: | ---: |
| Ingestion, million rows/s | 4.724 | 4.582 |
| Live read p95, µs | 21 | 29 |
| Seal, ms | 67.09 | 77.70 |
| Sealed raw p50 / p95, µs | 452 / 565 | 453 / 535 |
| Aggregate, µs | 636.50 | 520.21 |
| Grouped, µs | 1378.67 | 1397.71 |
| Live RSS, MiB | 21.95 | 21.80 |
| Bundle, bytes | 54,864 | 53,396 |
| Concurrent SQL, µs | 743.11 | 521.96 |
| Ingestion during SQL, million rows/s | 4.679 | 4.709 |
| Live RSS during SQL, MiB | 23.75 | 22.36 |

These were the pre-optimization local measurements. The [Linux follow-up](benchmarks/durable-query-replay/README.md) covers sealing, live tail latency, crash recovery and the 10M and 100M replays.
