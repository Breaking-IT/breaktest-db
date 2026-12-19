# Historical deletion measurements

## Forced sparse compaction with recompression

The original forced rewrite grew the four affected shards by 153,483 bytes relative to the masked snapshot. A frame inspection showed that the second column of four-column frames alone grew by 122,296 bytes. This includes raw container names and grouped summary counts. Deleting occasional rows changes regular timestamp strides and repeated sequences. The replacement summaries and filesystem allocation also affect comparisons with the original fixture.

The updated forced path tries zstd level 6 for each surviving column frame and retains the smaller representation. Three local runs used fresh copies of the 50M fixture below. Each deleted 5,040 rows, repaired summaries, compacted and purged. Shards fell from 65,768,633 to 50,020,044 bytes. Recompression saved 15,897,825 bytes relative to the new frames before recompression. Most of the gain comes from stronger compression of existing data, so repeating the same operation will have diminishing returns.

Median allocated space including the catalog was 65,728,512 bytes initially, 69,922,816 with masks and 52,936,704 after purge. That recovers 12.20 MiB against the original and 16.20 MiB against the masked snapshot. Median forced compaction took 5.88 s plus 14 ms for purge. The old forced path took 3.50 s in a separate baseline trial. The flush lock stays held longer. Prefer adaptive mode during normal ingestion.

| Query | Masked ms | After purge ms |
|---|---:|---:|
| Full summary count | 2.12 | 1.94 |
| Per-host min/max chart | 0.82 | 0.83 |
| Full raw count | 131.60 | 100.84 |
| Full raw minimum | 776.49 | 648.40 |

These are medians of three per-run medians after one warm-up, with 21 summary or five raw queries per run. Both summary queries used zero raw blocks. The harness checks identical answers before and after. The 0.01 ms chart difference falls within run-to-run variation. Other datasets, disks and concurrent loads can behave differently.

Run `python3 tools/delete_bench.py --reclaim "$scratch/roll"` three times after creating the fixture below.

## Rollup repair, raw retention and reclamation before recompression

These measurements use the updated deletion engine and BTCONT03 catalogs. Each cell is a median of three independent local HTTP trials. The 50M-row fixture starts in January 1970, covers four monthly partitions and adds five-minute global and per-host summaries of usage. Its initial allocated size was 65,728,512 bytes. The predictable inputs compress well. The benchmark measures engine costs on a narrow synthetic table, without production traffic.

```sh
cargo build --locked --release --bin breaktest-db --example delete_fixture
scratch=$(mktemp -d)
target/release/examples/delete_fixture "$scratch/roll" 50000000 rollups
for run in 1 2 3; do
  python3 tools/delete_bench.py --maintenance "$scratch/roll" > "$scratch/run$run.jsonl"
done
```

The sparse case matches 90 infrequent container names. The numeric case selects usage ≥ 90 in a 500,000-row interval. January expiry selects the first 31 days. Half selects the first 25M samples and cuts through one five-minute bucket.

| Operation | Raw matches | Summary fragments removed | Summary rows written | Preview ms | Repair within preview ms | Commit ms |
|---|---:|---:|---:|---:|---:|---:|
| Sparse cascade | 5,040 | 8,109 | 8,064 | 1,630.78 | 595.93 | 53.18 |
| Numeric cascade | 50,050 | 4,368 | 4,342 | 103.33 | 74.28 | 27.34 |
| January cascade | 13,392,000 | 116,727 | 0 | 101.20 | 9.76 | 20.54 |
| January raw_only | 13,392,000 | 0 | 0 | 89.78 | 0.005 | 59.39 |
| Half cascade | 25,000,000 | 217,898 | 13 | 185.63 | 23.85 | 18.60 |

A single corrected group can replace several old fragments. Sparse repair staged 70,979 compressed bytes. Half rebuilt just one global row and twelve host rows. The raw_only count remained 50M with automatic rollups and fell to 36,608,000 when reading raw samples. Commit timings include filesystem sync. The raw_only commits ranged from 19.41 to 107.42 ms. Small differences should not be interpreted as stable rankings.

| Operation | Compact ms | Purge ms | Shard bytes written | Net allocated MiB freed | Server CPU s | Peak MiB |
|---|---:|---:|---:|---:|---:|---:|
| Sparse adaptive | 0.37 | 19.46 | 0 | −0.08 | 1.91 | 16.8 |
| Sparse forced | 4,730.34 | 32.92 | 65,922,116 | −0.20 | 5.68 | 18.9 |
| Numeric adaptive | 0.29 | 22.90 | 0 | −0.02 | 0.37 | 13.2 |
| January cascade | 17.10 | 15.77 | 0 | 16.80 | 0.29 | 12.2 |
| January raw_only | 24.84 | 19.78 | 1,052,940 | 15.79 | 0.29 | 11.9 |
| Half cascade | 24.09 | 18.56 | 644,635 | 31.34 | 0.33 | 18.4 |

Shard bytes exclude the catalog and preview replacements. Net space is initial minus final allocation of all dataset files after purge, measured via st_blocks × 512. Negative values mean growth. This metric cannot account for external filesystem snapshots or shared extents. CPU and peak RSS cover each entire server trial. Adaptive mode skipped all four sparse shards. Fully expiring January retired its partition directly. Keeping the same month's summaries required copying them to a new shard. The earlier forced path consumed more space. See the updated measurements above.

| Operation | Full count before / after / purged, ms | Forced raw count after, ms | Host chart before / after / purged, ms |
|---|---:|---:|---:|
| Sparse cascade | 2.38 / 2.53 / 2.46 | 132.41 | 1.10 / 1.35 / 1.14 |
| Numeric cascade | 2.20 / 2.31 / 2.28 | 123.94 | 1.27 / 1.56 / 1.39 |
| January cascade | 2.41 / 1.94 / 1.83 | 91.41 | 1.07 / 0.38 / 0.33 |
| January raw_only | 2.33 / 2.34 / 2.23 | 92.51 | 1.11 / 1.17 / 1.02 |
| Half cascade | 2.29 / 1.47 / 1.42 | 63.39 | 1.05 / 0.39 / 0.31 |

The harness checks a full count and a chart of count, minimum and maximum by host over 100 five-minute buckets. Automatic counts after deletion and the chart queries used zero raw blocks. For cascade the chart must equal the forced raw result. For raw_only it must equal the original chart. The January and half cascades leave the tested chart window empty. The harness verifies results again after purge.

## Earlier benchmarks without rollups

The following baseline predates persisted repair and adaptive compaction. It uses the original draft with calendar storage and no materialized summaries.


One local macOS arm64 release build, 48 GiB RAM, loopback HTTP, one run per case. Other builds and tests shared the machine. These are engineering measurements, not percentiles or production projections. The fixture has 2,000 names across 12 hosts, one numeric field, monotone timestamps and 8,192-row blocks. Every 900th sample rotates through 1,000 infrequent names. The remaining samples rotate through 1,000 common names. The 50M and 101M roots cover four and eight monthly partitions. This is a narrow, highly compressible approximation of the reported workload. It does not measure seven wide Telegraf tables, rollup fallback or window repair.

## Reproduce on a disposable root

```sh
cargo build --release --bin breaktest-db --example delete_fixture
scratch=$(mktemp -d)
target/release/examples/delete_fixture "$scratch/50" 50000000
target/release/examples/delete_fixture "$scratch/101" 101000000
python3 tools/delete_bench.py "$scratch/50" "$scratch/101"
```

Each trial copies a closed synthetic root, starts a fresh local server with a random admin token and times an IN preview and confirmed commit. The 90-name trials also run discovery and a full count and sum before deletion, after deletion and after compaction and purge. The harness asserts the count difference and unchanged results across compaction. CPU seconds and peak resident MiB use wait4 on macOS and cover the server's whole trial, including those extra steps and the 101M one-name concurrency exercise. Catalog bytes are the logical bytes written on commit with no pending rows or window targets. These runs precede the addition of a request digest to each audit record.

| Rows | Names | Set | Matched | Preview ms | Commit ms | Catalog bytes | CPU s | Peak MiB |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 50M | 1 | rare | 56 | 864.85 | 32.1 | 5,238 | 0.838 | 6.0 |
| 50M | 10 | rare | 560 | 914.52 | 66.42 | 6,909 | 0.881 | 6.3 |
| 50M | 90 | rare | 5,040 | 1021.2 | 28.1 | 17,048 | 8.094 | 16.1 |
| 50M | 10 | common | 499,449 | 875.94 | 34.23 | 105,724 | 0.878 | 39.8 |
| 50M | 100 | common | 4,994,449 | 1095.75 | 37.03 | 151,224 | 1.112 | 40.1 |
| 50M | 500 | common | 24,972,244 | 960.52 | 39.55 | 258,798 | 0.967 | 45.8 |
| 50M | 1000 | common | 49,944,444 | 1071.97 | 37.67 | 254,435 | 1.078 | 51.0 |
| 101M | 1 | rare | 113 | 1676.22 | 15.75 | 10,247 | 8.574 | 39.6 |
| 101M | 10 | rare | 1,130 | 1758.03 | 14.94 | 13,762 | 1.741 | 7.4 |
| 101M | 90 | rare | 10,170 | 2239.04 | 16.85 | 34,077 | 16.17 | 19.4 |
| 101M | 10 | common | 1,008,879 | 1777.87 | 54.57 | 214,085 | 1.791 | 72.3 |
| 101M | 100 | common | 10,088,779 | 2272.12 | 50.6 | 305,472 | 2.284 | 74.1 |
| 101M | 500 | common | 50,443,899 | 1971.87 | 59.12 | 523,775 | 2.0 | 84.5 |
| 101M | 1000 | common | 100,887,777 | 2145.65 | 76.56 | 512,502 | 2.183 | 95.4 |

## Sparse cleanup

| Operation | 50M | 101M |
|---|---:|---:|
| Compressed payload and index bytes per full scan | 61,765,345 | 124,771,774 |
| Discovery ms | 1,111 | 2,223 |
| Affected blocks | 603 | 1,217 |
| Aggregate ms before | 787 | 1,612 |
| Aggregate ms after | 866 (+9.9%) | 1,655 (+2.6%) |
| Compact ms | 8,548 | 7,104 |
| Purge ms | 39 | 18 |
| Aggregate ms after compaction | 797 (+1.2%) | 1,639 (+1.7%) |
| Shard bytes written during compaction | 61,956,678 | 125,155,914 |
| Retired shard bytes unlinked | 61,765,505 | 124,772,094 |
| Net shard bytes reclaimed | −191,173 | −383,820 |

Full scans visited every block of the fixture's only stream. Read volumes are measured shard lengths less 40-byte headers. Filesystem caching, journaling and device I/O are excluded. The sparse commits wrote 3.38 and 3.35 catalog bytes per removed row, about 2.95× and 2.92× the estimated compressed row share (5,780 and 11,651 bytes). Compaction alone wrote over 10,000× those estimates. Removing a few samples disrupted the regular compression patterns. For this workload keep the masks. Compaction is useful when physical replacement is required or larger cuts justify it.

One 101M trial sustained 1,382,434 accepted rows/s over a two-second baseline and 1,370,981 rows/s (−0.83%) while running a 1,614 ms aggregate and three more deletes. The client backed off on 429. Repeating the first name matched zero. Two new names matched 113 rows each. Incremental previews took 1,027, 1,025 and 1,008 ms and commits took 60, 9 and 13 ms. This short test does not establish a sustained throughput guarantee.

## Smaller TimescaleDB check

A disposable local PostgreSQL 18.6 cluster with TimescaleDB 2.31.0-dev used a 5M-row uncompressed hypertable, default time index, 30-day chunks, no name index and the same value distribution. The hypertable occupied 543,252,480 bytes. Grouping by name with min/max/count took 204 ms, counting the 90 names via ANY(ARRAY(SELECT ...)) took 1,327 ms, DELETE with the same predicate took 5,416 ms for 540 rows and ordinary VACUUM took 5,655 ms. The 5M BreakTest fixture measured 119 ms discovery, 1,022 ms preview, 47 ms commit and 884 ms compaction. This is a functionality and timing check only. The query plans, indexes, cache state, durability and reclamation semantics differ. No compressed TimescaleDB or production comparison was run.

## Review regression checks

Run `python3 tools/delete_bench.py --matchers "$scratch/roll"` against the 50M fixture above. Each predicate selects the same 5,040 rows. The table shows median HTTP preview latency across three requests per predicate, including repair.

| Predicate | 8843199 | Review build |
|---|---:|---:|
| 90-name IN | 1,602 ms | 1,869 ms |
| Anchored regex | 11,232 ms | 2,000 ms |

The six requests consumed 37.76 and 10.24 seconds of server CPU respectively. Local builds and tests overlapped some measurements. The IN results warrant a repeat on an idle host before drawing conclusions. The regex cache helps repeated short tags and offers no similar guarantee for high cardinality.

A separate single maintenance run checked aggregate results against raw counts and grouped results before and after compaction. Sparse repair took 635 ms and a purge with no retired files took 0.26 ms (13.82 ms before the change). January raw-only retention committed in 17 ms and recovered 16,560,128 allocated bytes after compaction and purge. Forced sparse compaction took 4.34 s and **increased** allocated space by 1,773,568 bytes relative to the original fixture. These figures predate the forced recompression and size guard described above.
