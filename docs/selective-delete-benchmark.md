# Historical deletion measurements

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
