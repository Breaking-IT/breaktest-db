# Full-range totals on 100 million raw events

BreakTest returned the same exact counts and sums in 2.85 ms with block statistics and 60.02 ms by scanning the raw columns. DuckDB took 16.06 ms. The block index gives BreakTest a 5.6× advantage on this query. DuckDB still wins on raw scans and ingestion. The updated raw scan cut 31% off the previous candidate's time.

| Build | Loads | M rows/s incl flush | Peak RSS MiB | Allocated MiB | Server load CPU s | Client CPU s | Written MiB | Total ms | Forced scan or SQL ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| BreakTest DB 0.5.3 | 4 | 9.68 | 513.4 | 854.8 | 13.42 | 21.25 | 863.2 | 106.43 | 106.43 |
| Prior optimized build | 4 | 9.62 | 217.0 | 853.0 | 14.41 | 20.70 | 863.1 | 87.17 | 87.17 |
| Both options plus page assignment | 3 | 9.85 | 222.6 | 785.1 | 14.67 | 21.19 | 790.5 | 2.85 | 60.02 |
| DuckDB 2.0.1 | 4 | 13.39 | 2,123.3 | 1,216.0 | 24.87 | 4.31 | 1,239.1 | 16.06 | 16.06 |

Values are medians of completed runs. Against the previous build, the new median ingestion rate rose 2.4% and allocated space fell 8%. Peak RSS rose 5.6 MiB and server load CPU rose 1.8%. Small changes may be run variation. Compared with the release, peak RSS fell 57% and load CPU rose 9%. The candidate's three complete loads ranged from 9.59 to 9.95M rows/s and 217.4 to 225.9 MiB peak RSS. The raw scans took 58.29–60.49 ms and assisted totals took 2.72–2.99 ms.

One additional stock 0.5.3 trial failed with HTTP 429 on flush backlog and was repeated from scratch. Three diagnostic runs with the final binary omitted the forced scan and were excluded from the table. The final three complete runs were interleaved with one additional run per control.

The [per-run measurements](block-totals.csv) use baseline for 0.5.3, prior for the previous optimization, page for the final candidate and duck for DuckDB. The diagnostic runs use plain for the timestamp change, column for added column verification and both for both writer options before page assignment.

## Compatibility and correctness

The new binary read 100M stock rows. Stock 0.5.3 read 100M new rows and appended one late event to a separate copy. On reopening, the new reader used 14,000 indexed blocks and scanned one legacy block. The forced scan read all 14,001 blocks. Both returned 100,000,001 rows and the expected sums. Existing data needs no conversion and gains no retroactive metadata. The release-mode library, automatic rollup and dataset suites passed 388 tests with four ignored.
## How to read the comparison

On the local 14-core Apple M4 Pro with 48 GiB, each trial created a new database from 100 million deterministic events. These times cannot be compared directly to the earlier 4-vCPU Linux measurements. This experiment covers full-range totals. It does not measure grouped or filtered query speed.

The generator ran outside the ingestion timer. The timer included client encoding, transport over loopback, concurrent batch commits and the final flush or checkpoint. BreakTest used eight writers with 50,000 rows per durable direct batch. DuckDB 2.0.1 used four writers with up to 131,072 rows per Arrow IPC batch, an HTTP bridge and 14 engine threads. These test each existing writer stack. Differences include client overhead and persistence semantics. The test did not simulate power loss.

For each run the first query was recorded separately, then seven warm queries determined the median. The single bucket covered the entire time range. Every call had to return exactly 100,000,000 non-null response times, 1,203,129 failures, 11,029,624,004 ms and 2,524,950,003,594 response bytes. No rollup tables were used. The assisted query ran first, then a forced scan with use_block_stats set to false. DuckDB executed the equivalent SQL with a time predicate. The two DuckDB query columns describe the same SQL timing.

Peak RSS is for the database process over its lifetime, including queries and the DuckDB bridge. Load CPU is process time during ingestion, excluding the client. Process writes are macOS I/O counters during ingestion, distinct from allocated storage after flush. The OS may buffer writes. Wall times and resource measurements vary on a shared workstation. No statistical equivalence threshold was assumed.

## What changed

* Set BREAKTEST_DB_COLUMN_INTEGRITY=1 when writing to include a digest covering the shape and column headers. A projected scan checks the headers and selected decoded columns. The implementation still reads the leaf payload. Corruption confined to unselected columns can go undetected until those columns or the full leaf are read.
* Set BREAKTEST_DB_BLOCK_STATS=1 when writing to include optional count and integer sums in checksummed index entries. New readers use them by default when eligible. Single-bucket counts and integer sums across complete blocks qualify. Missing statistics, short tails, masked rows, partial blocks, nulls in required fields or unsupported sums trigger ordinary processing for those blocks. A metadata answer does not validate payload bytes. Set both use_rollups and use_block_stats to false for an explicit raw comparison on the new reader.
* Both writer options were off by default in the benchmark build. [Current writers](../continuous-storage.md#raw-block-metadata) enable both by default. BTC4 clustered timestamps can now use existing unit-scale delta encoding. On a matched 14,000-block layout this reduced logical bytes from 890,115,221 to 812,782,586. Header verification added 700,002 bytes and statistics added 630,007 more. A dataset without repeated timestamps could see a small net increase. Page assignment distributes leaf pages among workers before reading them. The timestamp and scheduling changes apply independently of the two flags.
* The intermediate build with both flags took 13.09 ms assisted and 61.30 ms raw. A single diagnostic run with just the timestamp change took 80.61 ms raw, compared with 62.15 ms after enabling column verification. These single-run differences are directional.
