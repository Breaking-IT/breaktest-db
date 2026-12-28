# Calendar import and schema benchmark

Run from the repository root with Python 3 and Cargo. The benchmark starts loopback servers with fresh temporary datasets and removes them after each trial.

```sh
cargo build --release --no-default-features --features server,generic --bin breaktest-db
python3 tools/bench_schema_bulk.py --rows 1048576 --batch 4096
```

## Local sample

A single run on macOS arm64 with Rust 1.98.1 used 1,048,576 sequential millisecond timestamps and matching int64 values in 256 batches. All rows fall in one UTC month. The input is deliberately highly compressible. This measures ingestion and publication overhead. It does not predict Home Assistant storage ratios or performance at billions of rows.

| Input | Rows/s | Input bytes | Import commits | Active bytes | Alter ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| JSON with forced flush per batch | 62,328 | 16,659,060 | 256 | 70,192 | 67.51 |
| Buffered JSON | 4,017,665 | 16,659,060 | 2 | 34,150 | 22.38 |
| Buffered gzip JSON | 3,987,740 | 4,886,883 | 2 | 34,150 | 71.20 |
| Offline BTC bulk import | 7,597,287 | 16,782,084 | 1 | 34,017 | 52.50 |

The online timers include local HTTP and a final flush. Buffered settings are 1,000,000 rows, 64 MiB and 60 seconds. The fragmented control forces an extra flush after every batch. The offline timer includes process startup, pipe transfer, publication and exit. All cases exclude client fixture generation, serialization and gzip compression. Input bytes exclude HTTP headers. Timings vary with disk sync costs and concurrent machine load.

Every case reopens the dataset, verifies count and sum, then adds four nullable float64 fields and a table. The script checks historical file modification times, aggregate results and null padding. Each alteration has one latency observation.

The fragmented control enables compaction after the alteration. The worker reduced active bytes from 70,192 to 61,179 and reset the period to one publication. The 1.22 s elapsed time includes server startup, the one-second polling interval and validation. Active bytes exclude the retired file. The [operating guide](../schema-bulk.md) describes the space needed for staging and offline reclamation.

For a more fragmented case, run the default 262,144 rows in batches of 1,024. The same check reduced active bytes from 69,717 to 15,274. Smaller input blocks leave more room for consolidation.
