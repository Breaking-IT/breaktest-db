# Durable dataset writes

The [dataset WAL](../src/engine/datasets/wal.rs) is the default protection for acknowledged appends to datasets with effective `durable_writes` enabled. The server applies runtime durability overrides before choosing the write path. The native performance-run API uses its own checkpoints.

See the [ingestion-time accumulation results](accumulation.md), [incremental publication results](incremental-direct.md), [small-batch comparison](small-direct.md) and [bulk ingestion benchmarks](durable-performance.md) for measured trade-offs on native macOS and Linux Docker, including tagged UniFi data.

## Retrying JSON appends

Include an optional `request_id` in the JSON body of `POST /datasets/{id}/append` when durable writes are enabled. Generate one ID per batch, persist it with the original payload on the producer and reuse both after an uncertain response.

```json
{"request_id":"collector-7:8fb4cda2-62e2-4595-b38d-5e8c1fd7f5a1","table":"samples","rows":[[1735689600000000,42]]}
```

- IDs are case-sensitive strings of 1–128 printable ASCII characters without spaces. A malformed ID returns 400. A keyed append to a buffered dataset returns 409. Omitting the field preserves the ordinary append behavior, including repeated identical batches.
- The first successful write returns `{"accepted":1,"durable":true}`. An identical retry also returns `"duplicate":true`. The accepted count describes the original batch. No extra rows are inserted. A different valid table or different typed rows under that ID return 409. JSON field order and whitespace may change. Row order is significant.
- **The window is the most recent 128 distinct keyed writes per dataset**, shared with timestamped Influx retries. A duplicate does not refresh its position. Unkeyed JSON appends do not consume slots. After eviction a reused ID can append again. At 100 keyed writes/s this is about 1.28 seconds of history. Stop or bound later keyed writes while resolving an uncertain batch, including writes from other producers. Reconcile older unknown outcomes before retrying them.
- In WAL mode, the checksummed `BTR1` envelope stores the ID and typed payload fingerprints together with the original record. The current reader also accepts legacy records. Flush and direct publication checkpoint the fingerprints with the data. Before downgrading, stop producers, successfully flush using the new reader and shut it down cleanly. Older releases cannot replay pending keyed records or enforce request IDs.
- This field applies to JSON dataset appends. Binary column frames, native performance runs and Influx line protocol keep their own contracts.

## Direct durable commits

Set `BREAKTEST_DB_DIRECT_COMMIT=1` on the writer process before opening a **continuous** dataset with `settings.durable_writes=true` or an effective `durability="sync"` override. The process reads the flag once per dataset open. The setting affects all eligible writes in that process, including Influx-compatible writes. It leaves buffered datasets and native performance runs unchanged. Unset the variable and restart the writer to return to WAL mode.

The direct path writes final container blocks and publishes the catalog with its sequence and recent retry keys. One caller leads publication while concurrent arrivals can share the next commit. An isolated writer can commit immediately. In-process queries continue to read the last committed snapshot. A successful durable response waits for the data files, replacement catalog and directory publication barriers. This can trade fewer disk writes for longer acknowledgements, particularly with small batches.

### Incremental catalogs and grouped rollup consolidation

Two independent options apply to direct commits only. They are off by default. Set either or both on the writer before opening the dataset. Readers and writers must understand the new catalog types while the options are in use.

```sh
export BREAKTEST_DB_DIRECT_COMMIT=1
export BREAKTEST_DB_DIRECT_DELTA=1
export BREAKTEST_DB_DIRECT_ROLLUPS=1
```

**Incremental publication** (`BREAKTEST_DB_DIRECT_DELTA=1`) appends a checksummed catalog frame to the active period shard on direct publications of up to 16,384 rows. It replaces `catalog.bt` with a small checksummed pointer (`BTCONT04`). The first frame holds a compressed index. Subsequent frames contain changed root suffixes, shard lengths, the checkpoint and changes to retry history, and any outstanding rollup extent. A new base starts after 64 frames. Each frame has a 256 KiB limit before and after compression. Shard capacity, unsupported changes or oversized metadata can force a full catalog instead. Recovery only follows the published pointer. An incomplete frame beyond a committed prefix cannot become visible by scanning forward.

This reduces repeated metadata writes for a large catalog. Frames remain in the shard after the next checkpoint. They add space and do not eliminate file and directory syncs. A tiny catalog may already fit in one filesystem block.

**Grouped rollup consolidation** (`BREAKTEST_DB_DIRECT_ROLLUPS=1`) lets eligible direct publications share one reduction across several requests. A publication must have at most 16,384 rows, one table, one calendar period and no pre-encoded chunks. Datasets with deletion audit records or retained ranges use eager summaries. The raw blocks, retry keys and description of the unsummarized rows are durable before acknowledgement. A full catalog with outstanding grouped summaries uses `BTCONT05`. Queries read completed buckets from summaries and the affected suffix from raw blocks, including after late arrivals. Global summaries keep their ordinary publication rules.

The writer caches up to 65,536 rows, 8 MiB of logical cells and 1,024 chunks. These limits exclude allocator overhead, compression buffers and query snapshots. The writer drains the suffix before exceeding a limit or switching tables or periods, on an explicit flush, and when the background worker observes the flush interval has elapsed. The worker can defer work while a direct commit is active. Two independent resolution levels can encode concurrently using the existing worker permits. Read-only opens never publish. A writable reopen reconstructs outstanding summaries from committed raw frames before accepting appends, even when both options have since been disabled.

**Ingestion-time accumulation** (`BREAKTEST_DB_DIRECT_ACCUMULATE=1`) is an additional opt-in for grouped consolidation. Set it before opening the writer alongside `BREAKTEST_DB_DIRECT_COMMIT=1` and `BREAKTEST_DB_DIRECT_ROLLUPS=1`. Incremental catalogs are optional. The accumulator has no effect on ordinary WAL writes, buffered writes, global rollups or ineligible publications.

For each eligible publication the writer updates every configured grouped interval while it has access to the incoming rows. It retains one copy of each distinct dimension tuple and running aggregate states in place of the old chunk cache. Raw compression can run alongside reduction using available worker permits. A flush sorts groups and encodes the summaries. For 512 or more groups it uses the existing BTC4 plain transform plus zstd for binary states, avoiding repeated compression trials. Storage size can vary with the data.

The same suffix limits apply. An 8 MiB estimate for aggregate state, the 4 MiB per-level estimate or the block row boundary can cause the writer to switch back to chunk consolidation for that suffix. This can require reading the previously committed raw prefix once. These estimates exclude temporary allocations and are not process memory caps. A failed publication discards the changed accumulator. Retries and recovery can rebuild from the published raw blocks. No accumulator data goes into the catalog or WAL. The [benchmarks](accumulation.md) compare peak memory, acknowledgement, flush, query speed and write traffic.

**Before downgrading**, stop producers and flush every affected dataset using a build with support for these catalogs. Check that the flush succeeded and shut down cleanly. The flush publishes a conventional full catalog, preserving existing format requirements for tags and selective deletion. A zero pending row count alone only establishes that raw rows were published. Older builds reject the new catalog types. Do not remove the catalog, truncate shards or delete WAL files manually.

### Small direct appends

Appends below 8,192 rows can now share a publication more often. Each dataset tracks the largest recent number of unpublished appends, capped at 32. After observing overlap, a publisher can wait up to 1,000 µs for a group of that size. The deadline starts when it takes over publication. Reaching the target or the configured flush threshold ends the wait. The estimate expires after 100 ms without renewed evidence, and a large append clears it. A lone producer starts without a timer. When other producers leave, the next undersized group may use one bounded wait before lowering the target.

Set `BREAKTEST_DB_DIRECT_COALESCE_US` to 0–2,000 before opening the dataset to tune this budget. Zero disables it. Larger values are capped, and invalid values use 1,000. This setting does not affect the separate large-encoder wait. No rows are acknowledged on a timer. Every caller still needs a published checkpoint covering its sequence.

Direct publications of up to 16,384 rows and 4 MiB of logical input can encode raw blocks and independent grouped rollups concurrently under the existing worker limits. Eligible sections have at least 512 rows, up to two chunks and up to two grouped levels. Global continuation sums, pre-encoded chunks, repairs and oversized sections use the ordinary path. Only the publisher writes the frames, in the original order. With parallel sync enabled the writer can stage the private catalog before starting the syncs. Set `BREAKTEST_DB_DIRECT_SMALL=0` and restart to disable this scheduling optimization.

All continuous container writers reuse a Zstandard compression context within each short block below 512 rows. The writer still compares compressed candidates, and the BTC4 reader and checksums are unchanged.

### Large direct appends and publication

When a publication has another batch waiting or encoding, large appends can prepare immutable blocks before acquiring their sequence numbers. The writer rechecks admission after preparation. Up to eight producers per dataset can prepare concurrently, using a shared pool of compression helpers with no queued jobs. The pool uses the existing `BREAKTEST_DB_CONTINUOUS_WORKERS` setting and reserves one lane for the caller. A busy pool leaves the work to the producers. The writer reverts to ordinary preparation after eight eligible arrivals without renewed contention.

A leader can wait for an overlapping encoder for up to 250 microseconds from the start of the active buffer. The process setting `BREAKTEST_DB_DIRECT_GATHER_US` can set this budget to 0–2,000 microseconds. Zero disables the wait. Values above 2,000 are capped, and invalid inputs use 250. A full buffer or a lone producer skips that wait. Only the publisher updates the files and catalog. Previously encoded blocks retain their original bytes across publication retries. The same durable acknowledgement and recovery rules apply on both paths.

Under transient backpressure, up to eight callers per dataset can wait for space for up to 16 ms per admission check. Checks can occur before decoding, before preparing blocks and before assigning a sequence. A buffer swap wakes waiters. Admission still enforces the existing byte and row limits. An explicit backlog rejection can be retried. A connection failure after submission has an uncertain outcome.

Serial sync remains the default. To try parallel sync with direct commits, set `BREAKTEST_DB_DIRECT_SYNC=parallel` alongside `BREAKTEST_DB_DIRECT_COMMIT=1` and restart the writer. Unset the sync variable or use `serial` to return to the original behavior.

The parallel sync path keeps up to four shard writers per direct publication. This avoids repeated syncs when a backfill switches between the same months. Up to four shared helper threads can sync flushed shard files while the publisher writes and syncs the private catalog. There is no background job queue. A busy pool makes the publisher do the work. Publication waits for every sync, including the directory barrier for new shards, before replacing the catalog. The publisher drains outstanding work even after failure. The final directory barrier still precedes every successful acknowledgement.

Container writes combine adjacent frames in a 256 KiB buffer per open writer. The writer drains it before the existing file sync. Offsets include pending bytes. The data block layout and checksums are unchanged. The BTC decoder can retain one idle decompression buffer of up to 8 MiB across connections.

On writable reopen, the writer validates the catalog and committed file prefixes before discarding unpublished tails. On a switch to direct or buffered mode, the writer first replays and checkpoints any pending WAL from the previous writer. No conversion is needed when switching modes between builds that understand the same dataset, catalog and WAL versions.

A failed request or lost response can leave the outcome unknown. A later retry of a failed publication can still commit the batch. Plain append requests lack exactly-once semantics. Timestamped Influx retries use the existing bounded retry-key history.

## WAL mode

By default each accepted batch gets one immutable file. Its first 32 bytes are SHA-256 over all subsequent bytes. The reader accepts three formats.

* Legacy JSON containing `seq`, `retry` and `rows`. Small batches below 4,096 logical bytes use this format.
* Version 1 has magic bytes `42 54 57 01`, the little-endian 64-bit sequence, a one-byte retry flag (0 or 1), then Zstandard-compressed JSON for the rows map. For batches over 2,796,202 logical bytes the writer uses version 1 if it shrinks the data, otherwise it uses legacy JSON.
* Version 2 uses `42 54 57 02` and the same sequence and retry fields. The Zstandard frame contains [binary columns](../src/engine/datasets/wal/binary.rs) copied from the prepared batch. The writer uses version 2 from 4,096 through 2,796,202 logical bytes. This keeps even the worst-case binary expansion within the 16 MiB replay limit.

Each binary table begins with the name length (one byte), the ASCII table name and the little-endian 32-bit row count. The first column holds signed little-endian 64-bit timestamp deltas from an initial zero. Later columns follow the dataset schema. Nullable or variable-width columns store a little-endian 32-bit length per row, using 0xffffffff for null. Then come the concatenated non-null values in the existing dataset cell representation. A required fixed-width column needs only its values. The last table ends at the end of the frame.

Logical bytes are measured using the compact normalized JSON size to preserve admission limits and flush triggers. Non-retry appends to version 2 count integer and ordinary string sizes directly. Escaped strings, floating values and nested data use the JSON serializer to determine their exact size. Timestamped retries still hash the original compact JSON representation, so retry identity survives a format change. Compression uses Zstandard level 1 before acquiring the sequence lock.

The server synchronizes the file before publication and the directory before acknowledgement. Flushing writes the compressed dataset blocks and checkpoints their sequence before deleting covered WAL files. A restart can replay a mix of old and new records. A corrupt pending record fails recovery.

**Before downgrading** to a version that cannot replay version 2, stop producers, successfully flush every durable dataset using the newer server, and verify there are no pending writes before shutting it down. If the server crashed, first restart the newer version to recover and flush. Never delete uncheckpointed WAL files.

Run `cargo test --test influx_wal` for crash recovery, mixed replay, corruption and retry checks.

### Concurrent WAL publication

By default, one producer publishes immediately. Writes that are already waiting for that publisher can share the next file and sync. A single entry always uses the ordinary record format. There is no gather timer by default. Reading either format is independent of the writer setting.

Set `BREAKTEST_DB_WAL_GROUP` before opening the dataset. This setting applies only to WAL writers. Direct commits take precedence. Buffered datasets and native performance runs are unaffected.

| Setting | Publication | When eight prepared requests are queued |
|---|---|---|
| Unset | Combine requests already waiting | Wait for space |
| `0` | Publish each request in its own file | Serialize at the writer |
| `1` | With overlapping producers, allow up to 250 µs to gather a group | Return HTTP 429 before assigning a sequence or retry key |

Each group admits up to eight entries, 64 MiB of normalized input and 18 MiB on disk. Existing backlog checks apply to every entry. Timestamped duplicates in a group share its durability result.

The publisher writes and syncs a private file, then rechecks admission and the preceding sequence under the state lock. After the rename it releases that lock while syncing the directory. Readers and concurrent flushes can still see the previous prefix. A flush cannot retire the new file until all its rows are staged together under the lock. A durable success requires both syncs and staging.

A directory sync error after rename leaves the outcome uncertain. The writer reserves the entire renamed prefix before returning the error so that a later append cannot reuse its sequence. A retry of a known key must complete the directory barrier before success. A panic with the state locked can require a restart.

A group uses the filename of its **last** sequence. It contains a 32-byte manifest digest, the magic bytes `42 54 47 01`, the entry count as a byte, little-endian 32-bit entry lengths, then the ordinary checksummed records in sequence order. The digest covers the ordered inner checksums followed by the magic, count and lengths. Recovery checks the manifest, each record and the contiguous sequence ending at the filename. A flush checkpoints all members together before retiring the file.

**Before rolling back to a build without grouped WAL support**, stop producers, recover and flush all affected datasets using a group-aware build, and confirm no pending writes remain before shutdown. v0.6.0 can replay both formats. Setting `BREAKTEST_DB_WAL_GROUP=0` only changes future publications. It does not convert an uncheckpointed file. The stored blocks and catalog retain their existing formats.

## Optional columnar HTTP append

Send a POST to the existing `/datasets/{id}/append` endpoint with the same admin credentials and `Content-Type: application/octet-stream`. JSON remains supported. This binary option handles one calendar-partitioned table per request. It works in buffered, WAL and direct modes. Use the table's exact column order and declared time unit. The server validates the complete frame before publishing any rows.

* Begin with four bytes `42 54 43 01` for raw columns or `42 54 43 02` for a single Zstandard frame containing the same columns. The HTTP body and the decompressed data each have an 8 MiB limit.
* Write one byte for the ASCII table name length, the name itself and a little-endian u32 count of 1–65,536 rows. Write signed little-endian i64 timestamp deltas starting at zero. Each reconstructed tick must be nonnegative and representable in the UTC calendar.
* Each subsequent column can be required or nullable. Supported types are `text`, `int32`, `int64` and `float64`. For text and for every nullable column, first write one little-endian u32 byte length per row. Use `0xffffffff` for null and zero for an empty string. Each non-null numeric length must equal the width of the type. Omit the length array for required numeric columns.
* After the lengths for a column, concatenate its non-null values in row order before starting the next column. Encode text as UTF-8, at most 65,536 bytes per string. Encode signed integers as big-endian two's complement and finite floats as big-endian IEEE 754 binary64. The server rejects trailing bytes.
* The 16 MiB normalized JSON accounting limit still applies. In WAL mode durable binary appends use the existing version 2 log for every size. The server can retain a validated compressed frame without recompressing it. Version selection by logical size above applies to the JSON input path. Delivery semantics match JSON append, including the possibility of duplicates if an acknowledgement is lost.

See the [C++ fixture encoder for required text and int64 columns](../tools/request_fixture.cpp) and [cross-version crash check](../tools/check_column_compatibility.py).
