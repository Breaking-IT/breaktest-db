# Selective maintenance of continuous datasets

Use this for historical cleanup on the **writable admin endpoint**. The first confirmed delete changes the catalog format. Upgrade all readers and writers first and keep a consistent backup. Test on a restored copy before touching production. No change to ingestion rules or dashboard filters is required.

This works with existing calendar containers (month or year) and arbitrary table names. Bounded datasets, legacy generation directories including mixed upgraded histories, native runs and synthetic monitoring are separate. Unsupported dataset histories return 409. This operation does not enforce a retention policy.

## Inspect and preview

Set BREAKTEST_DB_ADMIN_TOKEN in a trusted shell. These examples use curl and jq. Change the URL and review the table names and time units from status.

```sh
url=http://127.0.0.1:8099/datasets/telegraf
post_dataset() {
  curl --fail-with-body -sS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data-binary "$2" "$url/$1"
}
post_dataset status '{}' | jq '.profile.tables'
post_dataset distinct '{
  "table":"docker_container_cpu","column":"container_name",
  "sort":"last_seen","descending":true,"offset":0,"limit":250
}' | jq .
```

Each non-null value has first_seen, last_seen and count. The total counts distinct values before pagination. Sort by value (encoded byte order), count, first_seen or last_seen. Ties use value order. Pages default to 100 and allow 1–10,000 results. The server groups before pagination and limits key storage to about 32 MiB. Narrow the time range for high cardinality. Request host or container_image as the column with a container_name filter for further inspection.

```sh
selection='{
  "tables":["docker_container_cpu","docker_container_mem",
            "docker_container_net","docker_container_health"],
  "filters":[["container_name","in",
    ["bt-clean-import","bt-clean-verify","bt-cpu-candidate"]]],
  "dry_run":true,"include_rollups":true
}'
preview=$(post_dataset delete "$selection") && printf '%s\n' "$preview" | jq .
```

Inspect matched_rows for every table, total, affected_segments (raw and summary blocks), partitions, estimated_bytes, replacement_rows and elapsed_us. The estimate prorates compressed frames by matched rows. It cannot predict actual space savings. The separate summary_rows_removed and summary_rows_written counts describe internal fragments. summary_bytes measures encoded replacement frames. repair_us measures preparation of built-in summaries and managed windows within preview. A rebuilt window contributes the old rows being replaced to total. Review every expanded table before confirming.

Both requests accept optional start inclusive and end exclusive, in native table ticks. One request requires matching units. Omitted bounds cover nonnegative timestamps below signed 64-bit maximum. Filters use AND, for example `[["host","eq","build01"],["container_name","starts_with","bt-"]]`. Without filters, delete requires an explicit end or a positive start. Both bounds can be used together. An empty filter list is invalid. Up to 32 predicates fit in an 8 MiB request.

* eq, ne, in and not_in accept typed scalar values or lists of 1–65,536 values for list operators. Comparisons use normalized stored bytes. Only is_null and is_not_null select by nullness.
* Text supports starts_with, not_starts_with, ends_with and regex. Regex uses regex-lite, searches within the string and defaults to case-sensitive matching. Anchor with ^ and $ for a full match. Patterns are limited to 4,096 bytes, 64 levels of nesting and a 256 KiB compiled size.
* Use gt, gte, lt or lte on numeric columns. Supply JSON numbers for integers and floats, and decimal strings for decimal columns. Integer comparison preserves all 64 bits. Use a client that preserves large JSON integers for nanosecond bounds and uint64 predicates. These filters also work on aggregate and [raw query](queries.md#filter-and-page-raw-rows).
* Negative conditions may match almost all data. Prefer an explicit allowlist of names to remove and add a host predicate where names recur.

## Correction or retention

The default mode is `cascade`. Correct erroneous samples and their summaries together. For example, preview a ten-minute range of high values from temporary containers on a timestamp_us table.

```sh
post_dataset delete '{
  "tables":["cpu"],"mode":"cascade","dry_run":true,
  "start":1767225600000000,"end":1767226200000000,
  "filters":[["container_name","regex","^bt-(clean|cpu)-"],["usage","gte",90]]
}' | jq .
```

Use `raw_only` to expire detail while keeping the summaries that already exist. Omit include_rollups. For example, preview removal of all raw rows before a cutoff on a timestamp_ns table.

```sh
post_dataset delete '{
  "tables":["cpu"],"mode":"raw_only","dry_run":true,
  "end":1767225600000000000
}' | jq .
```

Check which levels exist before confirming. This mode does not create missing summaries. The catalog protects the span from first through last selected timestamp per table, including gaps. A later cascade intersecting that span or needing an overlapping bucket returns 409. Managed windows must have completed for the selected samples. Independent imported summaries remain queryable by their own table names.

Raw query and distinct show surviving rows. Automatic aggregate requests can use retained summaries for compatible complete buckets. If the requested operation, resolution, filters or clipped edges require expired raw samples, the server returns 409. For example, first and last require raw samples. Use `"use_rollups":false` on aggregate to explicitly compute over surviving samples only. Independent floating-point fragments are combined at summary precision when replay is unavailable, so the final rounding can differ from raw order. Counts and integer sums remain exact.

## Confirm and verify

Run the preview you intend to execute last and capture its response in `preview`. Only execute after reviewing it. The confirmation applies to the saved positions. Execution accepts no replacement predicates.

```sh
execution=$(printf '%s\n' "$preview" | jq -ce 'select(.total>0) | {dry_run:false,confirmation}')
post_dataset delete "$execution" | jq .
```

Retry the same execution body after an uncertain response. A committed identifier returns its original counts after restart or compaction. One pending preview lives in memory per dataset. A new successful preview, catalog-changing compaction or restart invalidates uncommitted identifiers. A 409 requires a fresh review. Keep the confirmation and counts in the maintenance record. The catalog retains commit time, identifier and counts, and the server logs the result without the literal predicates.

```sh
check=$(printf '%s\n' "$selection" | jq -c '{table:.tables[0],column:"container_name",filters}')
post_dataset distinct "$check" | jq .
post_dataset delete "$selection" | jq '.matched_rows'
```

Expect no matches unless new samples arrived. Distinct and preview checkpoint pending writes, including recovered WAL rows. Neither removes samples. Their immutable catalog snapshot includes that checkpoint and any other flushes published before snapshot acquisition. Queries already in flight can finish against the old state. Appends after the snapshot survive, even at matching historical timestamps. Cascade previews start fresh floating-point accumulators for selected tables at the snapshot boundary. Even an unconfirmed preview can therefore cause a later sum or average to replay a split bucket from raw samples. Subsequent queries see the published deletion. Existing Influx retry deduplication still applies.

## Storage and rollups

Time bounds prune index trees. The reader verifies each selected compressed frame and projects timestamp and predicate columns with the existing dictionary decoder. Discovery also projects the requested column. Matchers evaluate dictionary entries once per block. Regex filters also cache up to 2,048 values of at most 128 bytes per column for the duration of a scan. There is no global tag index. Unbounded discovery reads all compressed frames for the selected table.

Deletion adds a bitmap only to touched blocks. Offsets and row numbers stay stable across append. A checksummed, zstd-compressed BTCONT03 catalog publishes masks, audit records, the previous WAL checkpoint and any replacement windows together. No new daemon is needed. Old binaries reject this catalog. Readers also accept BTCONT01 and the earlier draft BTCONT02. Existing invalidated spans from BTCONT02 continue using raw replay and cannot be retained independently. Subsequent flushes serialize the catalog again, so cost grows with masks and audit history.

* For built-in dimension, grouped and global rollups, cascade masks old fragments and persists corrected buckets in the same commit. Complete time buckets are removed directly. For predicate matches the engine checks the affected dimension tuples and can discard fully covered counted groups without recalculation. It reads surviving samples for partial groups. The preview limits projected cell storage to 128 MiB per block, estimated group storage to 128 MiB per stream and encoded replacement frames to 128 MiB per request. Narrow the request on a limit error.
* With windows.json use include_rollups and specify source tables. Completed windows are reduced again for affected dimension keys using the configured operations. A changed checkpoint or failed materialization invalidates a pending window repair. Resolve unfinished windows before retrying. Repair is bounded to 100,000 rows per window and 64 MiB of replacement batches. Whole windows selected by time alone use one projected target scan. Partially affected windows are read separately. Avoid direct writes to managed targets.
* For ordinary imported tables, include_rollups also selects an existing source_5m sibling. Use this convention only for UTC-aligned five-minute tables where the same text tags identify complete groups. Bounds must align to five minutes. Without a rule the server cannot infer reducers or grouping keys. Do not select by a metric that represents only part of a group. Other independent summary tables must be listed explicitly.

## Reclamation and recovery

For routine cleanup use adaptive compaction. It skips mixed shards below 10% estimated dead bytes, copies intact blocks, and re-encodes surviving rows in partially deleted blocks. Readers already skip fully dead blocks. Both compaction modes retire wholly expired monthly or yearly partitions without rewriting their shards. All streams in a partition must be expired. Raw-only retention can leave live summaries in a mixed shard.

```sh
post_dataset compact '{"confirm":true,"adaptive":true}' | jq .
```

For sparse corrections where disk space matters more than maintenance time, force an attempt on every affected shard. This can involve most of a dataset if the matches span many months. It tries zstd level 6 on each surviving column frame and keeps the shorter compressed representation. Block boundaries, column encodings and checksums for intact blocks remain unchanged. No reader upgrade beyond the deletion-capable version is required.

```sh
post_dataset compact '{"confirm":true}' | jq .
```

Both modes discard replacements unless their file length shrinks. On Unix they also reject an increase in allocated blocks. Skipped shards keep their masks. Highly compressed data may yield no savings. The operation holds the flush lock, so schedule a quiet period and allow room for a second copy of the affected shards. Queries can continue. Ingestion backpressure can produce 429 during long compactions.

The response reports partitions_dropped, shards_skipped, bytes_written (including rejected candidates), bytes_published and bytes_retired. net_shard_bytes is retired minus published bytes. recompressed_bytes_saved counts savings from stronger compression on accepted replacements alone. These figures exclude the catalog and filesystem overhead. Actual free space depends on allocation, snapshots and shared extents after purge.

Verify queries again. Retired files preserve earlier snapshots. Drain all reads and stop separate readers and backup jobs before the following optional purge. The server relies on this operator assertion. Keep the writer serving only the maintenance connection.

```sh
post_dataset compact '{"purge_retired":true,"readers_stopped":true}' | jq .
```

This unlinks retired shards. Logical deletion is unsuitable for secure erasure. Snapshots, backups and stale summaries can retain information. On a crash reopen with a compatible writer. Unpublished tails are discarded, staging catalogs are ignored and unpublished compacted files can be overwritten on retry. Never assemble a backup from individual prefixes. Stop writes, flush, stop the service and copy the entire root with its catalog and WAL. Restore to a new root, verify counts and then switch readers. A post-delete backup retains masks. A pre-delete backup restores the removed rows and omits later writes. To roll back intentionally, restore that earlier backup and reconcile later writes separately. For disaster recovery from an older backup, reapply deletion decisions before serving reads. Reimport of historical source data can also restore matches.

See [measurements and reproduction](selective-delete-benchmark.md).
