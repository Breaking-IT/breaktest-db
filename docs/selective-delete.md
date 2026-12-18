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

Inspect matched_rows for every table, total, affected_segments (raw blocks), partitions, estimated_bytes, replacement_rows and elapsed_us. The estimate prorates compressed frames by matched rows. It cannot predict actual space savings. A rebuilt window contributes the old rows being replaced to total. Review every expanded table before confirming.

Both requests accept optional start inclusive and end exclusive, in native table ticks. One request requires matching units. Omitted bounds cover nonnegative timestamps below signed 64-bit maximum. Filters use AND, for example `[["host","eq","build01"],["container_name","starts_with","bt-"]]`. Delete requires at least one filter. Up to 32 predicates fit in an 8 MiB request.

* eq, ne, in and not_in accept typed scalar values or lists of 1–65,536 values for list operators. Comparisons use normalized stored bytes. Only is_null and is_not_null select by nullness.
* Text supports starts_with, not_starts_with and ends_with. Regex is unsupported. Text lists and suffixes also work on aggregate. Query retains its original semantics.
* Negative conditions may match almost all data. Prefer an explicit allowlist of names to remove and add a host predicate where names recur.

## Confirm and verify

Only execute after reviewing the preview. The confirmation applies to the saved positions. Execution accepts no replacement predicates.

```sh
execution=$(printf '%s\n' "$preview" | jq -ce 'select(.total>0) | {dry_run:false,confirmation}')
post_dataset delete "$execution" | jq .
```

Retry the same execution body after an uncertain response. A committed identifier returns its original counts after restart or compaction. One pending preview lives in memory per dataset. A new successful preview, compaction or restart invalidates uncommitted identifiers. A 409 requires a fresh review. Keep the confirmation and counts in the maintenance record. The catalog retains commit time, identifier and counts, and the server logs the result without the literal predicates.

```sh
check=$(printf '%s\n' "$selection" | jq -c '{table:.tables[0],column:"container_name",filters}')
post_dataset distinct "$check" | jq .
post_dataset delete "$selection" | jq '.matched_rows'
```

Expect no matches unless new samples arrived. Distinct and preview checkpoint pending writes, including recovered WAL rows. Neither removes samples. Their immutable catalog snapshot includes that checkpoint and any other flushes published before snapshot acquisition. Queries already in flight can finish against the old state. Appends after the snapshot survive, even at matching historical timestamps. Subsequent queries see the published deletion. Existing Influx retry deduplication still applies.

## Storage and rollups

Time bounds prune index trees. The reader verifies each selected compressed frame and projects timestamp and predicate columns with the existing dictionary decoder. Discovery also projects the requested column. There is no global tag index. Unbounded discovery reads all compressed frames for the selected table.

Deletion adds a bitmap only to touched blocks. Offsets and row numbers stay stable across append. A checksummed, zstd-compressed BTCONT02 catalog publishes masks, audit records, the previous WAL checkpoint and any replacement windows together. No new daemon is needed. Old binaries reject this catalog. Subsequent flushes serialize the catalog again, so cost grows with masks and audit history.

* Built-in dimension, grouped and global rollups automatically fall back to surviving raw rows for queries overlapping the first through last deleted tick per table. This recomputes partial buckets correctly but can slow wide Grafana ranges. Compaction retains this fallback and old internal summary bytes.
* With windows.json use include_rollups and specify source tables. Completed windows are reduced again for affected dimension keys using the configured operations. A changed checkpoint invalidates the preview. Repair is bounded to 100,000 rows per window and 64 MiB of replacement batches. It reads affected windows separately. Avoid direct writes to managed targets.
* For ordinary imported tables, include_rollups also selects an existing source_5m sibling. Use this convention only for UTC-aligned five-minute tables where the same text tags identify complete groups. Bounds must align to five minutes. Without a rule the server cannot infer reducers or grouping keys. Do not select by a metric that represents only part of a group. Other independent summary tables must be listed explicitly.

## Reclamation and recovery

For sparse cleanup leave the masks in place. Compaction holds the flush lock, copies untouched blocks and re-encodes surviving rows in affected shards. Budget free space for a second copy of those shards. Backpressure can produce 429 during long compactions. Use a quiet period. Compression changes can increase total size.

```sh
post_dataset compact '{"confirm":true}' | jq .
```

Verify queries again. Retired files preserve earlier snapshots. Drain all reads and stop separate readers and backup jobs before the following optional purge. The server relies on this operator assertion. Keep the writer serving only the maintenance connection.

```sh
post_dataset compact '{"purge_retired":true,"readers_stopped":true}' | jq .
```

This unlinks retired shards. Logical deletion is unsuitable for secure erasure. Snapshots, backups and stale summaries can retain information. On a crash reopen with a compatible writer. Unpublished tails are discarded, staging catalogs are ignored and unpublished compacted files can be overwritten on retry. Never assemble a backup from individual prefixes. Stop writes, flush, stop the service and copy the entire root with its catalog and WAL. Restore to a new root, verify counts and then switch readers. A post-delete backup retains masks. A pre-delete backup restores the removed rows and omits later writes. To roll back intentionally, restore that earlier backup and reconcile later writes separately. For disaster recovery from an older backup, reapply deletion decisions before serving reads. Reimport of historical source data can also restore matches.

See [measurements and reproduction](selective-delete-benchmark.md).
