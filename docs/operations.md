# Operations and compatibility

Use one writer service per data root. A root can contain run directories, `.monitoring` catalogs, `.datasets` containers and `.host-metrics` segments. Keep it on persistent storage supporting file locks and atomic renames. The Docker image prepares /data for UID 1000. Ensure bind mount permissions match the process.

## Storage versions and migration

BreakTest DB chooses a reader by artifact type and storage format. A single
root can contain many supported formats. Keep readers for earlier formats
across releases, including when a newer layout becomes the write default.
Opening data never initiates a format migration.

New run configurations and dataset profiles use `storage_format_version`.
Existing monitoring formats keep their established identifiers. The
`version` in an application or dataset profile describes the input schema.
The DB assigns storage versions, so leave them out of create requests.
A historical software release stamp has no bearing on compatibility.

### Compatibility matrix

All rows below are readable. The format determines how to decode the data.
Check the listed flags, schema and inventory before offering a feature.

| Artifact | Accepted identifier | Available data and capabilities | Migration |
| --- | --- | --- | --- |
| Live run `config.json` | `storage_format_version: 2` | Existing v0.5.0 runs can contain compact columns. | Resume with a compact-capable reader. Sealing preserves the v4 or v5 marker. |
| Sealed run | Bundle v4 or retained v5 | Compact-capable variant of v2 or v3 respectively. Marker and numeric version must agree. | Use updated tools or make a legacy copy. |
| Live run `config.json` | `storage_format_version: 1` or absent on older runs | Checkpoint recovery follows `recovery_contract`. Inspect the aggregate flags for available reductions. | Default for new runs. Historical opt-in compact runs still need a compact-capable reader. |
| Sealed run `bundle.json` | `breaktest-run-bundle-v1` | Individual compressed checkpoint deltas, with files listed in the inventory. | Read directly. |
| Sealed run | `breaktest-run-bundle-v2` and storage version 2 | Indexed checkpoints in `sealed-manifest.bin`. Check the inventory for optional summaries and hardware snapshots. | Default for newly sealed runs and replayed copies. |
| Sealed run | `breaktest-run-bundle-v3` and storage version 3 | V2 layout plus a retained TimescaleDB aggregate snapshot. Expired raw samples cannot be recovered from it. | Used for retained imports. Keep ordinary V2 runs as they are. |
| Dataset `profile.json` | Storage version 1 or an older profile without a partition | Generation directories. Bounded datasets can seal. Legacy continuous datasets can keep appending generations. | Optional for continuous datasets only. |
| Dataset `profile.json` | Storage version 2 or an older profile with a calendar partition | Yearly or monthly containers plus any historical generations. Tables specify timestamp units. Rollups specify available resolutions. | Default continuous layout. Existing summaries can accelerate compatible aggregate requests. |
| Dataset `profile.json` | Storage version 3 | Calendar containers with `aggregate_rollups`. Independent multi-field streams carry exact integer statistics and ordered floating sums. | Opt in at creation. Use a reader supporting version 3. |
| Dataset `profile.json` | Storage version 4 | Calendar containers with `grouped_rollups`. Each summary key contains a bucket and a tuple of nullable dimensions. Global levels are optional. | Use a version 4 reader for these datasets. Existing datasets remain readable without conversion. |
| Dataset `catalog.bt` | `BTCONT06` | [Additive schema changes](schema-bulk.md) over the immutable creation profile. | Requires compatible readers and writers. Older binaries reject this catalog. |
| Synthetic catalog `native.json` | `version: 2` | Tenant partition inventory with separate raw and aggregate streams. | Read directly. Enterprise controls retention. |
| Host and synthetic `seal.json` | `breaktest-monitor-segment-v1` | Indexed monitoring columns and row fingerprint. | Read directly. |
| Dataset generation `seal.json` | `breaktest-dataset-segment-v2` | Adaptive column encoding within a generation. Segment versions are independent of profile versions. | Read directly. |

At creation, nonempty [grouped_rollups](datasets.md#multidimensional-rollups) select dataset format 4. With only global `aggregate_rollups`, the storage version remains 3. A `group_by` read works against older formats using their raw rows. Application profiles still use `version: 1`. Existing datasets, native run storage, retention and synthetic monitoring are unchanged. Profiles and their fingerprints are immutable. To add or change materialized levels for existing data, create a new dataset with the desired profile and replay the retained raw rows in their original order. Check counts and aggregate responses against the original, including partial windows and any late rows, before switching clients. Keep the original for rollback. The `upgrade` operation enables calendar writes for legacy continuous generations and does not backfill new levels.

### Migration policy

- **Compatible.** Continue using the existing reader. A missing version is
  accepted only for recognized legacy layouts. Preserve the original profile
  bytes because calendar catalogs bind their fingerprint to the profile.
- **Optional.** Recommend conversion when an identifiable benefit justifies
  the time, disk space and downtime. For example, an administrator can
  [upgrade continuous writes](continuous-storage.md) with
  `POST /datasets/{id}/upgrade` and an empty JSON object. Future writes use
  yearly containers. Historical generations remain queryable and retain
  their original scan cost. Repeating the operation is safe.
- **Required.** If direct support must eventually end, provide a tested
  converter or a supported intermediate reader before retiring the old
  reader. For an unknown newer format, use a compatible reader. Never edit
  the version number to bypass a rejection.

Before conversion, back up the full dataset, verify a restore and upgrade
all readers. Convert explicitly on the writable owner. Validate row counts,
time ranges, raw values and rollups after reopening. Keep the original
backup until verification succeeds. A downgrade may require restoring
that copy and reconciling later writes. Backward compatibility means newer
readers understand historical data. Older binaries may reject new profiles.

### Release checklist

1. Review each artifact independently. Can the existing reader safely
   decode new writes and interpret all required data? Keep its version for
   performance changes, bug fixes, new queries over existing data, and
   compression improvements using existing encodings.
2. Bump the affected format when a reader needs new decoding or interpretation
   rules, such as a new physical type, codec, required index or file layout.
   Preserve older read paths. A bump can be necessary even when conversion
   of existing data offers no benefit.
3. Update the matrix with the new capabilities and migration choice. Test
   historical fixtures, unknown-version rejection, reopen, backup and
   restore. For conversions, test repeated execution and mixed history.
   Recheck native run throughput, CPU, memory, query latency and size.

## Health and durability

POST /health, /ready and /status with admin credentials. The healthcheck command probes loopback port 8099. Readiness also checks free disk space, inodes and memory. BT_MIN_FREE_BYTES defaults to 64 MiB. BT_MEMORY_LIMIT_BYTES can set a lower admission budget. Producers should back off on HTTP 429. Set BREAKTEST_DB_ROLE=main only for a read-only service over published runs.

A batch acknowledgment is not a crash-durability guarantee. Periodic checkpoints publish in the background. Stop gracefully with SIGTERM and allow more than BT_SHUTDOWN_TIMEOUT_SECONDS (default 30) for draining. Check the exit code and logs. A restart can leave coverage gaps. Inspect source coverage and reconcile before sealing. Avoid concurrent directory replacement, trimming or deletion while making a backup.

## Compacting saved runs

The periodic checkpoint timer skips idle intervals. New seals keep each
generation's incremental inventory and the final recovery state. They omit
superseded snapshots and repeated schemas. Watermarks, finish barriers and
monitoring updates still trigger persistence even without new request samples.

For an existing run, back up the data root, stop the service and close embedded
handles. Run the following as the storage owner, substituting the data root and
run ID. Both `ROOT/RUN_ID/data` and direct `ROOT/RUN_ID` bundles are supported.

```sh
btdb-cli compact ROOT RUN_ID
```

The embedded equivalent is `Embedded::compact(root, id)`. This offline
operation requires hard links and atomic directory exchange on the same
filesystem. It reads all checkpoints and verifies segment checksums, so allow
time for a full read and free space for the new manifest. Samples and summaries
remain byte-identical. The command stages a replacement, validates the
inventory and reopens it before swapping directories. It refuses unpublished
runs. Never run it concurrently with a writer, backup or directory replacement.

The JSON result reports `changed`, `before_bytes` and `after_bytes` for the
checkpoint files. A rewrite that saves no space leaves the original in place.
A smaller v1 bundle becomes v2. Packed v2 through v5 bundles keep their
versions. Reopen the result and check coverage and totals before discarding
the backup. Compaction preserves any gaps and incomplete-run warnings.

## Backup and restore

Run these commands as the data owner. Write backups outside the data root on protected storage. Check exit status before accepting a backup. Stop writers for a consistent cut across all datasets.

```sh
umask 077
db=./target/release/btdb-cli
# Standard backup, also supported during service operation.
"$db" backup ./data > runs-and-synthetic.tar
# To include host telemetry and generic datasets, stop the service and all external writers first.
"$db" backup ./data --offline-include-host-metrics > all-data.tar
# Restore a trusted backup into a previously nonexistent directory.
python3 tools/restore.py all-data.tar ./restored
./target/release/btdb serve ./restored 127.0.0.1:8100
```

The standard command preserves the historical archive contract. It excludes both host metrics and generic datasets. To include `.datasets`, flush the writable owner, stop all writers and use the offline command. Back up the entire dataset directory including its catalog and profile. The offline option relies on the operator to stop writers. The synthetic backup pins one catalog and its referenced segments per customer. Live tests recover from checkpoint state.

The Python 3.12+ restore helper checks sealed inventory file hashes and recreates monitoring lock files. It refuses to merge into an existing directory. On error, keep the staging copy isolated. Verify run IDs, coverage, historical queries, synthetic counts and host series before promotion. It does not reconstruct application metadata, credentials or Studio archive envelopes.

## Upgrading

For generic continuous datasets, follow the [container upgrade sequence](continuous-storage.md#compatibility-and-retention). Verify recent and historical ranges on the restored root. Switching a dataset to containers is explicit. Older binaries cannot read the upgraded profile.

The engine reads breaktest-run-bundle-v1 through v5 directories. Existing readers may have additional limits on sampler counts, metadata sizes or packed JVM blocks. New writes must be tested with the intended rollback binary. Use the same admin secret across restarts. Keep an untouched backup and prior image digest.

```sh
python3 tools/roundtrip.py target/release/btdb --previous /path/to/previous/breaktest-db
```

This checks generated native runs, synthetic results and host metrics in both directions. The previous binary must support these routes and the standard backup command. Also test copies of actual historical bundles and interrupted runs. Never point an unverified downgrade at the sole copy of a store. If older readers cannot understand new data, retain the compatible reader and reconcile new runs against a separate restored copy.

### Version 1 release checks

On a POSIX host with Python 3.12 or later and `zstd`, exercise the release and rollback binaries using temporary storage. The optional profile must be the same application profile used by both binaries. Omit `--legacy` if a historical continuous generation writer is unavailable.

```sh
python3 tools/recovery_compat.py target/release/breaktest-db \
  --previous "$ROLLBACK_DB" --profile "$ENTERPRISE_PROFILE" --legacy "$GENERATION_WRITER"
```

The [recovery test](../tools/recovery_compat.py) kills its own test server after an acknowledged batch, beyond a published checkpoint. It checks the recovered rows and coverage gap, rejects a stale incarnation, replays the missing batch from the test producer and retries it. The restored run must contain every expected row exactly once and retain the recorded uncertainty about coverage. Actual producers may lack a copy of the lost batch. Acknowledgment alone never promises crash durability.

The test also builds both v1 marker forms from the test run's unchanged compressed checkpoint records, without the optional cached summary. It checks raw and chart queries after backup and restore, and exercises reads and appends on generation datasets without upgrading their profiles. Keep an independent check with original historical files. A reconstructed inventory exercises the layout but cannot establish support for every historical encoder or optional field.

For an original sealed v1 result, add `--v1-bundle /path/to/bundle.json` to the command above. Repeat the flag for additional runs. Use a trusted, stationary copy containing raw requests. The check verifies the inventory and stages only those files and the marker in a temporary store. The previous binary and the candidate must return the same raw sample, first minute of charts, final statistics, transaction aggregates and pooled timings. Both readers repeat the comparison after a backup and restore. The check verifies the marker bytes and file hashes after each pass. It never serves the source directory.

For continuous datasets, supply two historical binaries to exercise both
the optional upgrade and direct reopen paths. The first must write generation
directories. The second must write calendar containers. The test verifies
that an append and restart preserve the original calendar profile byte for byte.

```sh
python3 tools/continuous_compat.py target/release/breaktest-db \
  --previous /path/to/generation-writer \
  --calendar-previous /path/to/calendar-writer
```

## Retiring an unresponsive producer

Use this only when **every producer lane** can maintain a heartbeat, including
during ramp-up, pauses, long requests, backpressure and final drain. One
generator may own several lanes. Each token renews only its own lane.

Set `profile.settings.producer_timeout_ms` on `/profiles/create` or
`producer_timeout_ms` on `/runs/create`. Omit it or use zero to disable
retirement (the default). The shared run engine accepts 1,000 to 86,400,000 ms.
For example, with a 60,000 ms timeout, send activity every 10 seconds.

- First producer contact starts the timer for every lane. The database uses
  monotonic receiver time. Provisioning time, downtime and sample timestamps
  do not consume the timeout. On reopen active timers start again at first contact.
- Successful hello, accepted batches and watermarks count as activity. An idle
  producer can POST an empty body to `/runs/<id>/heartbeat` with its bearer
  token and current `X-Incarnation`. This changes neither sequence nor watermark.
- Check `sources[].lifecycle` in the run snapshot. After half the timeout the
  lane is `suspect`. Contact restores it to `active` until the timer retires it.
  The timer normally checks every 100 ms and can be delayed by a busy writer.
- On expiry the database checkpoints a `producer_timeout` gap starting at the
  last promised second. The gap stays open because the lost tail is unknown.
  Previously received data stays available. A retired lane cannot submit late
  corrections or reconnect, even after recovery. Its token receives HTTP 409.
  Start a new run if the original workload is required. Do not downgrade the
  writer of a live run with expired producers.
- The remaining lanes can close seconds and build minute summaries. Once they
  finish, the application can finalize normally. The sealed result retains
  `run_complete=false` and the gap. A database timeout cannot stop an external
  generator or complete an application's separate scheduling workflow.

## Changing request column formats

New runs use live format 1 and canonical BTC3 request columns. They seal
as v2 bundles, or v3 with a retained TimescaleDB snapshot. The wire
protocol is unchanged. Canonical columns favor ingest and query speed
and can take more disk space than compact columns.

When a v0.5.0 compact run resumes, the server keeps its checkpointed
blocks and writes new blocks in canonical form. The resulting v4 or v5
bundle requires a compact-capable reader. This also applies to historical
live format 1 runs that opted into compact columns. To use an older reader,
replay a sealed run into a new v2 copy.

The deprecated `compact_request_columns` field accepts only booleans.
On `/runs/create` and `/profiles/create` either value selects canonical
columns. On `/runs/{id}/trim`, supplying either value requires a distinct
`target_run_id` to protect the source. Omit the field for an in-place trim.
An in-place trim also re-encodes the remaining rows and replaces a compact
bundle with a v2 bundle.

Back up the store first. Use a current writable server on loopback and
set `BREAKTEST_DB_ADMIN_TOKEN` in the environment. Allow free space for
a second complete copy. Choose an unused run ID.

```sh
python3 tools/migrate_run_columns.py shop shop_v2 --port 8080
```

The tool explicitly requests canonical output so it also works against
v0.5.0. The deprecated `--legacy` option has the same effect as omitting it.
The tool calls the admin trim endpoint with the full time range. It
requires sealed input and a different target ID. It leaves the original
directory in place, recreates derived data and verifies row counts and
distinct tags after publication. The copy has a new run identity and
new replay receipts. Source numbers, coverage gaps and per-request tag
associations survive replay. It cannot reconstruct removed detail or
rewrite retained TimescaleDB snapshots. Back up retained runs as-is.
Keep the original until the intended application and rollback readers
have opened the copy.
