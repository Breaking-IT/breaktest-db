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
| Live run `config.json` | `storage_format_version: 1` or absent on older runs | Checkpoint recovery follows `recovery_contract`. Inspect the aggregate flags for available reductions. | Resume and seal normally. |
| Sealed run `bundle.json` | `breaktest-run-bundle-v1` | Individual compressed checkpoint deltas, with files listed in the inventory. | Read directly. |
| Sealed run | `breaktest-run-bundle-v2` and storage version 2 | Indexed checkpoints in `sealed-manifest.bin`. Check the inventory for optional summaries and hardware snapshots. | Current standard bundle. |
| Sealed run | `breaktest-run-bundle-v3` and storage version 3 | V2 layout plus a retained TimescaleDB aggregate snapshot. Expired raw samples cannot be recovered from it. | Used for retained imports. Keep ordinary V2 runs as they are. |
| Dataset `profile.json` | Storage version 1 or an older profile without a partition | Generation directories. Bounded datasets can seal. Legacy continuous datasets can keep appending generations. | Optional for continuous datasets only. |
| Dataset `profile.json` | Storage version 2 or an older profile with a calendar partition | Yearly or monthly containers plus any historical generations. Tables specify timestamp units. Rollups specify available resolutions. | Default continuous layout. Existing summaries can accelerate compatible aggregate requests. |
| Dataset `profile.json` | Storage version 3 | Calendar containers with `aggregate_rollups`. Independent multi-field streams carry exact integer statistics and ordered floating sums. | Opt in at creation. Use a reader supporting version 3. |
| Dataset `profile.json` | Storage version 4 | Calendar containers with `grouped_rollups`. Each summary key contains a bucket and a tuple of nullable dimensions. Global levels are optional. | Use a version 4 reader for these datasets. Existing datasets remain readable without conversion. |
| Synthetic catalog `native.json` | `version: 2` | Tenant partition inventory with separate raw and aggregate streams. | Read directly. Enterprise controls retention. |
| Host and synthetic `seal.json` | `breaktest-monitor-segment-v1` | Indexed monitoring columns and row fingerprint. | Read directly. |
| Dataset generation `seal.json` | `breaktest-dataset-segment-v2` | Adaptive column encoding within a generation. Segment versions are independent of profile versions. | Read directly. |

At creation, nonempty [grouped_rollups](datasets.md#multidimensional-rollups) select dataset format 4. With only global `aggregate_rollups`, the storage version remains 3. A `group_by` read works against older formats using their raw rows. Application profiles still use `version: 1`. Existing datasets, native run storage, retention and synthetic monitoring are unchanged. Profiles and their fingerprints are immutable. To add or change materialized levels for existing data, create a new dataset with the desired profile and replay the retained raw rows in their original order. Check counts and aggregate responses against the original, including partial windows and any late rows, before switching clients. Keep the original for rollback. The `upgrade` operation enables calendar writes for legacy continuous generations and does not backfill new levels.

When sealing a run, DB verifies each checkpoint and retains its block inventory, file extents, labels and series additions. The indexed pack keeps the latest recovery snapshot intact. Earlier records can omit superseded snapshots and repeated schemas. Readers restore the final state and apply dictionary additions in generation order. Keep the whole pack with the segment files listed in the bundle. This compaction runs during sealing and leaves existing sealed bundles and live recovery checkpoints untouched.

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

### Encoding workers and aligned checkpoints

The shared encoding pool starts workers as needed. Its default maximum is the
smaller of eight and the available CPU count. `BREAKTEST_DB_ENCODE_THREADS`
can override the maximum with a positive integer. Checkpoint publication gets
priority over queued encodes.

When aligned checkpoints are enabled, a busy publisher can miss a block
boundary. The next opportunistic checkpoint waits for another exact boundary
to avoid splitting a block. Configured exposure, time, explicit checkpoint
and finalization triggers still apply. A watermark advances query visibility
independently of the on-disk checkpoint.

### Sealed HTTP reader stalls

The HTTP server normally waits for a sealed reader without an internal deadline.
To bound periods with no progress on the private reader socket, set
`BT_SEALED_READER_TIMEOUT_SECONDS` to a positive whole number of seconds.
Leaving it unset or setting it to zero preserves the default. Choose a value
above the longest expected gap between reads and below the HTTP client timeout.
A legitimate long query can exceed this bound before returning its first byte.

Before the HTTP response starts, a reader socket timeout logs
`sealed_reader_timeout`, returns HTTP 503 and retires that reader from the
pool. An independent request can reopen the same sealed run. Other in-flight
calls keep their reader handles. A timeout after streaming starts interrupts
the response. Clients should discard incomplete bodies. This setting does
not limit total query duration, TCP connection setup or embedded reads.

## Backup and restore

Run these commands as the data owner. Write backups outside the data root on protected storage. Check exit status before accepting a backup. Stop writers for a consistent cut across all datasets.

```sh
umask 077
db=./target/release/breaktest-db
# Standard backup, also supported during service operation.
"$db" backup ./data > runs-and-synthetic.tar
# To include host telemetry and generic datasets, stop the service and all external writers first.
"$db" backup ./data --offline-include-host-metrics > all-data.tar
# Restore a trusted backup into a previously nonexistent directory.
python3 tools/restore.py all-data.tar ./restored
"$db" serve ./restored 127.0.0.1:8100
```

The standard command preserves the historical archive contract. It excludes both host metrics and generic datasets. To include `.datasets`, flush the writable owner, stop all writers and use the offline command. Back up the entire dataset directory including its catalog and profile. The offline option relies on the operator to stop writers. The synthetic backup pins one catalog and its referenced segments per customer. Live tests recover from checkpoint state.

The Python 3.12+ restore helper checks sealed inventory file hashes and recreates monitoring lock files. It refuses to merge into an existing directory. On error, keep the staging copy isolated. Verify run IDs, coverage, historical queries, synthetic counts and host series before promotion. It does not reconstruct application metadata, credentials or Studio archive envelopes.

## Upgrading

For generic continuous datasets, follow the [container upgrade sequence](continuous-storage.md#compatibility-and-retention). Verify recent and historical ranges on the restored root. Switching a dataset to containers is explicit. Older binaries cannot read the upgraded profile.

The engine reads breaktest-run-bundle-v1, v2 and retained v3 directories. Existing readers may have additional limits on sampler counts, metadata sizes or packed JVM blocks. New writes must be tested with the intended rollback binary. Use the same admin secret across restarts. Keep an untouched backup and prior image digest.

```sh
python3 tools/roundtrip.py target/release/breaktest-db --previous /path/to/previous/breaktest-db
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
