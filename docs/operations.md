# Operations and compatibility

Use one writer service per data root. A root can contain run directories, .monitoring catalogs and .host-metrics segments. Keep it on persistent storage supporting file locks and atomic renames. The Docker image prepares /data for UID 1000. Ensure bind mount permissions match the process.

## Health and durability

POST /health, /ready and /status with admin credentials. The healthcheck command probes loopback port 8099. Readiness also checks free disk space, inodes and memory. BT_MIN_FREE_BYTES defaults to 64 MiB. BT_MEMORY_LIMIT_BYTES can set a lower admission budget. Producers should back off on HTTP 429. Set BREAKTEST_DB_ROLE=main only for a read-only service over published runs.

A batch acknowledgment is not a crash-durability guarantee. Periodic checkpoints publish in the background. Stop gracefully with SIGTERM and allow more than BT_SHUTDOWN_TIMEOUT_SECONDS (default 30) for draining. Check the exit code and logs. A restart can leave coverage gaps. Inspect source coverage and reconcile before sealing. Avoid concurrent directory replacement, trimming or deletion while making a backup.

## Backup and restore

Run these commands as the data owner. Write backups outside the data root on protected storage. Check exit status before accepting a backup. Stop writers for a consistent cut across all datasets.

```sh
umask 077
db=./target/release/breaktest-db
# Standard backup, also supported during service operation.
"$db" backup ./data > runs-and-synthetic.tar
# For host telemetry too, stop the service and all external writers first.
"$db" backup ./data --offline-include-host-metrics > all-data.tar
# Restore a trusted backup into a previously nonexistent directory.
python3 tools/restore.py all-data.tar ./restored
"$db" serve ./restored 127.0.0.1:8100
```

The standard command preserves the historical archive contract. It excludes host metrics because their segments are merged during operation. The offline option relies on the operator to stop writers. The synthetic backup pins one catalog and its referenced segments per customer. Live tests recover from checkpoint state.

The Python 3.12+ restore helper checks sealed inventory file hashes and recreates monitoring lock files. It refuses to merge into an existing directory. On error, keep the staging copy isolated. Verify run IDs, coverage, historical queries, synthetic counts and host series before promotion. It does not reconstruct application metadata, credentials or Studio archive envelopes.

## Upgrading

The engine reads breaktest-run-bundle-v1, v2 and retained v3 directories. Existing readers may have additional limits on sampler counts, metadata sizes or packed JVM blocks. New writes must be tested with the intended rollback binary. Use the same admin secret across restarts. Keep an untouched backup and prior image digest.

```sh
python3 tools/roundtrip.py target/release/breaktest-db --previous /path/to/previous/breaktest-db
```

This checks generated native runs, synthetic results and host metrics in both directions. The previous binary must support these routes and the standard backup command. Also test copies of actual historical bundles and interrupted runs. Never point an unverified downgrade at the sole copy of a store. If older readers cannot understand new data, retain the compatible reader and reconcile new runs against a separate restored copy.
