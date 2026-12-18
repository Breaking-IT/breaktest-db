# Measuring database CI

Compare pull request runs on the same application revision. Keep Cargo.lock,
the Rust sources, tests, reference commit, benchmark settings and performance
thresholds identical. Record the first run separately from a repeat on the
same commit so a cache hit is visible. Include links to the Actions runs.

Use the timestamps from GitHub Actions for each attempt. Report three durations
in seconds.

- **Wall time** measures the wait from workflow creation to the last job finishing.
  For a rerun, use the start of that attempt instead of the original creation time.
- **Execution path** sums job durations along the longest chain of dependencies,
  including artifact transfer. This estimates elapsed time without runner queues.
- **Runner time** sums all job durations, including work that ran in parallel.
  Count a separate push workflow when comparing the cost of updating an open PR.

A runner capacity cancellation is an incomplete sample. Record it separately.
For investigation, inspect the individual jobs and steps with
`gh run view RUN_ID --attempt N --json jobs` and check cache restore logs.

## Workflow layout

An open PR runs the Database workflow on its merge commit. A newer event for
the same PR cancels obsolete checks. Pushes to main and version tags still run
independently. For a branch without a PR, use the manual Database workflow
once this workflow is on main. Release branch pushes also rehearse packaging.
Only a newer push to the same rehearsal branch cancels a rehearsal.

Embedded tests run on Linux, Windows and Intel macOS on PRs. Pushes to main,
version tags and manual runs use ARM64 macOS in place of Intel. Packaging
tests both Mac architectures. The two Mac jobs split the integration and library
tests. The integration job also checks checksums with JSON insertion order
preserved. The embedded test profile omits debug symbols and keeps debug
assertions. Embedded library tests use four threads. Service tests keep the
single-threaded release profile run to isolate process-wide state.

Cargo caches keep dependencies separate by job, platform and benchmark variant.
The two build jobs upload fresh release executables. Both downstream jobs
verify the compiler versions before using the binaries. The compatibility job
runs the service checks and fixed-layout workload. The performance job runs
the [paired comparison](schema-benchmark.md) on its own Linux runner.
Rerun all jobs if the intermediate binaries have expired after seven days.
The release workflow builds its own packages independently of CI artifacts.
