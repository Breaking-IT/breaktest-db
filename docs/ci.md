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
