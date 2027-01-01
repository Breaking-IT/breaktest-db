# P0 durability and differential checks

This is a destructive **test fixture**. It kills only its own test servers, writes synthetic data, deletes selected synthetic rows, and deliberately breaks a copy of a test WAL. Run it in a new private disk directory. No connection arguments point to a running database. The harness requires an ordinary non-root Linux user with Docker access, cgroup v2, a C++17 compiler and Python 3.11+ with SQLite. Use a host with enough spare capacity for sustained writes and reads. The loader checks free space as it runs.

The client runs outside the server cgroup. Each database gets a four-CPU quota, 512 MiB of memory and no swap. The harness checks the kernel's limits after every start. The runtime image must already exist locally as `breakingit/breaktest-db-standalone:0.6.0`. It supplies the OS and utilities. The actual executable is mounted read-only. The ports are ephemeral, bound only to loopback, and each server has a new admin token. Keep the generated `.cfg` files private.

## Setup

Prepare two native Linux x86-64 server binaries with `cargo build --release --locked` in the respective source checkouts. For a single-version regression run both variables may point to the same executable. To reproduce the recorded comparison, use the code at `5912413` for the load and `7af3a78` for the corrected reader. From the repository root, with the three environment variables set, run the following.

```sh
set -eu
umask 077
work=$(mktemp -d "${SCRATCH_PARENT:?}/btdb-p0.XXXXXXXX")
cp tools/p0/*.py tools/p0/*.cpp tools/request_fixture.cpp "$work/"
cp "${LOAD_BINARY:?}" "$work/breaktest-db"
cp "${FIXED_BINARY:?}" "$work/fixed-db"
cd "$work"
g++ -O3 -march=native -std=c++17 -shared -fPIC stream.cpp -o stream.so
g++ -O3 -march=native -std=c++17 oracle.cpp -o oracle
```

Generate the independent histogram and per-sampler reference and load the data. The generator uses the same schema and distribution as the original request replay but a seed per batch. For a smoke test substitute 300 for 100000 in both commands and use fewer random windows. The report validator below expects a full billion.

```sh
./oracle 100000 > billion.oracle
python3 load.py 100000 billion > billion.log
python3 check.py billion audit > audit.log
python3 reopen.py billion corrected > switch.log
python3 whole.py corrected > whole.log
python3 check.py corrected 98 > random.log
python3 check.py corrected audit > finalaudit.log
```

- The loader uses four producer threads and 10,000 rows per request. It periodically waits for each set of 100 batches to finish, checks free space and samples memory. Live reads alternate SQL and JSON against already acknowledged ranges. Only a pre-admission 429 is retried. Any other unexpected response aborts the run.
- A successful load ends in SIGKILL, restart and flush. The audit checks totals, a combined predicate, a forced scan and every ten-second batch in shuffled ranges. The switch stops the first server before starting the second. File cache eviction is advisory and restricted to generated files.
- The oracle regenerates the source wire payload and parses its numeric fields independently. It uses no database code. The second reader checks exact ranks and group sums. Ten more ranges use additive SQLite references. The final window suite builds SQLite tables from raw generated rows, including the first and last 30,000 rows. It compares all fields, ordered projections, predicates, groupings and interpolated percentiles. Use the same compiler and standard library for both fixture binaries because the normal distribution implementation can vary.

## Faults and mutations

Run the following separately in another newly prepared scratch directory with the corrected build as `breaktest-db`. Use a new directory or new store names after any failed attempt.

```sh
python3 failures.py crash killtest 16 > crash.log
python3 failures.py full quota80 > quota80.log
python3 mutations.py change 12 > mutations.log
python3 torn.py torn1 > torn.log
python3 load.py 1000 retest > retest.log
python3 check.py retest audit > recheck.log
python3 -c 'from lab import Lab; Lab("retest").remove()'
```

The crash test allows an in-flight batch to be wholly present or wholly absent, and requires every acknowledged batch to be present once. It checks counts and three sums for every recovered batch. The full-disk test fills a separate 80 MiB tmpfs inside the disposable container. The torn-record test first saves the intact record, then starts with a shortened copy and verifies rejection before restoring it.

Collect only the named logs in a results directory. Run `python3 tools/p0/report.py RESULTS_DIRECTORY` from the repository root to verify completeness and emit the measurements as JSON. The checker uses assertions. Do not run these programs with Python optimization enabled.

Remove the final reader from its own private working directory after collecting the logs with `python3 -c 'from lab import Lab; Lab("corrected").remove()'`. Fault tests remove their own containers on success. On failure check the container label against the private directory name and remove only that run's containers. Remove the generated scratch directories after inspecting the results. Never prune shared volumes or clear host caches.

## Request IDs

Run these in a fresh private lab as above with the candidate binary. For the unkeyed baseline omit `--ids` and use a different, new store name for each run.

```sh
python3 load.py 1000 keyed --ids > keyed.log
python3 check.py keyed audit > keyed.audit
python3 -c 'from lab import Lab; Lab("keyed").remove()'
python3 failures.py retry tries 16 > tries.log
```

The retry test kills the server during four concurrent producers, validates the recovered prefix and resends every attempt with its original ID, checking the duplicate flag, counts and three sums for each batch. Each round keeps fewer than 128 requests in flight or pending reconciliation. The local Rust test `cargo test --locked --lib power_loss_before_directory_sync_both_namespace_outcomes` models both outcomes of a renamed WAL file before its directory sync. It never powers down the host.
