# BreakTest DB releases

Preparing an upgrade from 0.6.1? Read the [0.7.0 release notes and rollback requirements](release-notes/0.7.0.md) before enabling keyed writes.

Choose a version from [GitHub Releases](https://github.com/Breaking-IT/breaktest-db/releases). Use `amd64` for Intel and AMD x86-64 machines or `arm64` for Apple Silicon and ARM64 Linux. Run `uname -m` to check your machine.

| Platform | Download | Installed commands |
| --- | --- | --- |
| Debian or Ubuntu | `.deb` | `/usr/bin/btdb` and `/usr/bin/btdb-cli` |
| Fedora or compatible RPM distribution | `.rpm` | `/usr/bin/btdb` and `/usr/bin/btdb-cli` |
| macOS | `.pkg` | `/usr/local/bin/btdb` and `/usr/local/bin/btdb-cli` |
| Linux or macOS | `.tar.gz` | `./btdb` and `./btdb-cli` |

[DB Studio](studio.md) ships separately in 0.7.0 as `btdb-studio-<version>-<os>-<arch>.tar.gz`. The database archives start with `breaktest-db-`.

Download the matching asset and `SHA256SUMS` to the same directory. Check the filename and digest before installation. For example, for the Linux ARM64 archive of version 0.7.0, run the following.

```sh
file=breaktest-db-0.7.0-linux-arm64.tar.gz
grep -F "  $file" SHA256SUMS | shasum -a 256 -c -
tar -xzf "$file"
./btdb --version
```

Linux archives use glibc and libgcc from the host. The release builds use Ubuntu 22.04. Install a local package with `sudo apt install ./<filename>.deb`, `sudo dnf install ./<filename>.rpm`, or the macOS Installer. Packages are unsigned and the macOS installer is not notarized. If local policy blocks installation, use the archive or [build from source](install.md). Checksums detect corruption and do not authenticate the publisher.

In 0.7.0 the server and CLI are separate executables. Keep the `breaktest-db` compatibility launcher beside both executables when moving them. They leave service startup, credentials and data directories to the operator. Follow [Run btdb locally](install.md#run-btdb-locally) to start the daemon and load the token. If you already run a service, keep using its existing data directory, credentials and configuration. Bare `btdb start` defaults to a new location under your home directory.

## Grafana datasource

The release workflow builds a separate `breakingit-breaktest-datasource-<version>.zip`
using the DB package version in `Cargo.toml`. The archive contains Linux and macOS
backends for both architectures. It is included in `SHA256SUMS`. For releases
that predate plugin packaging, use the [plugin build and installation guide](../grafana/breaktest-datasource/README.md).
The **Grafana datasource** workflow also builds a standalone artifact without publishing a release.

## Docker

Use the [direct Docker Hub instructions](docker.md#run-directly-from-docker-hub) for Linux AMD64 or ARM64. For repeatable deployments, pin a published version. Both of these tags are intended for the 0.6.1 release.

```sh
docker pull breakingit/breaktest-db-standalone:0.7.0
# Alternative registry
docker pull ghcr.io/breaking-it/breaktest-db:0.7.0
```

## Changes in 0.7.0

See the [upgrade and rollback instructions](release-notes/0.7.0.md), [command guide](install.md#commands-in-070) and [measurements](benchmarks/release-070-results.md). Use the examples after publication. For a prerelease checkout, [build locally](install.md#build-with-cargo).

## Upgrade from 0.4

Back up the store, stop the current writer and keep the existing credentials, data directory and configuration. Default builds still serve BreakTest runs. Use `--generic` only for a dataset-only service.

Upgrade writers, readers and backup tools together before adopting tags. Before downgrading, flush and shut down cleanly. Version 0.4.0 cannot replay pending binary WAL records or open profiles with the new tag declarations. See [dataset recovery](dataset-wal.md#wal-mode) and [run tags](run-tags.md).

## Changes in 0.6.1

Monitoring releases unused heap pages after a request reaches the memory budget. This helps smaller queries and ingestion resume without restarting the database. See the [release notes](release-notes/0.6.1.md).

## Changes in 0.6.0

Calendar datasets support additive schema changes, bulk imports and automatic compaction of closed months. Administrators can reload dataset policies and inspect metrics. Before altering a schema, back up the dataset and upgrade all readers and writers. See the [release notes](release-notes/0.6.0.md) for rollback guidance and new storage defaults.

## Changes in 0.5.3

Grouped time-series queries can use consolidated historical summaries and replay affected buckets. Dashboard panels can share a scan, and chart queries can limit the number of points. Mapped Influx writers can explicitly discard unknown inputs and report the counts. See the [release notes](release-notes/0.5.3.md) for upgrade guidance, performance tradeoffs and examples.

## Changes in 0.5.2

The server now supports opt-in InfluxQL and Flux reads, verified InfluxDB migration and faster aggregate queries. The repository includes a TSBS adapter for all 15 CPU-only query families. See the [release notes](release-notes/0.5.2.md) for compatibility and benchmark details.

## Changes in 0.5.1

New runs use faster canonical request columns and may take more disk space. Existing compact runs remain readable and resumable. See the [release notes](release-notes/0.5.1.md) for storage compatibility and native InfluxDB ingestion changes.

Before upgrading from 0.5.0, [validate all JSON routes](influx-routes.md#upgrading-json-routes-from-050). A single invalid entry now blocks the whole file. Existing unmapped TOML writers keep ordered-batch retry semantics. The new [Home Assistant](home-assistant.md) options are opt-in. The [raw query](queries.md) now honors `order` as a time direction and rejects invalid values or requests that also specify `order_by`.

## Changes in 0.5.0

Read the [full release notes](release-notes/0.5.0.md) for measurements against 0.4.0, benchmark conditions and upgrade guidance.

- Use [Database::open](embedded.md#choose-an-embedded-api) or [dataset-only server mode](../README.md#run-with-datasets-only) for application-defined time series. The existing embedded API and default service retain the BreakTest workload.
- [Dataset tags](dataset-tags.md) and [run tags](run-tags.md) support filtering and grouping. Native v2 adds request tags and sparse metadata. Existing COPY and v1 clients keep their wire formats. Rust clients constructing batches should follow the [bt-ingest 0.2.0 migration notes](../ingest/README.md#upgrading-to-bt-ingest-020).
- The release includes the [Grafana datasource](../grafana/breaktest-datasource/README.md) for Linux and macOS on Intel and ARM64.
- Continuous stores support [binary WAL and columnar batches](dataset-wal.md). Live BreakTest charts can follow sliding windows while serving a historical interval. See the [performance report](optional-breaktest-performance.md) for comparisons and limitations.

## Upgrade from 0.3

1. [Back up the store](operations.md) and stop the existing writer before switching binaries or replacing the container. Keep the original credentials and volume.
2. Start the new version and [check readiness](install.md#check-readiness). Check an existing dataset or run to confirm you opened the expected store.
3. Review dashboards using `requests_aggregated_1s` with multi-second buckets. Before using [selective deletion](selective-delete.md), upgrade every reader and writer. The first confirmed delete changes the catalog format.

## Changes in 0.4.0

- [btdb](install.md#run-btdb-locally) runs in the foreground or as a local daemon. The original `breaktest-db` command remains available.
- [Dataset queries](queries.md#filter-and-page-raw-rows) support filters, column selection, sorting and pagination. Aggregates add percentiles, standard deviation, reset-aware counters, calculated fields, gap filling and comparisons between time windows.
- [Compare two runs](runs.md#compare-two-runs) by elapsed time to see changes in request counts, errors and mean response times. Each run is read independently. Use sealed runs for repeatable comparisons.
- Rust clients can negotiate [native binary ingestion](../ingest/README.md). Existing COPY clients continue to work.
- Continuous datasets support selective deletion, rollup repair and optional shard compaction.
- Filtered runtime metrics and request charts use faster query paths. For `requests_aggregated_1s`, `bucket_us` above 1,000,000 now combines seconds into larger buckets. Omit it for one row per second per series. Use whole-second query bounds when correcting connection times on older runs.
- Watermark checkpoints wait for the next complete block when a previous checkpoint is still publishing. Time and byte limits can still trigger earlier checkpoints.

## Publishing a stable release

1. Set the package version in `Cargo.toml`, run `cargo check` to refresh `Cargo.lock`, and commit both with the release changes. Confirm CI passes on the intended commit.
2. Pushes to branches matching `codex/release-*` automatically rehearse the release. To rehearse manually after the workflow reaches the default branch, run **Actions → Release → Run workflow** on the branch. This tests the packages and both Docker architectures without publishing. Package artifacts remain available for seven days.
3. Verify the [crate publishing prerequisites](#publishing-the-rust-crates), including availability of the matching `bt-ingest` on crates.io.
4. From the reviewed commit, push a matching stable tag. For version 0.7.0, use `git tag -a v0.7.0 -m "BreakTest DB 0.7.0"` and `git push origin v0.7.0`. Keep historical tags unchanged.
5. Verify the [workflow](../.github/workflows/release.yml), release assets and image pulls. The workflow publishes both the version and `latest` to GHCR before creating the GitHub Release. Each successful image push moves `latest`, so publish versions in ascending order. If only release creation fails, rerun the failed job.

Publishing uses the repository's built-in GitHub token. The organization must allow package creation and the workflow must have write access to the package. On the first release, check the GHCR package visibility and enable public access for anonymous pulls.

## Standalone Docker Hub publishing

The [Compose quick start](docker.md) uses `docker.io/breakingit/breaktest-db-standalone`. Only the package version and `latest` are published there. The selfhost pipeline owns `breakingit/breaktest-db` and its migration image. The standalone workflow never writes to those repositories.

1. Create the public Docker Hub repository `breakingit/breaktest-db-standalone`. Grant the publishing identity write access to this repository. Add `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` to the BreakTest DB repository's Actions secrets. Use a scoped access token. Without both secrets the workflow warns and skips the Hub copy. GHCR, GitHub releases and crates.io remain independent of that copy.
2. Run the release rehearsal. Both Linux images must pass the Compose smoke test before any image publication. The test checks readiness, access control, buffered and sync writes, then kills and recreates the container to check recovery. To run it locally, use `bash tools/release/smoke-docker.sh IMAGE ARCH` with a local image tag and either `amd64` or `arm64`. It removes its disposable project and volume.
3. Publish a stable Git tag as described above. The Docker Hub job copies the complete GHCR index by digest, verifies the version tag, then publishes and verifies `latest`. Check the **Docker Hub** job for warnings and confirm the digest with `docker buildx imagetools inspect breakingit/breaktest-db-standalone:latest`. Publish in increasing version order. Replaying a previous release can move `latest` back.

## Publishing the Rust crates

Rehearse both crates with `cargo publish --workspace --locked --dry-run --registry crates-io`. Cargo builds the packaged database against the packaged ingest crate. A successful rehearsal can precede the first upload of `bt-ingest`.

For 0.7.0, use the existing `bt-ingest` 0.2.0 on crates.io. When releasing a new ingest version, inspect `cargo package -p bt-ingest --list` first. Use a verified crates.io account with permission to update the crate. After approval, use `cargo login` locally and run `cargo publish -p bt-ingest --locked --registry crates-io`. Keep published versions immutable.

Before tagging the database, run `cargo publish -p breaktest-db --locked --dry-run --registry crates-io`. This checks that the database builds with the dependency from crates.io. The tag workflow repeats this check before pushing images and publishes only `breaktest-db` after the GitHub Release. It uses [Trusted Publishing](https://crates.io/docs/trusted-publishing) for owner `Breaking-IT`, repository `breaktest-db`, workflow `release.yml` and no environment.
