# BreakTest DB releases

Choose a version from [GitHub Releases](https://github.com/Breaking-IT/breaktest-db/releases). Use `amd64` for Intel and AMD x86-64 machines or `arm64` for Apple Silicon and ARM64 Linux. Run `uname -m` to check your machine.

| Platform | Download | Installed command |
| --- | --- | --- |
| Debian or Ubuntu | `.deb` | `/usr/bin/breaktest-db` |
| Fedora or compatible RPM distribution | `.rpm` | `/usr/bin/breaktest-db` |
| macOS | `.pkg` | `/usr/local/bin/breaktest-db` |
| Linux or macOS | `.tar.gz` | Extract and run `./breaktest-db` |

Download the matching asset and `SHA256SUMS` to the same directory. Check the filename and digest before installation. For example, for the Linux ARM64 archive of version 0.2.0, run the following.

```sh
file=breaktest-db-0.2.0-linux-arm64.tar.gz
grep -F "  $file" SHA256SUMS | shasum -a 256 -c -
tar -xzf "$file"
./breaktest-db --version
```

Linux archives use glibc and libgcc from the host. The release builds use Ubuntu 22.04. Install a local package with `sudo apt install ./<filename>.deb`, `sudo dnf install ./<filename>.rpm`, or the macOS Installer. Packages are unsigned and the macOS installer is not notarized. If local policy blocks installation, use the archive or [build from source](install.md). Checksums detect corruption and do not authenticate the publisher.

The installers place the executable on disk. They leave service startup, credentials and data directories to the operator. To start a new local store after a package install, run the following and keep the token for restarts.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
breaktest-db serve ./data/tutorial 127.0.0.1:8099 &
db_pid=$!
```

## Docker

The image supports Linux AMD64 and ARM64. Set the token above, then use a published version tag for reproducible deployments. For example, after the 0.2.0 release, run the following.

```sh
docker run -d --rm --name bt-db-tutorial --user 1000:1000 \
  -p 127.0.0.1:8099:8099 -e BREAKTEST_DB_ADMIN_TOKEN \
  -v bt-db-tutorial:/data ghcr.io/breaking-it/breaktest-db:0.2.0 \
  serve /data 0.0.0.0:8099
```

[Check readiness](install.md#check-readiness) from the shell containing your token.

## Publishing a stable release

1. Set the package version in `Cargo.toml`, run `cargo check` to refresh `Cargo.lock`, and commit both with the release changes. Confirm CI passes on the intended commit.
2. Pushes to branches matching `codex/release-*` automatically rehearse the release. To rehearse manually after the workflow reaches the default branch, run **Actions → Release → Run workflow** on the branch. This tests the packages and both Docker architectures without publishing. Package artifacts remain available for seven days.
3. From the reviewed commit, push a matching stable tag. For version 0.2.0, use `git tag -a v0.2.0 -m "BreakTest DB 0.2.0"` and `git push origin v0.2.0`. Keep historical tags unchanged.
4. Verify the [workflow](../.github/workflows/release.yml), release assets and image pulls. The workflow publishes both the version and `latest` to GHCR before creating the GitHub Release. Each successful image push moves `latest`, so publish versions in ascending order. If only release creation fails, rerun the failed job.

Publishing uses the repository's built-in GitHub token. The organization must allow package creation and the workflow must have write access to the package. On the first release, check the GHCR package visibility and enable public access for anonymous pulls.

## Publishing the Rust crate

Run `cargo publish --locked --dry-run` and inspect `cargo package --list` before the first upload. The first publication requires a verified crates.io account and a token with permission to publish a new crate. Use `cargo login` locally and run `cargo publish --locked` from the reviewed checkout. Do not move an existing Git tag.

After the first upload, configure [Trusted Publishing](https://crates.io/docs/trusted-publishing) for `breaktest-db` with owner `Breaking-IT`, repository `breaktest-db`, workflow `release.yml` and no environment. Revoke the initial token. Future stable tag pushes verify the crate before pushing Docker images and publish it after the GitHub Release. Manual and branch runs only verify packaging.
