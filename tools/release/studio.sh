#!/usr/bin/env bash
# Keep the optional workspace out of the database installers and Docker image.
set -euo pipefail
version=${1:?expected a release version}
case $(uname -s) in
  Darwin) os=macos ;;
  Linux) os=linux ;;
  *) exit 1 ;;
esac
case $(uname -m) in
  x86_64) arch=amd64 ;;
  arm64|aarch64) arch=arm64 ;;
  *) exit 1 ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p dist
archive=dist/btdb-studio-$version-$os-$arch.tar.gz
tar -czf "$archive" LICENSE -C "$PWD/target/release" btdb-studio
tar -xzf "$archive" -C "$work"
cd "$work"
[[ $(./btdb-studio --version) == "BreakTest DB Studio $version" ]]
./btdb-studio --help | grep 'Usage: btdb-studio' >/dev/null
