#!/usr/bin/env bash
# Package the native release binary and verify each extracted payload.
set -euo pipefail
version=${1:?expected a release version}
binaries=(target/release/btdb target/release/btdb-cli tools/release/breaktest-db)
os=$(uname -s)
case $(uname -m) in
  x86_64) arch=amd64 ;;
  arm64|aarch64) arch=arm64 ;;
  *) exit 1 ;;
esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p dist
check_version() {
  local actual
  actual=$("$1" --version)
  [[ $actual == "BreakTest DB $version" ]] || { echo "Unexpected version: $actual" >&2; exit 1; }
}
check_install() {
  check_version "$1/breaktest-db"
  check_version "$1/btdb"
  check_version "$1/btdb-cli"
  # Use a fresh offline store per extracted package. Reopen on every command.
  local store result
  store=$(mktemp -d "$work/sql.XXXXXX")
  "$1/breaktest-db" sql --local "$store" 'CREATE DATABASE lab' >/dev/null
  local sql=("$1/btdb-cli" sql --local "$store" -d lab)
  "${sql[@]}" 'CREATE TABLE cpu (time TIMESTAMP_MS, host TEXT NOT NULL, usage FLOAT)' >/dev/null
  "${sql[@]}" "INSERT INTO cpu VALUES (0,'pi',45), (1000,'pc',32), (500,'pi',67)" >/dev/null
  result=$("${sql[@]}" "SELECT host, AVG(usage) FROM cpu WHERE host='pi' GROUP BY host")
  [[ "$result" == *$'\npi\t56.0' ]] || { echo "Unexpected SQL result: $result" >&2; exit 1; }
  "$1/btdb" --help | grep -q 'Usage: btdb'
}
check_version target/release/btdb
check_version target/release/btdb-cli

case $os in
  Darwin)
    name=breaktest-db-$version-macos-$arch
    mkdir -p "$work/root/usr/local/bin"
    install -m 755 "${binaries[@]}" "$work/root/usr/local/bin/"
    mkdir -p "$work/root/usr/local/share/doc/breaktest-db"
    install -m 644 LICENSE "$work/root/usr/local/share/doc/breaktest-db/"
    pkgbuild --root "$work/root" --install-location / --ownership recommended \
      --identifier it.breaking.breaktest-db --version "$version" "dist/$name.pkg"
    pkgutil --expand-full "dist/$name.pkg" "$work/expanded"
    check_install "$work/expanded/Payload/usr/local/bin"
    ;;
  Linux)
    name=breaktest-db-$version-linux-$arch
    mkdir -p "$work/root/usr/bin" "$work/root/DEBIAN"
    install -m 755 "${binaries[@]}" "$work/root/usr/bin/"
    install -Dm644 LICENSE "$work/root/usr/share/doc/breaktest-db/copyright"
    mkdir "$work/debian"
    touch "$work/debian/control"
    depends=$(cd "$work" && dpkg-shlibdeps -O root/usr/bin/btdb root/usr/bin/btdb-cli)
    depends=${depends#shlibs:Depends=}
    test -n "$depends"
    cat > "$work/root/DEBIAN/control" <<CONTROL
Package: breaktest-db
Version: $version-1
Architecture: $arch
Maintainer: Breaking IT <noreply@github.com>
Depends: $depends
Description: BreakTest DB time-series database service
CONTROL
    dpkg-deb --root-owner-group --build "$work/root" "dist/$name.deb"
    dpkg-deb -x "dist/$name.deb" "$work/deb"
    check_install "$work/deb/usr/bin"

    mkdir -p "$work/rpm/SOURCES" "$work/unpacked"
    cp "${binaries[@]}" LICENSE "$work/rpm/SOURCES/"
    rpmbuild -bb --define "_topdir $work/rpm" --define "db_version $version" tools/release/breaktest-db.spec
    cp "$work"/rpm/RPMS/*/breaktest-db-"$version"-*.rpm "dist/$name.rpm"
    rpm2cpio "dist/$name.rpm" | (cd "$work/unpacked" && cpio -id)
    check_install "$work/unpacked/usr/bin"
    ;;
  *) exit 1 ;;
esac

mkdir "$work/archive"
install -m 755 "${binaries[@]}" "$work/archive/"
tar -czf "dist/$name.tar.gz" LICENSE -C "$work/archive" btdb btdb-cli breaktest-db
tar -xzf "dist/$name.tar.gz" -C "$work"
check_install "$work"
