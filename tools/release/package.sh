#!/usr/bin/env bash
# Package the native release binary and verify each extracted payload.
set -euo pipefail
version=${1:?expected a release version}
binary=target/release/breaktest-db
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
check_version "$binary"

case $os in
  Darwin)
    name=breaktest-db-$version-macos-$arch
    mkdir -p "$work/root/usr/local/bin"
    install -m 755 "$binary" "$work/root/usr/local/bin/"
    mkdir -p "$work/root/usr/local/share/doc/breaktest-db"
    install -m 644 LICENSE "$work/root/usr/local/share/doc/breaktest-db/"
    pkgbuild --root "$work/root" --install-location / --ownership recommended \
      --identifier it.breaking.breaktest-db --version "$version" "dist/$name.pkg"
    pkgutil --expand-full "dist/$name.pkg" "$work/expanded"
    check_version "$work/expanded/Payload/usr/local/bin/breaktest-db"
    ;;
  Linux)
    name=breaktest-db-$version-linux-$arch
    mkdir -p "$work/root/usr/bin" "$work/root/DEBIAN"
    install -m 755 "$binary" "$work/root/usr/bin/"
    install -Dm644 LICENSE "$work/root/usr/share/doc/breaktest-db/copyright"
    mkdir "$work/debian"
    touch "$work/debian/control"
    depends=$(cd "$work" && dpkg-shlibdeps -O root/usr/bin/breaktest-db)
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
    check_version "$work/deb/usr/bin/breaktest-db"

    mkdir -p "$work/rpm/SOURCES" "$work/unpacked"
    cp "$binary" LICENSE "$work/rpm/SOURCES/"
    rpmbuild -bb --define "_topdir $work/rpm" --define "db_version $version" tools/release/breaktest-db.spec
    cp "$work"/rpm/RPMS/*/breaktest-db-"$version"-*.rpm "dist/$name.rpm"
    rpm2cpio "dist/$name.rpm" | (cd "$work/unpacked" && cpio -id)
    check_version "$work/unpacked/usr/bin/breaktest-db"
    ;;
  *) exit 1 ;;
esac

tar -czf "dist/$name.tar.gz" LICENSE -C target/release breaktest-db
tar -xzf "dist/$name.tar.gz" -C "$work"
check_version "$work/breaktest-db"
