#!/usr/bin/env bash
# Build a single installable plugin ZIP for the platforms shipped by BreakTest DB.
set -euo pipefail
cd "$(dirname "$0")/../../grafana/breaktest-datasource"
npm ci
npm run build
go test -mod=readonly ./...

id=$(node -p "require('./dist/plugin.json').id")
version=$(node -p "require('./dist/plugin.json').info.version")
if [[ -n ${1:-} && $1 != "$version" ]]; then
  echo "Expected BreakTest DB $1, generated Grafana plugin $version" >&2
  exit 1
fi

mkdir -p ../../dist
stage=$(mktemp -d ../../dist/.grafana.XXXXXXXX)
trap 'rm -rf "$stage"' EXIT
mkdir "$stage/$id"
cp dist/{module.js,plugin.json,logo.svg} README.md ../../LICENSE "$stage/$id/"
for os in linux darwin; do
  for arch in amd64 arm64; do
    CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -mod=readonly -buildvcs=false -trimpath \
      -ldflags="-s -w" -o "$stage/$id/gpx_breaktest_${os}_${arch}" .
  done
done
archive="$id-$version.zip"
(cd "$stage" && zip -qr "$archive" "$id" && unzip -tq "$archive")
mv "$stage/$archive" "../../dist/$archive"
echo "Built dist/$archive"
