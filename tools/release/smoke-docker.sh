#!/usr/bin/env bash
# Exercise the published Compose example with a private project and volume.
set -euo pipefail
cd "$(dirname "$0")/../.."
export BT_DB_IMAGE=${1:?expected a local image tag}
arch=${2:?expected amd64 or arm64}
export DOCKER_DEFAULT_PLATFORM="linux/$arch"
test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$BT_DB_IMAGE")" = "$DOCKER_DEFAULT_PLATFORM"
# Check the installed executables as the Compose user, without a host mount.
docker run --rm --network none --read-only --user 1000:1000 --tmpfs /tmp:rw,size=64m \
  --entrypoint /bin/sh "$BT_DB_IMAGE" -ec '
    test "$(btdb --version)" = "$(btdb-cli --version)"
    test -z "$(command -v btdb-studio)"
    btdb-cli sql --local /tmp/db "CREATE DATABASE lab"
    btdb-cli sql --local /tmp/db -d lab "CREATE TABLE cpu (time TIMESTAMP_MS, usage FLOAT)"
    btdb-cli sql --local /tmp/db -d lab "INSERT INTO cpu VALUES (0,45),(500,67)"
    result=$(btdb-cli sql --local /tmp/db -d lab "SELECT AVG(usage) FROM cpu")
    test "$(printf "%s\n" "$result" | tail -n 1)" = "56.0"
  '
export BT_DB_PORT=0
BREAKTEST_DB_ADMIN_TOKEN=$(openssl rand -hex 32)
METRICS_WRITER_TOKEN=$(openssl rand -hex 32)
export BREAKTEST_DB_ADMIN_TOKEN METRICS_WRITER_TOKEN
project="bt-smoke-$(openssl rand -hex 8)"
compose() { docker compose -p "$project" -f examples/compose.yaml "$@"; }
trap 'compose down --volumes --timeout 45' EXIT
start_db() {
  compose up --wait --wait-timeout 90 --pull never --force-recreate
  url="http://$(compose port db 8099)"
}
admin() {
  curl -fsS --max-time 15 -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data-binary "$2" "$url/datasets/$1"
}
start_db
schema='{"version":1,"lifecycle":"continuous","tables":{"queue":[["time","timestamp_us",false],["depth","int64",false]]}}'
for database in metrics events; do
  admin "$database/create" "$schema" | jq -e --arg db "$database" '.created == $db'
done
admin metrics/status '{}' | jq -e '.effective_settings | .flush_ms == 600000 and .durable_writes == false'
admin events/status '{}' | jq -e '.effective_settings | .flush_ms == 30000 and .durable_writes == true'
admin events/append '{"table":"queue","rows":[[1000,7]]}' | jq -e '.durable == true'
write_url="$url/api/v2/write?bucket=metrics&precision=us"
code=$(curl -sS --max-time 15 -o /dev/null -w '%{http_code}' -H 'Authorization: Token wrong' \
  --data-binary 'queue depth=99i 1000' "$write_url")
test "$code" = 403
code=$(curl -fsS --max-time 15 -o /dev/null -w '%{http_code}' -H "Authorization: Token $METRICS_WRITER_TOKEN" \
  --data-binary 'queue depth=42i 1000' "$write_url")
test "$code" = 204
verify_rows() {
  local query='{"table":"queue","start":0,"end":2000}'
  admin metrics/query "$query" | jq -e '.rows == [[1000,42]]'
  admin events/query "$query" | jq -e '.rows == [[1000,7]]'
}
verify_rows
admin metrics/flush '{}' | jq -e '.flushed == true'
# Lose the in-memory copy of the sync write. Recreate with only the volume.
compose kill -s SIGKILL db
start_db
verify_rows
echo "Docker smoke passed on $DOCKER_DEFAULT_PLATFORM"
