#!/usr/bin/env bash
# Requires the two Home Assistant clients, Docker and a release btdb binary.
set -euo pipefail
export REF_TOKEN
REF_TOKEN=$(openssl rand -hex 32)
one=$(docker run -d --rm -p 127.0.0.1::8086 -e INFLUXDB_DB=ha influxdb:1.8.10)
two=
cleanup() {
  docker stop "$one" >/dev/null || true
  if [[ -n "$two" ]]; then docker stop "$two" >/dev/null || true; fi
}
trap cleanup EXIT
two=$(docker run -d --rm -p 127.0.0.1::8086 -e DOCKER_INFLUXDB_INIT_MODE=setup \
  -e DOCKER_INFLUXDB_INIT_USERNAME=hauser -e DOCKER_INFLUXDB_INIT_PASSWORD="$REF_TOKEN" \
  -e DOCKER_INFLUXDB_INIT_BUCKET=ha -e DOCKER_INFLUXDB_INIT_ORG=home \
  -e DOCKER_INFLUXDB_INIT_ADMIN_TOKEN="$REF_TOKEN" influxdb:2.7.12)
export REF1 REF2
REF1=http://$(docker port "$one" 8086/tcp)
REF2=http://$(docker port "$two" 8086/tcp)
for attempt in {1..90}; do
  if curl -fs "$REF1/query?q=SHOW%20DATABASES" | grep -q '"ha"' &&
     curl -fs -H "Authorization: Token $REF_TOKEN" "$REF2/api/v2/buckets?name=ha" | grep -q '"ha"'; then
    python3 -m tools.ha_influx.integration
    PYTHONPATH=tools python3 -m tools.influx.reference
    exit 0
  fi
  sleep 1
done
echo "Reference InfluxDB startup failed" >&2
exit 1
