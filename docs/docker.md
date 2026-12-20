# BreakTest DB on Docker

Run a standalone time-series database on Linux AMD64 or ARM64. This example starts a single writer, creates a queue measurement, sends two points using InfluxDB line protocol and reads them back through the BreakTest DB HTTP API.

Use Docker Compose v2.24 or newer, curl and OpenSSL. Run the commands in the same shell from a checkout containing the [Compose file](../examples/compose.yaml) and [TOML settings](../examples/breaktest-db.toml).

## Choose an image

After the first standalone release, Compose pulls `breakingit/breaktest-db-standalone:latest` by default. For production, set `BT_DB_IMAGE` to a published version such as `breakingit/breaktest-db-standalone:0.4.0`.

Before the first release or when testing a checkout, build locally first.

```sh
export BT_DB_IMAGE=breaktest-db:quickstart
docker build --build-arg BREAKTEST_ENVIRONMENT=development -t "$BT_DB_IMAGE" .
```

## Start the server

The 0.4.0 image runs `btdb` in the foreground. With no arguments it uses `/data` and listens on `0.0.0.0:8099` inside the container. Publish only the interfaces you need on the host. The Compose example supplies `serve --config` explicitly. Let Docker manage the container lifecycle.

Generate two independent credentials for this example. Save them in a secret manager and reuse them when restarting. The admin token controls the database. Give only the writer token to producers.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
export METRICS_WRITER_TOKEN="$(openssl rand -hex 32)"
export BT_DB_PORT="${BT_DB_PORT:-8099}"
db_url="http://127.0.0.1:$BT_DB_PORT"
docker compose -p bt-quickstart -f examples/compose.yaml up -d --wait
```

The example binds to loopback, runs as UID 1000 and keeps data in a named volume. It uses plain HTTP. Keep the loopback binding when testing locally.

## Create a dataset once

The application supplies the table schema. The TOML file supplies thresholds and access settings. Create this dataset once on a fresh volume.

```sh
db_admin() {
  curl -fsS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data-binary "$2" "$db_url/datasets/metrics/$1"
}
db_admin create '{
  "version":1,
  "lifecycle":"continuous",
  "tables":{"queue":[["time","timestamp_us",false],["depth","int64",false]]}
}'
```

## Write and query

The writer sends two integer readings with timestamps in microseconds. A successful write returns HTTP 204.

```sh
curl -fsS -w 'HTTP %{http_code}\n' -H "Authorization: Token $METRICS_WRITER_TOKEN" \
  --data-binary 'queue depth=42i 1000
queue depth=17i 2000' "$db_url/api/v2/write?bucket=metrics&precision=us"
db_admin query '{"table":"queue","start":0,"end":3000}'
```

The response should contain `"rows":[[1000,42],[2000,17]]`. The metrics database uses buffered writes. For an explicit persistence barrier, flush before stopping.

```sh
db_admin flush '{}'
docker compose -p bt-quickstart -f examples/compose.yaml down
```

The volume survives `down`. On restart, reuse the same project name and credentials and skip the create step. See [server configuration](configuration.md) for sync durability and per-database overrides, [InfluxDB writes](influx-write.md) for other writers, and [queries](queries.md) for aggregations.
