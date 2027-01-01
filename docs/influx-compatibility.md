# Connect InfluxDB clients to BreakTest DB

The standard server includes the InfluxDB query adapter. Reads and writes stay disabled until configured. Native BreakTest clients continue to use their existing APIs. Existing [Home Assistant installations](ha-influx.md) can keep their routes, dataset, tokens and history. No rewrite is required.

## Copy a database or bucket

From a checkout, use Python 3.11+ and a release binary. The example copies one closed UTC hour from an InfluxDB 1.x database called `metrics` into a **new directory**. Choose the actual source, dataset and nanosecond bounds. The source remains untouched. For a live source, establish a cutoff and plan a final catch-up before switching writes.

```sh
cargo build --release --locked --bin btdb
export BTDB="$PWD/target/release/btdb"
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
export BT_INFLUX_WRITE_TOKEN="$(openssl rand -hex 32)"
export BT_INFLUX_READ_TOKEN="$(openssl rand -hex 32)"

python3 -m tools.influx --dataset metrics copy \
  --source http://127.0.0.1:8086 --database metrics \
  --start-ns 1735689600000000000 --end-ns 1735693200000000000 \
  --directory ./metrics-copy --tag host --tag region

python3 -m tools.influx --dataset metrics serve --directory ./metrics-copy
```

- Save the three generated secrets securely for restarts. The directory contains data, a schema plan and routes. It contains no generated credentials. Use the same environment with `serve`. This command replaces the Python process with the native server. It listens on 127.0.0.1:8099 by default. Use a TLS proxy for remote clients.
- For v1 authentication set `INFLUX_USERNAME` and `INFLUX_PASSWORD`. For v2 set `INFLUX_TOKEN`, use the source bucket for `--database` and add `--org my_org`. Use HTTPS or loopback. The v1 export reads the default retention policy. Copy large histories in windows of fewer than 100,000 points. Reduce `--window-seconds` from 300 for high rates.
- Copy verifies the logical points window by window, including measurement, nanosecond timestamp, full tags and field values. It stops on conflicts. Signed and unsigned integer identity is not retained for small positive integers. A copy does not recreate users, retention policies, tasks, dashboards or continuous queries.
- For incremental migration or an interrupted import with a created dataset, run `serve` and use the following command in another shell with the same credentials. Adjust the bounds and source options. Omit `--verify-only` to fill missing points. Keep verification intervals immutable, since unrelated destination writes within them count as conflicts.

```sh
python3 -m tools.influx --dataset metrics --plan metrics-copy/plan.json migrate \
  --source http://127.0.0.1:8086 --database metrics \
  --start-ns 1735689600000000000 --end-ns 1735693200000000000 --verify-only
python3 -m tools.influx --dataset metrics --plan metrics-copy/plan.json check
```

## Switch a client

Keep the database or bucket name when possible. Set the base URL to the new server, for example `http://127.0.0.1:8099`. Check a known historical reading and a fresh write before retiring the old server. Test actual dashboards and queries, including unsupported syntax, before cutover.

| Client | Settings |
| --- | --- |
| InfluxDB 1.x, Telegraf, k6, UniFi Poller | Use database `metrics`, a nonempty username and the write token as the Basic password. For k6 set `K6_INFLUXDB_USERNAME`, `K6_INFLUXDB_PASSWORD` and use `--out influxdb=http://127.0.0.1:8099/metrics`. |
| InfluxDB 2.x | Use bucket `metrics`, the existing organization and a Token credential. Organization names are accepted for client compatibility. The bucket and dataset grant determine access. |
| Grafana InfluxQL or Flux | Configure the read token as the v1 Basic password or v2 token. Test the actual panels against the supported query subset. |
| Home Assistant | Use separate writer and query credentials. For an existing installation follow the [tested cutover sequence](ha-influx.md) to avoid replaying the last state. |

A client requiring a single read/write secret needs separate connections. The administrator credential is never a substitute. Writes accept line protocol via `/write` and `/api/v2/write`, including gzip. Health probes include GET or HEAD `/ping` and GET `/health`.

## Configure an existing server or a new empty dataset

Generate one plan and keep it for the lifetime of the dataset. With source options, `plan` inventories measurements, field types and tags over the selected interval. It promotes up to eight discovered tags unless you choose the names explicitly. Without source options the generated overflow layout accepts new keys and measurements without schema changes.

```sh
python3 -m tools.influx --dataset metrics plan --tag host --float usage_idle > plan.json
python3 -m tools.influx --dataset metrics --plan plan.json routes > routes.json
export BREAKTEST_DB_INFLUX_ROUTES="$PWD/routes.json"
export BREAKTEST_DB_INFLUX_BUCKET=metrics
export BREAKTEST_DB_INFLUX_QUERY_BUCKETS=metrics
export BREAKTEST_DB_DATASET_READ_TOKEN="$BT_INFLUX_READ_TOKEN"
"$BTDB" serve ./data 127.0.0.1:8099
# From a second shell with the same credentials
python3 -m tools.influx --dataset metrics --plan plan.json create
python3 -m tools.influx --dataset metrics --plan plan.json check
```

On an existing server merge the route into the existing map and retain other grants. `BREAKTEST_DB_INFLUX_QUERY_BUCKETS` accepts up to 32 comma-separated names including any legacy slot. Only buckets with dataset reader grants are visible. For multiple destinations configure [per-dataset reader grants](configuration.md). A single environment reader grant covers only `BREAKTEST_DB_INFLUX_BUCKET`. The legacy `BREAKTEST_DB_INFLUX_QUERY_DATASET` continues to use the original Home Assistant layout. Do not list the same name twice.

Generic reads use the [writer route](influx-routes.md) in reverse. Use one dynamic table with nanosecond `time`, a measurement column, `capture_measurement: true`, `aliases_only: true`, unambiguous tag and field aliases and an optional JSON overflow column with a nonempty tag prefix. The generated plan reserves the field prefix `tag:`. Avoid promoting mixed types. `--float` applies to the named field across every measurement. Do not change alias targets after importing. Legacy write-only mappings with lossy normalization, coercion or several fixed tables remain write-only.

## Query coverage

The server translates a [bounded InfluxQL and Flux subset](ha-influx.md#query-coverage-and-limits). InfluxQL also supports wildcard and multiple raw columns, SHOW TAG VALUES WITH KEY, median, sample standard deviation and percentile. Flux supports a final named yield. Unsupported functions, joins, arbitrary programs, management APIs, multiple statements and custom retention policies are outside this subset. The default `autogen` name is accepted. Names for routed buckets and destination datasets use 1–64 lowercase letters, digits or underscores. Timestamps must be nonnegative and fit signed 64-bit nanoseconds.

Time, measurement and mapped tag equalities filter native reads. Typed fields can use column projection and bounded first/last probes. Mapped tag discovery uses native grouping. Repeated field updates are combined by timestamp, measurement and all tags before reduction. Counting physical writes would overcount those updates. Narrow reads exceeding the 100,000 raw row, 32 MiB point or 16 MiB response budgets. Large historical queries may need multiple requests.

### Aggregate and latest-point queries

Use up to 64 expressions combining `max`, `min`, `mean`, `sum` and `count`. Give duplicate output names distinct aliases. Repeated implicit names receive suffixes such as `max_1`. Combine same-tag string equalities with OR and put the alternatives in parentheses when combining them with AND. Mixed-key OR expressions are unsupported.

```sql
SELECT max(usage_user) AS peak, mean(usage_system) AS system
FROM cpu WHERE (hostname='host_1' OR hostname='host_2')
AND time >= 1451606400000000000 AND time < 1451610000000000000
GROUP BY time(1m), hostname fill(none)
```

To return a complete latest observation per group, use `SELECT * FROM cpu GROUP BY hostname ORDER BY time DESC LIMIT 1`. The server also accepts time bounds. The row contains values from one logical point. Sparse field updates at the same timestamp and tag set are merged first.

For a flushed calendar dataset the reader can use native projections, grouped aggregates and compatible rollups. It checks the immutable index on first use. Strictly increasing timestamps per selected tag and measurement prove that each physical row represents a distinct point. The check also verifies that mapped columns are populated and overflow is empty for that measurement. It examines up to ten million rows and tracks up to 100,000 tag values with 8 MiB of key bytes. The server caches one validation result tied to the index and mapping. Publication of a new index requires revalidation. For the validated tag an unfiltered latest query can skip data older than the earliest of the group tails.

Pending writes, corrections, sparse points, populated overflow, unproven ordering and unsupported projections use the bounded logical-point reader. A wide range that succeeds on a stable snapshot may need smaller windows while writes are pending. A fast read can still exceed native output or Influx response limits. See the [TSBS comparison](benchmarks/tsbs-optimized.md) for measurements and first-read costs.

See [local measurements and test commands](influx-compatibility-benchmark.md).
