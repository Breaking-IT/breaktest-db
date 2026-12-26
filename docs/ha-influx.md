# Move Home Assistant InfluxDB sensors and history to BreakTest DB

The optional gateway accepts a subset of InfluxQL and Flux from [Home Assistant's built-in integration](https://www.home-assistant.io/integrations/influxdb/). It runs as a separate process. BreakTest DB holds all points. The gateway translates reads into dataset queries and forwards writes to the existing Influx writer. The standard Rust server, its image and embedded clients need no changes. For write-only installations use [direct ingestion](home-assistant.md).

Use Python 3.11+ from the root of this checkout. Only differential testing requires Python packages or Docker. This is a single-dataset service for trusted HA clients. Keep the listener on loopback. For a remote Home Assistant instance use a TLS reverse proxy with network restrictions and request limits. Run the gateway and migrations on a separate host or with resource limits if sharing hardware with a load test. Dataset requests still use database resources.

## 1. Prepare an isolated destination

Choose a fresh dataset and keep your original InfluxDB running. The example uses a separate BreakTest server on port 8099, gateway on 8087 and source on 8086. Set three independent random secrets of at least 32 ASCII characters in a private environment. Save them securely for restarts. The gateway needs only HA_WRITE_TOKEN and HA_READ_TOKEN.

```sh
umask 077
export BREAKTEST_DB_ADMIN_TOKEN=$(openssl rand -hex 32)
export HA_WRITE_TOKEN=$(openssl rand -hex 32)
export HA_READ_TOKEN=$(openssl rand -hex 32)
mkdir -p .btdb/ha
export BREAKTEST_DB_INFLUX_ROUTES="$PWD/.btdb/ha/routes.json"
python3 -m tools.ha_influx routes > "$BREAKTEST_DB_INFLUX_ROUTES"
export BREAKTEST_DB_INFLUX_BUCKET=ha
export BREAKTEST_DB_DATASET_READ_TOKEN="$HA_READ_TOKEN"
btdb serve .btdb/ha/data 127.0.0.1:8099
```

For an existing service, merge the generated route into the private file and configure a [reader scoped to ha](configuration.md#dataset-readers). Preserve all existing credentials. A TOML ingestion section takes precedence over JSON routes. The generated mapping distinguishes extra tags using the reserved prefix `tag:`. Older unprefixed extras cannot reliably distinguish tags from fields.

In another shell with the same secrets, create the dataset once. The check command sends an authenticated empty write, reads the samples schema through a narrow query and lists measurements.

```sh
ha_db() { python3 -m tools.ha_influx --url http://127.0.0.1:8099 --dataset ha "$@"; }
ha_db create
unset BREAKTEST_DB_ADMIN_TOKEN
ha_db check
```

## 2. Copy a stable interval

Use read-only source credentials. For v1 set INFLUX_USERNAME and INFLUX_PASSWORD if authentication is enabled. For v2 set INFLUX_TOKEN and supply `--org`. Use HTTPS for remote services or a loopback tunnel. Replace the sample times with integer Unix nanoseconds. The start is inclusive and the end exclusive. Choose one source per dataset.

```sh
# InfluxDB 1.x, default retention policy
ha_db migrate --source http://127.0.0.1:8086 --database homeassistant \
  --start-ns 1740000000000000000 --end-ns 1740086400000000000

# InfluxDB 2.x, --database names the bucket
ha_db migrate --source http://127.0.0.1:8086 --database homeassistant --org home \
  --start-ns 1740000000000000000 --end-ns 1740086400000000000
```

The importer discovers measurements and maps units such as °C, %, m³ and kWh to the same samples table as live writes. It compares timestamps, measurements, complete tag sets and field values for every logical point. A numeric value maps to float64, a textual state to text, and other fields to JSON. Signedness is lost in JSON. The importer refuses nonnumeric value fields, nontext states, lossy integer-to-float conversions, reserved field names and incompatible source schemas.

- Reissue the command after interruption. Each window is reread. Matching points are skipped and missing points copied. An unexpected point or conflicting field stops migration. Successful batches remain durable. There is no cross-window transaction.
- Add `--verify-only` for a read-only comparison. An empty overall source range fails verification. If a window is too large, reduce `--window-seconds` from its default of 300. Keep windows below 100,000 rows and 32 MiB of native JSON.
- Keep the destination exclusive during the copy. Pause or buffer the old producer for cutover, wait for queued writes to finish, then rerun through the final cutoff including possible late arrivals. Verify the complete interval. The tool cannot capture events that were never sent, detect a source permission hiding an entire series, or take an atomic snapshot of a live source.

## 3. Query and switch connections

Remove source credentials from the gateway environment. Run under a supervisor with the working directory set to the checkout root.

```sh
unset INFLUX_TOKEN INFLUX_USERNAME INFLUX_PASSWORD
ha_db serve --port 8087
```

Before redirecting production writes, compare the actual sensor queries against both databases. Reuse queries within the supported subset. Configure the integration writer and query sensors separately.

| Setting | Writer | Query sensors |
| --- | --- | --- |
| URL | Gateway URL or direct BreakTest writer | Gateway URL |
| v2 bucket and organization | ha and home | ha and home |
| v2 token | HA_WRITE_TOKEN | HA_READ_TOKEN |
| v1 database and username | ha and a nonempty username | ha and a nonempty username |
| v1 password | HA_WRITE_TOKEN | HA_READ_TOKEN |

Organization is accepted for client compatibility. The configured dataset and credentials determine access. Update database or bucket names embedded in queries if they differ. Test a new state change and confirm the latest reading and historical aggregates. Keep the old source and configuration until satisfied. To roll back, restore the original connections and reconcile points received since cutover. No Recorder configuration changes are required.

## Query coverage and limits

- InfluxQL `GET` or form `POST /query` supports SHOW DATABASES, MEASUREMENTS, FIELD KEYS and TAG KEYS. SELECT accepts one field or function, aliases, a measurement, AND comparisons, UTC time bounds, now() with fixed offsets, GROUP BY tags and time, fill with null, none, previous or a number, ORDER BY time, LIMIT and OFFSET. Functions include mean, min, max, sum, count, first, last, spread, difference, derivative and integral. The last three use raw points and default second units.
- Flux `POST /api/v2/query` returns annotated CSV. Supports buckets(), from, range, initial filter stages with AND comparisons, group, keep, sort, limit, aggregateWindow over populated windows, first, last, mean, sum, count, min, max and integral with range bounds. Includes strings.containsStr, literal identifiers with optional anchors for regexp.matchRegexpString and mapping _time into _value. Window counts require createEmpty false. Use bounded ranges. Arbitrary programs, joins, custom functions, calendar intervals, multi-statement queries and management commands are outside scope.
- Query example for v1 is `select mean(value) as value from "°C" where "entity_id" = 'hall' and time > now() - 1h`. For v2 use `from(bucket:"ha") |> range(start: -1h) |> filter(fn: (r) => r._field == "value" and r.entity_id == "hall") |> mean(column: "_value")`.
- Time and common tag equalities are pushed into native reads. Simple first and last selectors use a bounded timestamp lookup. Other queries including field discovery can hit the native 100,000-row or 32 MiB input budget. Flux expansion and responses are also bounded. Two queries may run concurrently. Reduce the interval or narrow the entity filter if a request exceeds a budget.
- The underlying dataset is append-only. The gateway merges fields at identical series timestamps in scan order. Overlapping corrections, retries suppressed by the native deduplication cache, simultaneous writers and repeated equal timestamps across segments can differ from InfluxDB overwrite behavior. Retain the source until query parity is verified.

## Reproduce the reference tests

```sh
cargo build --locked --release --bin btdb
python3.13 -m venv target/haenv
. target/haenv/bin/activate
python3 -m pip install -r tools/ha_influx/requirements-test.txt
bash tools/ha_influx/test.sh
```

The script starts disposable loopback InfluxDB 1.8.10 and 2.7.12 containers, exercises the [clients pinned by HA Core 2026.12.3](https://github.com/home-assistant/core/blob/2026.12.3/homeassistant/components/influxdb/manifest.json) against the reference servers and gateway, and stops the containers. It checks query data, timestamps, discovery, credential separation, partial copies, replay, verification and continued ingestion. It does not launch a full HA installation.
