# Move Home Assistant InfluxDB sensors and history to BreakTest DB

BreakTest DB can serve [Home Assistant's built-in InfluxDB integration](https://www.home-assistant.io/integrations/influxdb/) on its normal HTTP port. The Rust server accepts the existing line-protocol writes, translates a subset of InfluxQL and Flux into dataset reads, and returns JSON or annotated CSV. Both directions use one process, one dataset and the same listener.

Build the server with `cargo build --locked --release --features influx-query --bin btdb`. Standard builds include this feature. This guide uses the original dataset selected by `BREAKTEST_DB_INFLUX_QUERY_DATASET`. Existing data and routes need no changes. For other clients, see [generic InfluxDB compatibility](influx-compatibility.md). Leave both query environment settings unset to disable reads. For write-only installations use [direct ingestion](home-assistant.md).

The optional setup, check and history transfer commands use Python 3.11+ from this checkout and exit after use. The running database requires no Python installation. Only differential testing requires Python packages or Docker. Keep the listener on loopback or use a TLS reverse proxy with network restrictions for remote HA clients.

## 1. Prepare an isolated destination

Choose a fresh dataset and keep your original InfluxDB running. The example uses BreakTest DB on port 8099 and source InfluxDB on 8086. Set three independent random secrets of at least 32 ASCII characters in a private environment. Save them securely for restarts.

```sh
umask 077
export BREAKTEST_DB_ADMIN_TOKEN=$(openssl rand -hex 32)
export HA_WRITE_TOKEN=$(openssl rand -hex 32)
export HA_READ_TOKEN=$(openssl rand -hex 32)
mkdir -p .btdb/ha
export BREAKTEST_DB_INFLUX_ROUTES="$PWD/.btdb/ha/routes.json"
python3 -m tools.ha_influx routes > "$BREAKTEST_DB_INFLUX_ROUTES"
export BREAKTEST_DB_INFLUX_BUCKET=ha
export BREAKTEST_DB_INFLUX_QUERY_DATASET=ha
export BREAKTEST_DB_DATASET_READ_TOKEN="$HA_READ_TOKEN"
target/release/btdb serve .btdb/ha/data 127.0.0.1:8099
```

For an existing service, merge the generated route into the private file and configure a [reader scoped to ha](configuration.md#dataset-readers). Preserve all existing credentials. A TOML ingestion section takes precedence over JSON routes. The generated mapping distinguishes extra tags using the reserved prefix `tag:`. Older unprefixed extras cannot reliably distinguish tags from fields.

In another shell with the same secrets, create the dataset once. The check command sends an authenticated empty write, reads the samples schema through a narrow query and lists measurements after validating InfluxQL discovery.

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

Keep source credentials out of the server environment. After migration, unset INFLUX_TOKEN, INFLUX_USERNAME and INFLUX_PASSWORD in the migration shell. Run `ha_db check` once more. The server is already listening on the destination port.

Before redirecting production writes, compare the actual sensor queries against both databases. Reuse queries within the supported subset. Configure the integration writer and query sensors separately.

| Setting | Writer | Query sensors |
| --- | --- | --- |
| URL | http://127.0.0.1:8099 | http://127.0.0.1:8099 |
| v2 bucket and organization | ha and home | ha and home |
| v2 token | HA_WRITE_TOKEN | HA_READ_TOKEN |
| v1 database and username | ha and a nonempty username | ha and a nonempty username |
| v1 password | HA_WRITE_TOKEN | HA_READ_TOKEN |

Organization is accepted for client compatibility. The configured dataset and credentials determine access. Update database or bucket names embedded in queries if they differ.

### Cut over the reader first

The order matters when Home Assistant restores entity states on restart. In the Docker test, moving the writer first caused the last temperature of 21.5 °C to be recorded again during restart. After the next 24 °C reading, the sample count was five instead of four and the mean was 21.1 °C instead of 21 °C. These are new state events with new timestamps. The migration itself copied each point once.

1. Pause or buffer events and verify the final copy. Keep the original data and connection settings for rollback. The test stops the disposable source to rule out fallback reads.
2. Change the connection properties for the query sensors first. For YAML sensors, update their secrets and restart HA. Leave the existing InfluxDB writer pointed at the old destination during startup. An offline source can produce temporary writer connection errors.
3. Compare sensor values, units and counts after HA finishes starting. Reconfigure the existing InfluxDB integration writer through **Settings → Devices & services**. Switch its URL and credentials to BreakTest DB without another HA restart.
4. Resume events. Check a fresh reading and verify the count and aggregate after the normal sensor refresh. Reconcile any events buffered during the switch. On rollback restore the original connections and reconcile points received since cutover.

This sequence avoids counting startup state restoration in the new dataset during cutover. Future HA restarts can still emit state events. Plan for those events when calculating sample counts or means. No Recorder configuration changes are required.

## Query coverage and limits

- InfluxQL `GET` or form `POST /query` supports SHOW DATABASES, MEASUREMENTS, FIELD KEYS and TAG KEYS. SELECT accepts raw columns, a wildcard or one function, aliases, a measurement, AND comparisons, UTC time bounds, now() with fixed offsets, GROUP BY tags and time, fill with null, none, previous or a number, ORDER BY time, LIMIT and OFFSET. Functions include mean, min, max, sum, count, first, last, spread, difference, derivative and integral. The last three use raw points and default second units.
- Flux `POST /api/v2/query` returns annotated CSV. Supports buckets(), from, range, initial filter stages with AND comparisons, group, keep, sort, limit, aggregateWindow over populated windows, first, last, mean, sum, count, min, max and integral with range bounds. Includes strings.containsStr, literal identifiers with optional anchors for regexp.matchRegexpString and mapping _time into _value. Window counts require createEmpty false. Use bounded ranges. Arbitrary programs, joins, custom functions, calendar intervals, multi-statement queries and management commands are outside scope.
- Query example for v1 is `select mean(value) as value from "°C" where "entity_id" = 'hall' and time > now() - 1h`. For v2 use `from(bucket:"ha") |> range(start: -1h) |> filter(fn: (r) => r._field == "value" and r.entity_id == "hall") |> mean(column: "_value")`.
- Time and common tag equalities are pushed into native reads. Simple first and last selectors use a bounded timestamp lookup. Other queries including field discovery can hit the native 100,000-row or 32 MiB input budget. Flux expansion and responses are also bounded. Two compatibility queries may execute concurrently. Query memory admission is shared with native reads. Responses are limited to 16 MiB. On a shared platform instance, active HA queries and backfills consume CPU, memory and storage bandwidth. Schedule large backfills outside load tests. Reduce the interval or narrow the entity filter if a request exceeds a budget.
- The underlying dataset is append-only. The Rust query adapter merges fields at identical series timestamps in scan order. Overlapping corrections, retries suppressed by the native deduplication cache, simultaneous writers and repeated equal timestamps across segments can differ from InfluxDB overwrite behavior. Retain the source until query parity is verified.

## Reproduce the reference tests

```sh
cargo build --locked --release --features influx-query --bin btdb
python3.13 -m venv target/haenv
. target/haenv/bin/activate
python3 -m pip install -r tools/ha_influx/requirements-test.txt
bash tools/ha_influx/test.sh
```

The script starts disposable loopback InfluxDB 1.8.10 and 2.7.12 containers, exercises the [clients pinned by HA Core 2026.12.3](https://github.com/home-assistant/core/blob/2026.12.3/homeassistant/components/influxdb/manifest.json) against the reference servers and the Rust server directly, and stops the containers. It checks query data, timestamps, discovery, credential separation, partial copies, replay, verification and continued ingestion. It does not launch a full HA installation.

## Test a real Home Assistant cutover

From the checkout on Docker Desktop, with Python 3.11+ and `host.docker.internal` able to reach host loopback, run the following. The test uses random loopback ports and temporary credentials. It runs the native Rust binary on the host. Docker runs HA and the source databases. No existing HA configuration or database is used.

```sh
cargo build --locked --release --features influx-query --bin btdb
python3 -m tools.ha_influx.e2e
```

Append `--version 1` or `--version 2` to test only one API. The test creates a fresh HA 2026.12.3 instance for each source, InfluxDB 1.8.10 and 2.7.12. It uses HA onboarding, the built-in InfluxDB config flow, four event-driven template sensors and ten query sensors. Each run checks the following.

- HA writes three sets of temperature, humidity, energy and mode readings to the source. Its query sensors read back seven temperature functions, mean humidity, latest energy and latest mode.
- The migration and verification commands compare all 12 points, including timestamps, measurements, tags and fields. InfluxDB is then stopped.
- The same HA instance restarts with new reader connection secrets. A SHA-256 comparison verifies that `configuration.yaml`, including every sensor definition, is unchanged. The test compares entity IDs, states and units, then reconfigures the same writer entry.
- Four new readings go through the HA writer. The test waits for HA's own polling cycle and checks all ten results, the unchanged historical interval and exactly 16 stored points. The temporary instances and their volumes are removed on exit.

## Compare database performance

See the [Home Assistant benchmark](ha-influx-benchmark.md) for a side-by-side comparison with InfluxDB 1.8.10 and 2.7.12. It covers result parity, writes, reads, concurrent traffic, storage, CPU and memory.

## Compare platform performance

Keep a release binary from the base revision. Build the default and query-enabled binaries with the same compiler, build settings and machine. Save separate copies because both builds write to the same output path.

```sh
cargo build --locked --release --bin btdb
cp target/release/btdb target/platform
cargo build --locked --release --features influx-query --bin btdb
cp target/release/btdb target/native
PYTHONPATH=tools python3 -m tools.ha_influx.benchmark /path/to/baseline/btdb target/platform target/native
```

The benchmark rotates four cases for five rounds on disposable databases. Each case ingests one million requests with dynamic tags and verifies live, sealed and filtered groups and the pooled P95. The fourth case also queries the mean of 1,000 HA readings on the same server, waiting 10 ms after each completed query. Compare rows per second and median live and sealed read latency across runs. This is a local contention check. Sustained ingestion, large historical scans and production concurrency need workload-specific testing.
