# BreakTest DB for Grafana

Use this datasource with Grafana 13 and the matching BreakTest DB HTTP server.
It reads generic datasets and run tag summaries through a Go backend. Existing 0.1.0 dashboard
targets keep their operation, fields, legends and replay options. The new query
options require BreakTest DB 0.4.0 or later.

## Get the plugin

Download `breakingit-breaktest-datasource-<version>.zip` and `SHA256SUMS`
from the matching [BreakTest DB release](https://github.com/Breaking-IT/breaktest-db/releases)
when available. Check the digest before extracting. You can also run the
**Grafana datasource** workflow for a branch and download the ZIP inside
the `release-grafana` artifact.

To build from the repository root, install Cargo, the Go toolchain specified
in `grafana/breaktest-datasource/go.mod`, Node 22, npm, zip and unzip. Run

```sh
bash tools/release/grafana.sh
```

The script compiles the editor, runs the Go tests and creates one ZIP under
`dist/` for Linux and macOS on AMD64 and ARM64. The build reads the
`breaktest-db` package version from Cargo metadata and stamps the plugin
manifest. Change only the DB version when preparing a release. For editor
development, run `npm ci && npm run build` inside the plugin directory.
The frontend build alone does not compile a backend executable.

## Install and connect

1. Extract the ZIP into Grafana's plugins directory. The archive contains
   `breakingit-breaktest-datasource/plugin.json`, the editor and executables.
   Preserve executable permissions. Replace the old plugin directory on upgrade.
2. The ZIP is unsigned. For a trusted private installation, add
   `breakingit-breaktest-datasource` to Grafana's existing
   [unsigned plugin allowlist](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#allow_loading_unsigned_plugins)
   and restart Grafana. Use signed builds where required.
3. On the DB server, set `BREAKTEST_DB_INFLUX_BUCKET` to the existing dataset
   ID and configure a separate random `BREAKTEST_DB_DATASET_READ_TOKEN` of
   at least 32 characters. This token permits status, tags, query and aggregate
   for that dataset. Keep the admin and writer credentials separate.
4. Add **BreakTest DB** under Grafana data sources. Enter the URL reachable
   from the Grafana server, the dataset ID and the reader token. Use TLS
   outside a private network. The plugin stores the token in secureJsonData,
   refuses redirects and queries only configured datasets and runs.
5. Choose **Save & test** to check access and refresh the schema. A
   comma-separated list works when the credential can read every entry.
   The first dataset is the default. A scoped token covers one dataset.

## Tag variables and native runs

These features require a server build with tag support. For datasets, the
editor marks [tag columns](../../docs/dataset-tags.md) in the filter and group
selectors. A query variable can use `tag_keys(unifi, usw_ports)` or
`tag_values(unifi, usw_ports, device_name)`. Values use the dashboard range.
Set refresh to **On time range change**. For a dependent port variable use
`tag_values(unifi, usw_ports, port_idx, device_name=$device)`. A parent can
select several switches. Discovery uses the configured column types, so a
parent such as `port_idx=$port` also works with integer port indices.

For load tests set `BREAKTEST_DB_RUN_TAGS_READ_IDS` to a comma-separated
list of allowed run IDs and `BREAKTEST_DB_RUN_TAGS_READ_TOKEN` to an independent
random secret of at least 32 characters on the server. In the datasource
configure **Allowed run IDs** and **Run tag read token**. For a run-only
datasource leave dataset fields blank. The plugin checks the run allowlist
separately and has no path to request per-request metadata.

Choose **Run** if both sources are enabled. Select the run and measures,
optionally group by multiple tag keys and select one or more values per
filter. Values for a key match any selection. Different keys must all
match. To cascade Grafana query variables, create these in order.

| Variable | Query |
| --- | --- |
| service | `run_tag_values(run-A, service)` |
| device | `run_tag_values(run-A, device, service=$service)` |
| step | `run_tag_values(run-A, step, service=$service, device=$device)` |

Enable **Multi-value** on the parent variables. In the panel, add the
corresponding filters and enter `$service` and `$device` as custom values.
Use an entire variable reference without formatting suffixes. A value
containing a comma stays one choice. Leave **Custom all value** empty to
let Grafana expand all selections. Avoid expanding more than 4,096 run
list entries across the query. Cascading filters restrict discovery and
do not implicitly apply to panels. Run discovery covers the run dictionary.
Use matching server and plugin builds for filtered discovery and lists.

Native run queries use a half-open dashboard range and millisecond buckets
converted to PostgreSQL-epoch microseconds. Whole-second aligned ranges and
steps allow configured tag summaries. Inspect `coverage` and `rollup` in frame
metadata for partial runs and summary usage.

## Build a dataset panel

Select a dataset and table. The editor discovers columns and rollups from the
dataset profile. Time ranges use the declared Unix seconds, milliseconds,
microseconds or nanoseconds. Grafana's end instant is included. Automatic
intervals have a one-second minimum. A positive millisecond override takes
precedence. Second-resolution tables round the interval up to whole seconds.

| Mode | Result |
| --- | --- |
| aggregate | Numeric time series with one or more measures, grouping, filters, gap filling, calculations and comparisons |
| raw | Table of samples with optional columns, filters, sort order, limit and offset. Omit columns to read all fields. |
| rollup | Count, sum, min, max and average by dimension at an interval declared in `rollups` and representable in whole milliseconds |
| gauge | Last occupied second of the two minutes preceding the end of the range |

For a time series, use **Add measure** once per operation and field. Choose
`count` and `*` to count rows. Add a group such as `route` and use
`{{group}}` in legends. Text equality and inequality filters expand
multi-value variables such as `$host` into `in` and `not_in` predicates.
Text list filters accept entries like `["$host", "gateway"]`. For integer
or boolean columns, use `in` with a JSON list such as `["$port"]`. The
backend restores the column type after template substitution. Legends
support single-value variables. Enter numbers and booleans as JSON
values and use JSON arrays for `in` and `not_in` filters.

For cumulative counters, group by every column identifying a series.
`increase` and `counter_rate` account for resets. `delta` and `rate` use the
range of values inside each bucket. Percentiles, standard deviation and
reset-aware counters need raw samples. Use narrower time ranges for large
queries. Raw reads have a 100,000-row limit and the plugin limits decoded
responses to 64 MiB. Grafana numeric series use double precision.

### Example target

For the checkout table, compare traffic and P95 latency to one hour earlier.
The calculation divides failed requests by all requests and returns a percentage.
The DB returns current, baseline, difference and percentage change columns.
Choose a dashboard range with data in both windows.

```json
{
  "refId": "A",
  "datasource": {"type": "breakingit-breaktest-datasource", "uid": "my-breaktest"},
  "dataset": "shop",
  "table": "checkout",
  "aggregates": [["count", "*"], ["sum", "failed"], ["p95", "duration_ms"]],
  "groupBy": ["route"],
  "calculate": [["error_pct", "sum_failed", "%", "count_all"]],
  "fill": "null",
  "compare": {"shift": "-1h"},
  "intervalMsOverride": 60000,
  "explain": true
}
```

In **Query options**, use `explain` and `profile` to see the plan and server
timings under `schema.meta.custom` in the query inspector. Comparisons also
include `baseline_plan` and `baseline_profile` when requested. Automatic
rollups are enabled by default. Disable them to compare a raw scan.
The optional bucket origin uses table ticks.

Enable gzip on the datasource to request compressed responses from the DB.
Frame metadata includes the response encoding and wireBytes (Content-Length
or -1 when unavailable). Small responses may be uncompressed.

### Replay compatibility

The historical `positiveRate`, `latestRate`, `dayIncrease` and `dailySum`
modes expect a dedicated timestamp_us, rx, tx table of unsigned values.
Daily history uses precomputed deltas and Europe/Amsterdam calendar days.
`replayIntervals` retains the original 10-second, one-minute and five-minute steps.

## Test tag discovery and queries

From the plugin directory, run `npm run build && node tags.test.mjs` to
exercise the compiled editor's variables and `go test ./...` for the
backend. From the repository root, `python3 tools/test_grafana_tags.py`
uses a local release binary and temporary dataset and run. It verifies
scoped access, then reads 50,000 requests through the Grafana backend
both live and after sealing. It requires the Go toolchain and Python on
a Unix host.

### Local energy days

Select **Calendar days** in aggregate mode and enter an IANA zone (default `Europe/Amsterdam`). Saved queries use `calendarZone`. The server chooses UTC boundaries for each local midnight. This mode clears fixed interval, origin, calculations, comparison and fill. Select `counter_delta` for last minus first within each bucket. It preserves negative changes. Use `increase` when you need reset handling. Both features require the matching database server.
