# BreakTest DB for Grafana

A Go datasource backend and TypeScript configuration and query editors for Grafana 13.
The backend requests sparse columnar JSON directly from BreakTest DB, constructs
wide Grafana frames and preserves missing samples. There is no runtime dependency
on Infinity, Python or an external adapter.

## Requirements

Use a BreakTest DB server that supports `format: "columnar"` on dataset
aggregates and queries, including sparse group IDs, offsets and filters.
This plugin requires that server feature even when compression is off.
Older servers without gzip can still respond with uncompressed columns.
Run the commands below from `grafana/breaktest-datasource`.

## Build and install

Use the Go toolchain in go.mod, Node 22 and npm. The following builds for Linux amd64.

```sh
npm ci
npm run build
go test ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o dist/gpx_breaktest_linux_amd64 .
```

Install the contents of dist in the Grafana plugin directory under
`breakingit-breaktest-datasource/`. Keep the backend executable. For a trusted
local development build, add only this ID to the existing
[unsigned plugin allowlist](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#allow_loading_unsigned_plugins)
and restart Grafana. Use signed releases for general distribution.

Add a BreakTest DB datasource and configure the server URL, comma-separated
dataset IDs and bearer token. Use an isolated read-only instance. The DB
currently requires an admin token for dataset queries. Limit Grafana admin
access and keep the token in secureJsonData. Use TLS outside a private
network. The datasource refuses redirects and queries outside the configured
dataset list. Save and test checks status on every listed dataset.

Enable **Request gzip compression from BreakTest DB** for compressed HTTP
responses. Inspect `schema.meta.custom.encoding` and `wireBytes` on each frame.
The latter is the server Content-Length in bytes, or -1 if unavailable.
This setting concerns the DB to Grafana hop. It leaves browser compression
unchanged. The server may return small responses uncompressed.

## Query model

This version requires tables with timestamp_us and numeric results. Choose a
dataset, table, aggregation, comma-separated fields and optional grouping
dimensions. Use filters such as `[["cpu","eq","cpu-total"]]`. Legends can
include `{{group}}`. Zero interval uses the Grafana interval with a one-second
minimum. A nonzero interval in milliseconds takes precedence. The dashboard
clone uses replayIntervals to match the Infinity steps of 10 seconds, one
minute and five minutes across the one-hour and six-hour thresholds.

A gauge shows the last occupied second of the preceding two minutes. The
specialized replay counter modes expect a dedicated timestamp_us, rx, tx table
with unsigned counter values. They reproduce the replay's positive-delta
bandwidth, last-pair Mbps, preceding-day GB and 30-day Europe/Amsterdam totals.
Use a table of precomputed deltas for dailySum. Gauge and counter modes are
specific to the replay. The generic aggregate mode supports dynamic series.
There is no schema discovery or dashboard variable editor yet.

## Example

For a dataset named monitoring with a CPU table, use the following target in
a Grafana time series panel. Replace the datasource UID with your installation's UID.

```json
{
  "refId": "A",
  "datasource": {"type": "breakingit-breaktest-datasource", "uid": "my-breaktest"},
  "dataset": "monitoring",
  "table": "cpu",
  "operation": "avg",
  "fields": ["usage_idle"],
  "groupBy": ["host"],
  "filters": [["cpu", "eq", "cpu-total"]],
  "complement": true,
  "intervalMsOverride": 60000
}
```
