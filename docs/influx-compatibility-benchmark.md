# InfluxDB compatibility measurements

Local ARM64 macOS release binaries, HTTP on loopback, disposable stores. The baseline was `000c96a` with `--features influx-query`. The candidate used its default features. These descriptive results do not establish equivalence or production capacity.

## Influx traffic

Six rounds in rotating order, 50,000 points per store across eight series, one writer, 1,000 points per durable batch. Timings include HTTP. Each query ran once to warm up and five times for measurement. The table shows medians across the per-store medians. The same candidate binary served the original and generic layouts.

| Layout | Points/s | Mean ms | Last ms | Group by tag ms | One-second windows ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Main, Home Assistant | 85,644 | 36.66 | 0.392 | 38.98 | 37.66 |
| Candidate, Home Assistant | 82,819 | 32.37 | 0.426 | 33.45 | 31.50 |
| Candidate, generic | 86,559 | 31.12 | 0.412 | 32.88 | 30.67 |

On the original layout, mean, grouped and windowed reads took 12–16% less time. The last-value lookup took 0.034 ms longer. Ingestion was 3.3% lower in this run. An earlier six-round run measured 81,361 versus 86,449 points/s, so the direction of the write difference varied. The generic layout promoted the two tag columns and one numeric field and stored a second integer field in JSON.

The harness first created a Home Assistant store with the baseline, shut it down, reopened it with the candidate and compared all 1,000 points plus the query mean. Separate reference tests compared migrations and selected queries against InfluxDB 1.8.10 and 2.7.12. The Home Assistant 2026.12.3 cutover test passed on both source versions during development with 10 query sensors, 12 migrated readings and 16 readings after resuming writes. The installed k6 InfluxDB output passed a local custom Trend readback. Grafana, Telegraf and UniFi Poller coverage uses HTTP request and line-protocol fixtures.

## Native BreakTest workload

Four interleaved rounds per mode with one million tagged synthetic requests per store, one producer. All cases checked the native percentile result. The mixed case issued a median of 26.5 concurrent-workload InfluxQL reads per run. These figures exercise the native server API and do not measure dashboard rendering.

| Mode | Requests/s | Median live ms | Median sealed ms |
| --- | ---: | ---: | ---: |
| Main | 10,842,278 | 2.194 | 2.540 |
| Candidate, Influx reads disabled | 10,745,553 | 2.259 | 2.532 |
| Candidate, enabled and idle | 10,785,074 | 2.203 | 2.451 |
| Candidate, concurrent polling | 11,309,916 | 2.119 | 2.578 |

## Reproduce

Build the baseline in a separate checkout and pass its absolute path as `BASE`. Run from the candidate checkout with Docker pointed to a local daemon, Python 3.11+ and the pinned Influx clients installed in a virtual environment. The k6 test also needs k6 on PATH.

```sh
cargo build --locked --release --bin btdb
export BTDB="$PWD/target/release/btdb"
PYTHONPATH=tools python3 -m tools.influx.benchmark "$BASE" "$BTDB" --rounds 6
PYTHONPATH=tools python3 -m tools.ha_influx.benchmark "$BASE" "$BTDB" "$BTDB" --rounds 4
PYTHONPATH=tools python3 -m tools.influx.test_compat
PYTHONPATH=tools python3 -m tools.influx.k6_smoke
bash tools/ha_influx/test.sh
python3 -m tools.ha_influx.e2e
```
