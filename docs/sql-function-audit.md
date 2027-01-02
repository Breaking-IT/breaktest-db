# InfluxDB 1.8 functions in native SQL

In 0.7.0, dataset and performance run SQL share a Rust expression evaluator. The standard server and CLI include `run-sql`. Custom builds that disable default features must enable it for run SQL. The [optional InfluxQL gateway](../tools/influxql/README.md) remains the place to send existing InfluxQL statements.

## Example

```sql
SELECT sampler_name,
       COUNT(*) AS requests,
       ROUND(AVG(response_time), 2) AS avg_ms,
       ROUND(P95(response_time), 2) AS p95_ms
FROM requests_raw
GROUP BY sampler_name
ORDER BY p95_ms DESC;
```

Math runs on the resulting groups. Grouping and sorting use the selected numeric result, so rounding can create ties. To sort by the original precision, also select the unrounded measure under a separate alias. Rounding changes the value and does not pad trailing zeros.

## Catalog audit

The [InfluxDB 1.x function catalog](https://docs.influxdata.com/influxdb/v1/query_language/functions/) lists 52 names, including [HISTOGRAM](https://docs.influxdata.com/influxdb/v1/query_language/functions/#histogram), which the reference explicitly excludes from InfluxQL. The table maps the other 51 names to native SQL. The [shared test cases](../tests/support/sql_functions.rs) exercise numeric examples on the two SQL readers. They check BreakTest semantics. They do not prove every InfluxQL overload, result timestamp, error, null rule or numerical convention is identical.

| Family | Native SQL forms | Availability and semantics in 0.7.0 |
| --- | --- | --- |
| Aggregates | `COUNT(*)`, `COUNT(x)`, `MEAN(x)` or `AVG(x)`, `SUM(x)` | Existing on both |
| Distinct | `SELECT DISTINCT x`, `COUNT(DISTINCT x)`, `COUNT(DISTINCT(x))` | Added run support and nested count syntax |
| Statistics | `MEDIAN(x)`, `SPREAD(x)`, `STDDEV(x)` | Added run support. Spread is max minus min. Standard deviation is sample-based |
| Frequency and area | `MODE(x)`, `INTEGRAL(x)`, `INTEGRAL(x,'1m')` | Added on both. First observed value wins frequency ties. Trapezoidal area defaults to seconds and restarts within each group |
| Selectors | `MIN(x)`, `MAX(x)`, `PERCENTILE(x,0.95)` | Existing on both. SQL interpolates using a fraction from 0 to 1. InfluxQL accepts a percentage and can select a different observation |
| Endpoints | `FIRST(x)`, `LAST(x)` | Added on runs. Select the first or last non-null value by time |
| Ranked and sampled rows | `TOP(x,n)`, `BOTTOM(x,n)`, `SAMPLE(x,n)` | Added on both. Choose one selector per statement. The other selected columns come from the same observation. Use GROUP BY for per-key selection |
| Scalar math | `ABS`, `ACOS`, `ASIN`, `ATAN`, `CEIL`, `COS`, `EXP`, `FLOOR`, `LN`, `LOG2`, `LOG10`, `ROUND`, `SIN`, `SQRT`, `TAN` | Added on both. One numeric argument. Trigonometry uses radians |
| Two-argument math | `ATAN2(y,x)`, `LOG(x,base)`, `POW(x,exponent)` | Added on both |
| Ordered values | `CUMULATIVE_SUM(x)`, `DIFFERENCE(x)`, `NON_NEGATIVE_DIFFERENCE(x)`, `DERIVATIVE(x)`, `NON_NEGATIVE_DERIVATIVE(x)`, `ELAPSED(x)`, `MOVING_AVERAGE(x,n)` | Shared the existing dataset windows with runs. Specify time units as strings, for example `DERIVATIVE(x,'1m')` |
| Technical analysis | `EXPONENTIAL_MOVING_AVERAGE`, `DOUBLE_EXPONENTIAL_MOVING_AVERAGE`, `TRIPLE_EXPONENTIAL_MOVING_AVERAGE`, `TRIPLE_EXPONENTIAL_DERIVATIVE`, `RELATIVE_STRENGTH_INDEX`, `CHANDE_MOMENTUM_OSCILLATOR`, `KAUFMANS_EFFICIENCY_RATIO`, `KAUFMANS_ADAPTIVE_MOVING_AVERAGE` | Added all eight to runs. Datasets already supported the first. Use `(x,n)` for a period of n observations |
| Forecast | `HOLT_WINTERS(x,horizon,season)` | Added an additive forecast for evenly spaced numeric samples on both readers. See assumptions below |

## Differences and limits

- SQL scalar calls can wrap numeric columns, arithmetic, window results and aggregates in SELECT. For example, `ROUND(AVG(x) / 1000, 3)`. Give repeated functions unique aliases. Aggregate arguments remain column-oriented. SQL uses a bounded parser with 12 levels of nesting and 32 expression nodes. Existing JSON requests keep their own operation names and contracts.
- SQL adds `ROUND(x, places)` and `TRUNC(x, places)` with optional integer places from −15 to 15. Negative places work to the left of the decimal. Halfway cases round away from zero. Arithmetic generally uses float64. Null propagates. Invalid domains and non-finite results produce query errors. InfluxQL only supports one argument for ROUND.
- Windows use timestamp order and skip null inputs. Separate series with `OVER (PARTITION BY sampler_name ORDER BY time)`. The first observation seeds the exponential smoothers. The triple derivative is a percentage change. RSI uses Wilder smoothing. Momentum and efficiency use the last n changes. Those three and the adaptive average need n changes to warm up. The optional InfluxQL hold and warmup arguments are unavailable.
- The forecast projects future samples at the input cadence. Use season 0 for no seasonality, or provide at least two complete seasons. Missing or irregular observations cause an error. Fixed level, trend and seasonal weights of 0.3, 0.1 and 0.1 keep runtime linear. Forecasts differ from InfluxDB's fitted model and grouped syntax. Select `time` alongside the forecast for charting.
- Use `EXPLAIN` to distinguish native plans from `sql_series` and `run_series`. Ordinary summaries and percentile histograms keep their existing execution paths. Ungrouped TOP and BOTTOM on numeric fields retain at most n winners. Other series plans can retain up to 100,000 projected observations before LIMIT. Use a time predicate for larger histories. Run series scans have an 8 MiB input budget, with separate bounds for ranked reads and a 16 MiB series result budget. The series path accepts one grouping column and an optional unshifted time bucket for reductions or selectors. It excludes joins, HAVING, gap filling and series paging. Selectors and forecasts accept 1–10,000 output observations.

## Local performance check

Compared the qualified `c442ac2` source with this branch on the same Apple Silicon Mac. Both used the same compiler and `cargo build --release --locked --features studio --bin btdb-studio`. Each process opened a read-only local store. Six pairs of fresh processes alternated startup order. Each query ran four warmups and 50 measured repetitions per pair, alternating request order. The client timed loopback Studio API calls including parsing the response. It compared all result rows and the ORDER BY keys, allowing ties to exchange places.

| Existing query shape | Baseline median | Updated median | Median paired change |
| --- | ---: | ---: | ---: |
| Benchmart sampler count and average | 0.181 ms | 0.179 ms | −0.8% |
| Same measures plus P95, ranked by P95 | 1.219 ms | 1.063 ms | −13.3% |
| Benchmart latest 100 requests, all fields | 2.587 ms | 2.616 ms | +1.1% |
| Domoticz average for one name | 12.035 ms | 11.992 ms | +0.5% |
| Domoticz latest 1,000 with a measurement exclusion | 12.506 ms | 12.455 ms | −0.2% |

Columns show medians of the six process medians. Changes use the median of the six within-pair ratios, so their signs can differ from comparing the two independent medians. The Benchmart fixture has 8,899 requests and 26 sampler groups. The P95 comparison uses the unrounded query shared by both builds. A separate browser check applied the rounded preset, reopened it and added a five-second bucket.

| Workload | Paired change in process CPU time | Baseline peak RSS | Updated peak RSS |
| --- | ---: | ---: | ---: |
| Benchmart | −0.4% | 7.79 MiB | 8.05 MiB |
| Domoticz | −0.2% | 13.12 MiB | 13.20 MiB |

CPU is user plus system time for the Studio process including startup. RSS is the median process high-water mark from macOS wait4. These small warm read tests do not establish equivalence under sustained writes or bound memory use of every series operation.
