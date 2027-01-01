# PostgreSQL clients, InfluxQL, Parquet and JavaScript

Choose the integration your application needs. These tools work with [SQL databases and existing generic JSON datasets](sql.md). The examples use `monitoring.cpu` from the [local SQL walkthrough](sql.md#try-it-locally).

| Goal | Component | Where it runs |
| --- | --- | --- |
| Copy a database from InfluxDB 1.8 | [bt-influxql copy](../tools/influxql/README.md#copy-an-influxdb-18-database) | One-shot client with source and destination HTTP access |
| Run InfluxQL against dataset tables | [bt-influxql](../tools/influxql/README.md) | Optional Go client over the dataset API |
| Connect with a PostgreSQL driver | `--features pgwire` | Separate loopback process |
| Export tables for DuckDB or a data lake | `--features parquet-export` | CLI or embedded Rust application |
| Use SQL, batch writes and CSV from Node.js | [JavaScript client](../javascript) | Application using built-in `fetch` |

Build either Rust feature individually or both together. The default build excludes the gateway and the Parquet library. Running `serve` opens only the usual HTTP listener, including in builds with both features. These integrations require no changes to the JSON API or existing stores.

```sh
cargo build --locked --release --features pgwire,parquet-export
export PATH="$PWD/target/release:$PATH"
```

## Connect a PostgreSQL driver

For a running server, set `BT_DB_URL` and `BREAKTEST_DB_DATASET_READ_TOKEN` for the configured database. Unset `BREAKTEST_DB_ADMIN_TOKEN` when using the scoped token. The admin token takes precedence when both are present. Choose an independent gateway password of 16–1024 bytes. Run one of these commands.

```sh
read -s BREAKTEST_DB_PG_PASSWORD  # enter a separate password from your password manager
export BREAKTEST_DB_PG_PASSWORD
# Live data through the existing HTTP server
breaktest-db pgwire -d monitoring --url http://127.0.0.1:8099

# Or use an offline store, with the SQL shell closed
breaktest-db pgwire -d monitoring --local ./data/sql-demo
```

Keep the gateway on a trusted machine. It binds to `127.0.0.1:5433` and uses cleartext password authentication on loopback. TLS is unavailable. The upstream HTTP client also uses plain HTTP. Use a private tunnel for remote connections. Set `--port` to change the local port. Stop the foreground process with Ctrl+C.

Connect from another terminal with the same gateway password available. `psql` will prompt for it if you omit `PGPASSWORD`.

```sh
read -s PGPASSWORD  # enter the same gateway password
export PGPASSWORD
psql -X -h 127.0.0.1 -p 5433 -U breaktest -d monitoring \
  -c 'SELECT host, AVG(usage) AS mean FROM cpu GROUP BY host'
```

For Psycopg 3, enable autocommit. The driver binds values separately from the query.

```python
import psycopg

with psycopg.connect(host="127.0.0.1", port=5433, dbname="monitoring",
                     user="breaktest", autocommit=True) as db:
    rows = db.execute("SELECT time, usage FROM cpu WHERE host = %s ORDER BY time",
                      ("pi",), prepare=True, binary=True).fetchall()
    print(rows)
```

For node-postgres (`npm install pg`), use a named query for repeated reads. The default driver returns bigint ticks as strings.

```js
import pg from 'pg'

const db = new pg.Client({
  host: '127.0.0.1', port: 5433, database: 'monitoring',
  user: 'breaktest', password: process.env.PGPASSWORD, ssl: false
})
await db.connect()
try {
  const { rows } = await db.query({
    name: 'by-host',
    text: 'SELECT time, usage FROM public.cpu WHERE host = $1 ORDER BY time LIMIT $2',
    values: ['pi', 50]
  })
  console.table(rows)
} finally {
  await db.end()
}
```

### Compatibility and limits

The gateway implements a subset of the [PostgreSQL v3 simple and extended message flows](https://www.postgresql.org/docs/18/protocol-flow.html). It advertises a 16.0 compatibility version. Drivers can parse, bind, describe, execute, flush, sync and close statements and portals. Describing a prepared query reads schema metadata without executing the query. Execution uses the existing BreakTest SQL engine and its [limits](sql.md). Results are materialized by that engine. Portal fetches can split delivery into smaller batches. For full tables, use the streaming exports below.

- Each listener serves one database, user `breaktest` and schema `public`. Read-only access is the default. `--write` also enables `INSERT` with admin or writable local access. Create databases and tables through the CLI or HTTP client.
- Local read-only mode sees published data. After an abrupt writer shutdown, reopen with a writable owner to recover the WAL. For live and pending rows use the running server's HTTP endpoint. Keep a single writable owner per root.
- Use one statement at a time in autocommit mode. Transactions, `COPY`, cancellation, general PostgreSQL casts, session settings and the complete PostgreSQL system catalog are unsupported. Tools requiring `pg_catalog`, including many `psql` backslash commands, may fail. Use `SHOW TABLES`, `DESCRIBE cpu` or the two narrow metadata views below.
- Text and binary formats support bool, smallint, integer, bigint, real, double precision and UTF-8 text. Timestamp columns and buckets return bigint ticks in the source unit. `UINT32` uses bigint. `UINT64`, decimal, UUID, JSON and base64 binary values use text. Use the native import API for bulk writes or values beyond the signed integer range.
- Use `$1` through `$128` in comparisons, `LIMIT` and `INSERT VALUES`. Unknown parameter types are inferred from the column or limit where possible. Strings are quoted as literals. The bound SQL limit is 16 KiB.
- Up to eight clients, 32 statements and 16 portals per connection, one suspended result per connection, a 64 KiB frontend message limit and a five-minute idle read timeout. The gateway allocates a thread per connected client.

```sql
SELECT table_name FROM information_schema.tables
WHERE table_schema = 'public' ORDER BY table_name;

SELECT column_name, data_type, is_nullable FROM information_schema.columns
WHERE table_name = 'cpu' ORDER BY ordinal_position;
```

## Export a table to Parquet

```sh
breaktest-db export cpu -d monitoring --local ./data/sql-demo \
  --format parquet --file cpu.parquet
breaktest-db export cpu -d monitoring --url http://127.0.0.1:8099 \
  --format parquet --file live-cpu.parquet
duckdb -c "SELECT host, avg(usage) FROM 'cpu.parquet' GROUP BY host"
```

CSV remains the default. Export creates a new file and refuses to overwrite an existing one. Omit `--file` to pipe binary output. Check the exit status before using a piped result. The Rust API is `Embedded::export_parquet(database, table, &mut writer)` and also works with `default-features = false` and `features = ["parquet-export"]`.

Local export scans a single snapshot in storage order, including pending samples in a writable store. The remote CLI requests the schema, verifies the header and converts the server's existing CSV snapshot locally. Remote CSV records are limited to 8 MiB. Compression and row-group buffering run on the exporting machine. The writer uses Zstandard level 1 and starts a new group at 8,192 rows or about 4 MiB of estimated row data. A large row can exceed that target. Encoding buffers and file metadata use additional memory.

Timestamp fields carry UTC logical types. Seconds are scaled to milliseconds with overflow checks. Milliseconds, microseconds and nanoseconds keep their units. Some readers reduce timestamp precision. The file preserves nullability, integer signedness, floating-point widths, booleans and binary bytes. UUIDs, decimal values and JSON use UTF-8. File metadata `breaktest.schema` contains the source column names, types and nullability.

## JavaScript over HTTP

Install the [local ESM package](../javascript) with `npm install /path/to/breaktest-db/javascript` or import `./javascript/index.js` from this repository. It includes TypeScript declarations and has no runtime dependencies. Use Node.js 22 or newer and keep tokens on the application server.

```js
import { Client } from 'breaktest-db'

const db = new Client({ database: 'monitoring' })
console.log(await db.tables())
console.table(await db.describe('cpu'))
const { columns, rows } = await db.query('SELECT time, host, usage FROM cpu LIMIT 20')
console.log(columns, rows)
```

The client reads the same URL and token variables as the CLI. You can pass `url` and either `token` or `readToken` explicitly. Scoped access requires a database and routes SQL through `/datasets/{id}/sql`. Use an admin token for setup and writes.

```js
import { Client, BatchError } from 'breaktest-db'
import { createWriteStream } from 'node:fs'
import { pipeline } from 'node:stream/promises'

const db = new Client({ database: 'sensors' })
await db.createDatabase('sensors')
await db.execute('CREATE TABLE meter (time TIMESTAMP_NS, watts DOUBLE)')
try {
  await db.insertMany('meter', [[1700000000000000001n, 115.5], [1700000000000000002n, null]])
} catch (error) {
  if (error instanceof BatchError) console.error(error.accepted, 'rows acknowledged')
  throw error
}
await pipeline(await db.exportCsv('meter'), createWriteStream('meter.csv', { flags: 'wx' }))
```

`insertMany` accepts an iterable or async iterable of positional rows. The default batch size is 4,096 rows with a 2 MiB target and an 8 MiB per-request ceiling. Set `{ batchSize: 500 }` as the third argument to lower it. Only explicit flush-backlog rejections are retried. A lost connection can leave the last batch's outcome unknown. Use `BigInt` for values outside the safe integer range. The client decodes large integer literals as `BigInt`. JSON responses are limited to 64 MiB. The default `timeoutMs` is 60,000 per request, including the CSV stream. Increase it for large transfers.

## Verification

```sh
cargo test --release --locked --features pgwire,parquet-export,studio \
  --test interop --test csv --test sql --test studio
BT_TEST_BIN="$PWD/target/release/breaktest-db" node --test javascript/client.test.js
# Additional checks when psql, Psycopg 3 and node-postgres are installed
python3 tools/pgwire_smoke.py target/release/breaktest-db
python3 tools/pgwire_smoke.py target/release/breaktest-db target/release/breaktest-db
```

The second driver run uses an HTTP backend. Substitute a previous release with SQL and CSV support as the second binary to check interoperability across versions. Set `BT_EXPORT_BIN` alongside `BT_TEST_BIN` for a remote Parquet check using Python DuckDB.

### Phase 6 performance check

On one development Mac we alternated 20 pairs of default release builds before and after Phase 6 using `tools/sql_bench.py`. Each run checked JSON and SQL average/count responses over 100,000 flushed rows. The table shows medians of the per-run measurements.

| Measurement | Before | After |
| --- | ---: | ---: |
| Idle server RSS | 2.67 MiB | 2.75 MiB |
| After JSON and SQL reads | 23.52 MiB | 23.45 MiB |
| JSON median | 401 µs | 404 µs |
| SQL median | 447 µs | 424 µs |
| JSON p95 | 746 µs | 709 µs |
| SQL p95 | 787 µs | 741 µs |

The default binary grew by about 26 KiB. In a separate local read-only gateway run, Psycopg 3 measured a median of 425 µs for 200 prepared binary average/count queries after 20 warmups over 100,000 rows. The process used 6.0 MiB RSS before connection and 10.3 MiB after the reads. These short sequential checks include normal run-to-run variation and exclude concurrent ingestion, peak memory and constrained devices.
