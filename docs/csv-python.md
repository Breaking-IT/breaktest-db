# CSV, Python and shell completion

## First import

From the repository root, build with `cargo build --release --locked`. These commands create a fresh local database, infer a table from the [sample file](../examples/temperatures.csv), and compute a per-room average.

```sh
db=./target/release/breaktest-db
root=./data/csv-demo
"$db" create database home --local "$root"
"$db" import readings -d home --local "$root" --file examples/temperatures.csv --create --time-unit ms
"$db" describe readings -d home --local "$root"
"$db" query -d home --local "$root" --csv \
  'SELECT room, AVG(temperature) AS mean, COUNT(*) AS samples FROM readings GROUP BY room'
```

```csv
room,mean,samples
kitchen,20.5,2
office,19.5,2
```

The missing temperature was excluded from the average. Both office observations contributed to the row count.

Use `--local` for offline stores. If a server owns the directory, omit `--local` and use the [server connection settings](sql.md#connect-to-a-server). The same commands work over HTTP.

## Export or append

```sh
"$db" export readings -d home --local "$root" --file readings.csv
printf 'time,room,temperature,online\n2026-01-01T10:01:00Z,office,20.0,true\n' |
  "$db" import readings -d home --local "$root"
"$db" export readings -d home --local "$root" | gzip > readings.csv.gz
```

- Omit `--file` or use `--file -` for stdin or stdout. File exports refuse to replace an existing file. Check exit status before using an export, especially when piping output.
- `export TABLE` streams a single snapshot in storage order, including pending and persisted rows and repeated timestamps. It avoids sorting, paging and the 100,000-row query cap. `query --csv` formats a normal tabular result with the [usual SQL limits](sql.md#sql-subset). Use the latter for sorting, filters or aggregates.
- `import TABLE` matches column names and accepts reordered headers. Use `--create` once for a **new table in an existing SQL database**. It samples up to 512 records, stopping after about 1 MiB, and infers nullable boolean, int64, float64 or text fields. Timestamps need a column named `time`. Use `--time-unit s|ms|us|ns` with `--create`. The default is microseconds. The CLI accepts integer ticks or RFC 3339 values exactly representable in the declared unit.
- Inference uses only the sample. Define the schema with `CREATE TABLE` before importing if later rows differ, integer precision matters, or fields contain identifiers, JSON, UUIDs or binary values. Existing JSON datasets accept imports into their existing tables. Keep the same schema and time unit when restoring a CSV.
- Each request targets 4,096 rows or 2 MiB of JSON. Adjust the row count with `--batch-size 1..65536`. A single larger row must fit the 8 MiB request limit. Native field validation and durability policies still apply.
- Imports commit **per batch**. An error reports the acknowledged row count. The table and previous successful batches remain. A connection failure can leave the last batch uncertain. Check the stored data before resuming. Both clients retry only explicit flush backlog rejections with bounded backoff.

### CSV format

Use UTF-8, a header, commas and double quotes. Escape a quote by doubling it. Quoted fields may contain newlines. Headers are trimmed and folded to lowercase. Each table column must occur exactly once.

| Value | Representation |
| --- | --- |
| Timestamp | Integer Unix ticks in the table unit on export |
| Missing value | `\N` |
| Empty text or binary | Empty field |
| Literal text starting with a backslash | Double the initial backslash, so `\\N` stores the literal two-character string `\N` |
| Empty field in other types | Null if nullable |
| Boolean | `true` or `false` |
| JSON column in full export | JSON-encoded value inside a CSV field, including quotes around JSON strings |
| Binary | Base64 as in the native API |

CSV exports preserve text, including spreadsheet formulas. Import untrusted files as text if opening them in spreadsheet software.

## Shell completion

Run `"$db" shell --local "$root" -d home`. Press Tab after `sel`, `FROM rea` or `SELECT * FROM readings WHERE tem`. Complete database names after `USE`. Column completion uses the table in the current statement, including prior lines. Catalog requests happen only on Tab. Up and Down recall up to 100 statements in memory. Closing the shell discards history. Ctrl-C clears the pending statement and Ctrl-D exits. Piped scripts remain noninteractive.

## Python client

Use Python 3.10 or later. Run `python3 -m pip install ./python` inside a virtual environment, or set `PYTHONPATH=./python` to use the [single module](../python/breaktest_db.py) directly. The client uses only standard-library modules at runtime.

For the local example above, first close the shell. Start the server with the same root in a separate terminal, keeping the same admin token available to your Python process. Follow the [installation guide](install.md) for credentials. The client reads `BT_DB_URL` (default `http://127.0.0.1:8099`) and `BREAKTEST_DB_ADMIN_TOKEN`. An explicit `read_token=` selects the scoped read endpoint. If no admin token is available, the client can also use `BREAKTEST_DB_DATASET_READ_TOKEN`.

```python
from breaktest_db import Client

with Client(database="home") as db:
    print(db.tables())
    print(db.describe("readings"))
    result = db.query("SELECT room, AVG(temperature) FROM readings GROUP BY room")
    for row in result["rows"]:
        print(dict(zip(result["columns"], row)))
    db.export_csv("readings", "snapshot.csv")
```

The client reuses one connection. Use a separate client per thread. `query` and `execute` return the server's JSON dictionary. `databases()`, `tables()`, `describe(table)` and `create_database(name)` expose catalog operations. Set `db.database` to change the current database.

```python
from breaktest_db import BatchError, Client

with Client(database="home") as db:
    db.execute("CREATE TABLE load (time TIMESTAMP_MS, watts INT)")
    try:
        count = db.insert_many("load", ((i * 1000, i % 100) for i in range(100_000)))
        print(count)
    except BatchError as exc:
        print("Acknowledged rows", exc.accepted)
        raise
```

Use positional lists or tuples in table order for bulk inserts. Send values as data through `insert_many` instead of formatting them into SQL. `db.import_csv("readings", "snapshot.csv")` appends to an existing table and expects integer timestamp ticks. Both Python CSV methods take file paths. `export_csv` streams output to a new file. Ordinary JSON responses are limited to 64 MiB by the client.

## HTTP and embedded interfaces

| Operation | Request |
| --- | --- |
| Import | Admin-only `POST /datasets/{id}/import` with `{"table":"load","rows":[[1000,120],[2000,125]]}`. Returns the native append acknowledgement. Available with the `sql` feature. |
| Export | `POST /datasets/{id}/export` with `{"table":"load"}`. Uses the admin or scoped dataset read token and a chunked `text/csv` response. A missing final chunk indicates an incomplete export. Available with `server,csv`. |
| Embedded Rust | Use `Embedded::admin` for batch import and `store.export_csv("home", "load", &mut writer)` for streaming to a Rust writer. Enable `csv` for embedded CSV without the HTTP client or editor. |

## Verification

Run the following from the repository root. The Python tests use temporary loopback servers. The benchmark runs on Linux and macOS, measures per-process wall time and peak RSS, and compares each generated CSV with its full export byte for byte.

```sh
cargo build --locked --release
cargo test --locked --release --test csv
python3 -m unittest discover -s python -v
python3 tools/csv_bench.py target/release/breaktest-db
```

### Local measurements

Three runs of the release CLI on the development Mac used one million four-column rows, paired timestamps, eight host names and the default durable write policy. The table shows median elapsed time and the highest observed peak RSS. Every output matched its input byte for byte.

| Operation | Median time | Rows/second | Highest peak RSS |
| --- | ---: | ---: | ---: |
| Import with inference | 3.657 s | 273,480 | 12.44 MiB |
| Full table export | 0.208 s | 4,813,616 | 5.78 MiB |

The default binary grew by 0.52 MiB. Over three runs of [the SQL benchmark](../tools/sql_bench.py), median loopback JSON latency on the 100,000-row aggregate was 294 µs before and 284 µs after. Idle server RSS rose by 16 KiB. These desktop results vary with system load and do not establish throughput on other hardware or with concurrent writers.
