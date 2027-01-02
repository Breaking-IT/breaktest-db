# Install BreakTest DB

Use the standalone service for HTTP access on Linux or macOS. For an in-process store, skip to [Embed in Rust](embedded.md).

## Choose an installation

**Target version 0.7.0.** Until that release appears on [GitHub](https://github.com/Breaking-IT/breaktest-db/releases), build the candidate from its checkout. Release commands below assume publication. To explore without a server or credentials, run [Studio in demo mode](studio.md#try-the-demo).

For the fastest first query, install the archive for your platform, start `btdb`, check readiness and [run the example](#verify-sql-and-json). For an existing installation, [review rollback constraints](release-notes/0.7.0.md#upgrade-from-061) first.

Choose one server for the tutorial. Each example uses port 8099. For the HTTP examples use a POSIX shell, OpenSSL and curl 7.76 or newer.

| Method | Start here |
| --- | --- |
| Linux or macOS installer | [Download a package](releases.md), then [start btdb](#run-btdb-locally) |
| Prebuilt archive | [Verify and extract](releases.md), then use `./btdb` in place of `btdb` |
| Container without a checkout | [Docker Hub](#run-with-docker) |
| Configured container with InfluxDB writes | [Docker Compose](docker.md#choose-an-image) |
| Rust toolchain | [Cargo install](#install-from-cratesio) or [build locally](#build-with-cargo) |

## Install from crates.io

With stable Rust and a C compiler, install the release after publication.

```sh
cargo install --locked breaktest-db --version 0.7.0
btdb --version
```

## Run btdb locally

Version 0.7.0 installs `btdb`, `btdb-cli` and the `breaktest-db` compatibility command. For an extracted archive, add the directory containing all three to your shell PATH with `export PATH="$PWD:$PATH"`. On Linux and macOS, use `btdb` for foreground operation or start a daemon as follows.

```sh
btdb start
btdb status
```

If the server generated a token, load it in this shell using the path printed at startup. The example uses the default path. Skip this step if you supplied an environment token.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(cat "$HOME/.local/share/btdb/.btdb/admin.token")"
```

[Check readiness](#check-readiness) before sending requests. By default the server listens on `127.0.0.1:8099` and stores data in `$HOME/.local/share/btdb`. The start command waits for readiness. Status shows the PID, address, readiness, uptime, resident memory and available disk space. Stop waits for pending writes and checkpoints. Restart preserves the running address unless you override it. Use Ctrl-C or SIGTERM to shut down a foreground process.

Select an instance by its data directory. Pass the same `--data-dir` to each command, or set `BTDB_DATA_DIR`. The directory lock prevents two managed servers from sharing one directory. A private Unix socket handles local control. Keep the directory on a local filesystem that supports Unix sockets and file locks.

```sh
btdb start --data-dir ./data/demo --port 9099
btdb status --data-dir ./data/demo
btdb stop --data-dir ./data/demo
```

Use `--listen 0.0.0.0` for all IPv4 interfaces on port 8099, or `--listen 0.0.0.0:9099` for a custom port. Use `--port 0` to ask the OS for a free port and check the assigned address in the output. The service uses plain HTTP. Restrict remote access to a private network and terminate TLS before the service.

### Credentials and logs

If `BREAKTEST_DB_ADMIN_TOKEN` is unset, the server generates a token on first launch and stores it in `.btdb/admin.token` under the data directory with owner-only permissions. Start prints the file location. If you supply a token of at least 32 bytes through the environment, provide it again for restart. The server does not save that value. Keep the token private. The backup command excludes the entire `.btdb` directory.

`btdb logs` prints the current daemon log. At startup, a log of at least 10 MiB moves to `.btdb/btdb.log.1`, replacing the previous rotated log. Use a supervisor with foreground mode for automatic boot startup or continuous log management.

### Connect the BreakTest CLI

`bt run` uses its embedded database by default, even with a running daemon. With the admin token exported, select the external database for one run from your BreakTest project directory.

```sh
bt run my-test --db-url http://127.0.0.1:8099
```

Setting `BT_DB_URL` in the environment also selects an external database. Leave it unset to keep the default embedded behavior.

### Existing commands

`btdb serve ROOT ADDRESS` and `btdb serve --config FILE` keep their original arguments and token requirements. The `breaktest-db` compatibility command still accepts these arguments. These explicit `serve` commands remain foreground services managed by the caller. Use the existing [configuration guide](configuration.md) for TOML deployments.

## Get the source

The following source installation methods build from this repository. If you already have a checkout, start in its root directory.

```sh
git clone --branch v0.7.0 https://github.com/Breaking-IT/breaktest-db.git
cd breaktest-db
```

Before publication use the reviewed branch checkout instead of cloning an unavailable tag. For a local build, continue below. For the prebuilt container, skip to [Docker](#run-with-docker).

## Commands in 0.7.0

| Command | Purpose |
| --- | --- |
| `btdb` | Run the server or manage it with `start`, `stop`, `restart`, `status` and `logs` |
| `btdb-cli` | [Query data](sql.md), transfer CSV, import Influx data or back up a store |
| `btdb-studio` | Open the optional [browser UI](studio.md) |

Use `btdb-cli shell --url http://127.0.0.1:8099` for a running server or `btdb-cli shell --local PATH` for an offline store. Existing `breaktest-db` scripts remain supported. Change `btdb influx` to `btdb-cli influx`.

## Build with Cargo

Install stable Rust with Cargo and a C compiler. Build the server and CLI and start the server with a directory for the example data.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
cargo build --release --locked
export PATH="$PWD/target/release:$PATH"
btdb --version
./target/release/btdb serve ./data/tutorial 127.0.0.1:8099 &
db_pid=$!
```

The arguments to `serve` are the data directory and listen address. To install the commands on your Cargo path as well, run `cargo install --locked --path .`.

## Run with Docker

Use the [Docker Hub standalone image](https://hub.docker.com/r/breakingit/breaktest-db-standalone) directly. No checkout or Rust toolchain is required. Generate the token once and save it for future use.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
docker pull breakingit/breaktest-db-standalone:0.7.0
docker run -d --name bt-db-tutorial --user 1000:1000 \
  -p 127.0.0.1:8099:8099 -e BREAKTEST_DB_ADMIN_TOKEN \
  -v bt-db-tutorial:/data breakingit/breaktest-db-standalone:0.7.0 \
  serve /data 0.0.0.0:8099
docker exec bt-db-tutorial breaktest-db --version
```

Expect `BreakTest DB 0.7.0`. Use `docker exec -it bt-db-tutorial btdb-cli shell` to query from inside this container.

The container listens on all interfaces inside its network namespace. The published port accepts only local connections. The named volume preserves the data. Use [Docker Compose](docker.md) for TOML settings and separate writer credentials. Pin the same version for subsequent starts.

## Build a development image

From the [source checkout](#get-the-source), use Docker with BuildKit. The development build skips the image build's tests.

```sh
docker build --build-arg BREAKTEST_ENVIRONMENT=development -t breaktest-db:dev .
```

Skip the pull step above and substitute `breaktest-db:dev` in the run command.

## Check readiness

Define this helper in the shell that holds the token. All HTTP examples use POST, including reads. Pass the path without a leading slash and a JSON body.

```sh
BT_DB_URL=http://127.0.0.1:8099
admin() {
  curl --fail-with-body -sS -H "Authorization: Bearer $BREAKTEST_DB_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data "$2" "$BT_DB_URL/$1"
}
admin ready '{}'
```

Expect `{"ready":true}`. If this fails, check the following before loading data.

| Symptom | What to check |
| --- | --- |
| Connection refused | Check the listen address and startup output. For Docker, use `docker logs bt-db-tutorial` while it runs. |
| HTTP 403 | Check that the client and server use the same admin token. A producer token only grants access to its source. |
| HTTP 503 on readiness | Run `admin status '{}'` and check for shutdown, low disk space or memory pressure. |
| Directory locked | Check for another writable process using the same directory. Keep one writer per root. |

## Verify SQL and JSON

Use a fresh store or an unused database name. The commands below create `lab` and three samples. For Docker without a local CLI, define `dbcli() { docker exec bt-db-tutorial btdb-cli "$@"; }` and replace `btdb-cli` below with `dbcli`.

```sh
export BT_DB_URL=http://127.0.0.1:8099
btdb-cli create database lab
btdb-cli sql -d lab 'CREATE TABLE cpu (time TIMESTAMP_MS, host TEXT NOT NULL, usage FLOAT)'
btdb-cli sql -d lab "INSERT INTO cpu VALUES (0,'pi',45), (1000,'pc',32), (500,'pi',67)"
btdb-cli query -d lab "SELECT host, AVG(usage) AS mean_usage FROM cpu WHERE host = 'pi' GROUP BY host"
admin datasets/lab/tables/cpu/query '{"table":"cpu","start":0,"end":2000,"limit":3}'
```

Expect `pi` and `56.0` from SQL and three rows in timestamp order from JSON. On a second visit repeat only the reads. Repeating an insert appends more rows.

Next, [query buckets and percentiles](query-reference.md), [open Studio](studio.md#open-your-data), [create a JSON dataset](first-dataset.md) or [move from InfluxDB 1.8](influx-18-migration.md).

## Stop and restart

| Launch method | Stop | Resume |
| --- | --- | --- |
| Local daemon | `btdb stop` | `btdb start` |
| Source build with `serve` | `kill -TERM "$db_pid"` then `wait "$db_pid"` | Repeat the serve command with the original token and directory |
| Docker | `docker stop -t 60 bt-db-tutorial` | `docker start bt-db-tutorial` |

For a running daemon, `btdb logs` prints its log and `btdb restart` restarts it. Supply the same `--data-dir` to management commands if you changed the default. In a fresh shell, restore the token and define the helper again.

Stopping the service leaves live runs unsealed. Follow the [finalization steps](api.md#performance-runs) for completed tests. For backups that include generic datasets, see [Operations](operations.md) and the offline option `--offline-include-host-metrics`.
