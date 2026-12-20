# Install BreakTest DB

Use the standalone service for HTTP access on Linux or macOS. For an in-process store, skip to [Embed in Rust](embedded.md).

## Install from crates.io

With stable Rust and a C compiler, run `cargo install --locked breaktest-db` and check `breaktest-db --version`. Set the admin token below and start the installed command with `breaktest-db serve ./data/tutorial 127.0.0.1:8099`.

## Run btdb locally

Version 0.4.0 installs both `btdb` and `breaktest-db`. On Linux and macOS, run `btdb` in the foreground or use these commands from a shell.

```sh
btdb start
btdb status
btdb restart
btdb logs
btdb stop
```

By default the server listens on `127.0.0.1:8099` and stores data in `$HOME/.local/share/btdb`. The start command waits for readiness. Status shows the PID, address, readiness, uptime, resident memory and available disk space. Stop waits for pending writes and checkpoints. Restart preserves the running address unless you override it. Use Ctrl-C or SIGTERM to shut down a foreground process.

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

`bt run` uses its embedded database by default, even with a running daemon. To send one run to the local server using its generated credential, run these commands with the default data directory and port.

```sh
btdb start
BREAKTEST_DB_ADMIN_TOKEN="$(cat "$HOME/.local/share/btdb/.btdb/admin.token")" \
  bt run my-test --db-url http://127.0.0.1:8099
```

If you already exported your own admin token, omit the assignment. Setting `BT_DB_URL` also selects an external database. Leave it unset to keep the default embedded behavior.

### Existing commands

`breaktest-db serve ROOT ADDRESS` and `breaktest-db serve --config FILE` keep their original arguments and token requirements. The same commands work under the `btdb` name. These explicit `serve` commands remain foreground services managed by the caller. Use the existing [configuration guide](configuration.md) for TOML deployments.

## Get the source

The following source installation methods build from this repository. If you already have a checkout, start in its root directory.

```sh
git clone https://github.com/Breaking-IT/breaktest-db.git
cd breaktest-db
```

The examples use a POSIX shell, OpenSSL and curl 7.76 or newer. Generate a local admin token once. Keep it in a secret store for restarts. The commands below run the service in the background so you can use the same shell for queries.

```sh
export BREAKTEST_DB_ADMIN_TOKEN="$(openssl rand -hex 32)"
```

Choose **one** of the following methods. Both listen on port 8099 on your machine. The service uses plain HTTP. For remote clients, use a private network and terminate TLS before the service. Only give the admin token to trusted controllers.

## Build with Cargo

Install stable Rust with Cargo and a C compiler. Build the release binary and start it with a directory for the example data.

```sh
cargo build --release --locked
./target/release/breaktest-db --version
./target/release/breaktest-db serve ./data/tutorial 127.0.0.1:8099 &
db_pid=$!
```

The arguments to `serve` are the data directory and listen address. To install the binary on your Cargo path as well, run `cargo install --locked --path .`.

## Run with Docker

For a ready-to-run Compose service with persistent storage and TOML settings, follow the [standalone Docker quick start](docker.md).

Use Docker with BuildKit. The development build skips the image build's test suite. The named volume keeps your data when the container stops.

```sh
docker build --build-arg BREAKTEST_ENVIRONMENT=development -t breaktest-db:dev .
docker run -d --rm --name bt-db-tutorial --user 1000:1000 \
  -p 127.0.0.1:8099:8099 -e BREAKTEST_DB_ADMIN_TOKEN \
  -v bt-db-tutorial:/data breaktest-db:dev serve /data 0.0.0.0:8099
```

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

Expect `{"ready":true}`. Continue to [Your first dataset](first-dataset.md) in this shell.

| Symptom | What to check |
| --- | --- |
| Connection refused | Check the listen address and startup output. For Docker, use `docker logs bt-db-tutorial` while it runs. |
| HTTP 403 | Check that the client and server use the same admin token. A producer token only grants access to its source. |
| HTTP 503 on readiness | Run `admin status '{}'` and check for shutdown, low disk space or memory pressure. |
| Directory locked | Check for another writable process using the same directory. Keep one writer per root. |

## Stop and restart

After the tutorial, run `kill -TERM "$db_pid"` and then `wait "$db_pid"` for the Cargo process, or `docker stop -t 60 bt-db-tutorial` for Docker. Restart with the same token, directory or volume and launch command. In a fresh shell, define the helper again.

Stopping the service leaves live runs unsealed. Follow the [finalization steps](api.md#performance-runs) for completed tests. For backups that include generic datasets, see [Operations](operations.md) and the offline option `--offline-include-host-metrics`.
