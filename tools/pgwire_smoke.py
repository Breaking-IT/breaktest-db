"""Real-driver checks. Run with psql, Psycopg 3 and node-postgres installed."""

from contextlib import contextmanager
import socket
import time
import os
import pathlib
import secrets
import subprocess
import sys
import tempfile

import psycopg

exe = pathlib.Path(sys.argv[1]).resolve()
password = secrets.token_hex(24)
env = dict(
    os.environ,
    BREAKTEST_DB_PG_PASSWORD=password,
    PGPASSWORD=password,
    PGHOST="127.0.0.1",
    PGDATABASE="demo",
    PGUSER="breaktest",
    PGSSLMODE="prefer",
)


@contextmanager
def backend(root):
    if len(sys.argv) < 3:
        yield ["--local", root]
        return
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    address = f"127.0.0.1:{port}"
    env["BREAKTEST_DB_ADMIN_TOKEN"] = secrets.token_hex(32)
    env["BREAKTEST_DB_DATASET_READ_TOKEN"] = secrets.token_hex(32)
    env["BREAKTEST_DB_INFLUX_BUCKET"] = "demo"
    with subprocess.Popen([sys.argv[2], "serve", root, address], env=env) as server:
        try:
            for _ in range(250):
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except ConnectionRefusedError:
                    time.sleep(0.02)
            else:
                raise RuntimeError("HTTP server did not start")
            yield ["--url", "http://" + address]
        finally:
            server.terminate()


with tempfile.TemporaryDirectory() as root:
    for sql in [
        "CREATE DATABASE demo",
        "CREATE TABLE cpu(time TIMESTAMP_NS, host TEXT, usage DOUBLE, ok BOOLEAN)",
        "INSERT INTO cpu VALUES (1, 'a', 1.5, true), (2, 'b', NULL, false)",
    ]:
        subprocess.run([exe, "sql", "--local", root, "-d", "demo", sql], check=True)

    with backend(root) as target:
        for write in [True, False]:
            # SIGTERM leaves pending rows in the WAL. Reopen with an offline
            # writer to recover and flush before testing published read-only data.
            if not write and target[0] == "--local":
                subprocess.run([exe, "sql", "--local", root, "-d", "demo",
                                "SELECT count(*) FROM cpu"], check=True)
            cmd = [exe, "pgwire", *target, "-d", "demo", "--port", "0"]
            if not write and target[0] == "--url":
                del env["BREAKTEST_DB_ADMIN_TOKEN"]
                refused = subprocess.run(cmd + ["--write"], env=env, capture_output=True, timeout=5)
                assert refused.returncode != 0 and b"requires admin" in refused.stderr
            with subprocess.Popen(
                cmd + (["--write"] if write else []), env=env, stdout=subprocess.PIPE, text=True
            ) as gateway:
                try:
                    line = gateway.stdout.readline()
                    print(line, flush=True)
                    env["PGPORT"] = line.split("127.0.0.1:")[1].split()[0]
                    out = subprocess.check_output(
                        ["psql", "-XAt", "-c", "SELECT count(*) AS n FROM cpu"],
                        env=env,
                        text=True,
                        timeout=10,
                    )
                    assert int(out) == (2 if write else 3), out
                    opts = dict(
                        host=env["PGHOST"],
                        port=env["PGPORT"],
                        user="breaktest",
                        dbname="demo",
                        password=password,
                        autocommit=True,
                        connect_timeout=5,
                    )
                    for bad in [{"password": "no"}, {"dbname": "other"}, {"user": "other"}]:
                        try:
                            psycopg.connect(**(opts | bad))
                            raise AssertionError("incorrect credentials accepted")
                        except psycopg.OperationalError:
                            pass
                    with psycopg.connect(**opts) as conn:
                        assert conn.execute("SHOW TABLES").fetchall() == [("cpu",)]
                        assert conn.execute(
                            "SELECT table_name FROM information_schema.tables "
                            "WHERE table_schema='public' ORDER BY table_name"
                        ).fetchall() == [("cpu",)]
                        assert conn.execute(
                            "SELECT column_name FROM information_schema.columns "
                            "WHERE table_name='cpu' ORDER BY ordinal_position"
                        ).fetchall() == [("time",), ("host",), ("usage",), ("ok",)]
                        value = "O'Brien $1 ; --"
                        insert = "INSERT INTO cpu VALUES (%s, %s, %s, %s)"
                        args = (1700000000000000001, value, 4.5, True)
                        if write:
                            assert conn.execute(insert, args, prepare=True).rowcount == 1
                        else:
                            try:
                                conn.execute(insert, args, prepare=True)
                                raise AssertionError("read-only write")
                            except psycopg.errors.InsufficientPrivilege:
                                pass
                        for label, expected in [(value, [args]), ("b", [(2, "b", None, False)]), ("x", [])]:
                            cur = conn.execute(
                                "SELECT * FROM cpu WHERE host = %s", (label,), prepare=True, binary=True
                            )
                            assert [c.type_code for c in cur.description] == [20, 25, 701, 16]
                            assert cur.fetchall() == expected
                        assert conn.execute(
                            "SELECT COUNT(*) AS n, AVG(usage) AS mean, P50(usage) AS p "
                            "FROM public.cpu WHERE time >= %s",
                            (1,),
                            binary=True,
                        ).fetchone() == (3, 3.0, 3.0)
                        for sql in (
                            "BEGIN",
                            "SELECT 1; SELECT 2",
                            "DROP TABLE cpu",
                            "SELECT missing FROM cpu",
                        ):
                            try:
                                conn.execute(sql, prepare=True)
                                raise AssertionError(sql)
                            except psycopg.Error:
                                pass
                            assert conn.execute("SELECT 1").fetchone() == (1,)
                    subprocess.run(
                        [
                            "node",
                            "-e",
                            """
const assert = require('node:assert/strict')
const client = new (require('pg').Client)({ssl:false})
;(async () => {
  await client.connect()
  try {
    assert.equal((await client.query('SELECT current_database()')).rows[0].current_database, 'demo')
    for (const host of ['a','b']) {
      const result = await client.query({name:'lookup', text:'SELECT time, host, ok FROM cpu WHERE host=$1 LIMIT $2', values:[host,1]})
      assert.deepEqual(result.rows, [{time: host === 'a' ? '1' : '2', host, ok: host === 'a'}])
    }
  } finally { await client.end() }
})().catch(err => { console.error(err); process.exitCode = 1 })
""",
                        ],
                        env=env,
                        check=True,
                        timeout=15,
                    )
                finally:
                    gateway.terminate()
print("psql, Psycopg and node-postgres passed")
