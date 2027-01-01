"""One disposable peer per run, with only private bind mounts and ephemeral ports."""

import json
import os
import pathlib
import secrets
import socket
import subprocess
import sys
import time

root = pathlib.Path.cwd()
assert (
    __debug__ and root.name.startswith("btdb-p0.") and not root.stat().st_mode & 0o077
)
images = json.loads((root / "images.json").read_text())


def docker(*args, env=None):
    return subprocess.check_output(["docker", *args], env=env, text=True).strip()


def run(engine, scale, repeats, label):
    assert label.isalnum()
    data = root / label
    data.mkdir()
    # Only accessible through the private parent. Images run under different UIDs.
    data.chmod(0o777)
    env = dict(os.environ, TMPDIR=str(root))
    envs = {}
    flags = []
    args = []
    if engine in ("native", "influxql"):
        port, mount, img = 8099, "/bench", "breakingit/breaktest-db-standalone:0.6.0"
        for key in ["ADMIN_TOKEN", "INFLUX_TOKEN", "DATASET_READ_TOKEN"]:
            envs["BREAKTEST_DB_" + key] = secrets.token_hex(32)
        (data / "routes.json").write_bytes(
            subprocess.check_output(["./tsbs", "-routes"])
        )
        envs.update(
            BREAKTEST_DB_INFLUX_ROUTES="/bench/routes.json",
            BREAKTEST_DB_INFLUX_BUCKET="tsbs",
            BREAKTEST_DB_INFLUX_QUERY_BUCKETS="tsbs",
        )
        flags = [
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--mount",
            f"type=bind,src={root}/breaktest-db,dst=/usr/local/bin/breaktest-db,readonly",
            "--entrypoint",
            "breaktest-db",
        ]
        args = ["serve", "/bench/store", "0.0.0.0:8099"]
    elif engine == "influx1":
        port, mount, img = 8086, "/var/lib/influxdb", "influxdb:1.8.10"
        envs.update(INFLUXDB_DB="tsbs", INFLUXDB_REPORTING_DISABLED="true")
    elif engine == "clickhouse":
        port, mount, img = 8123, "/var/lib/clickhouse", images["clickhouse"]
        envs.update(CLICKHOUSE_SKIP_USER_SETUP="1")
    elif engine == "questdb":
        port, mount, img = 9000, "/var/lib/questdb", images["questdb"]
        envs.update(
            QDB_TELEMETRY_ENABLED="false",
            QDB_CAIRO_COMMIT_MODE="sync",
            QDB_SHARED_WORKER_COUNT="3",
        )
    elif engine == "influx3":
        port, mount, img = 8181, "/var/lib/influxdb3", images["influx"]
        args = [
            "influxdb3",
            "serve",
            "--node-id",
            "tsbs",
            "--object-store",
            "file",
            "--data-dir",
            mount,
            "--without-auth",
            "--wal-flush-interval",
            "10ms",
        ]
    elif engine == "timescale":
        port, mount, img = (
            5432,
            "/var/lib/postgresql",
            "timescale/timescaledb:2.32.1-pg18",
        )
        envs.update(
            POSTGRES_PASSWORD=secrets.token_hex(24),
            NO_TS_TUNE="true",
            TIMESCALEDB_TELEMETRY="off",
            PGDATA=mount + "/testdir",
        )
    else:
        raise ValueError(engine)
    env.update(envs)
    for key in envs:
        flags += ["-e", key]
    cid = docker(
        "run",
        "-d",
        "--pull=never",
        "--label",
        "p0=" + root.name,
        "--log-opt",
        "max-size=2m",
        "--memory=2g",
        "--memory-swap=2g",
        "--cpus=4",
        "-p",
        f"127.0.0.1::{port}",
        "--mount",
        f"type=bind,src={data},dst={mount}",
        *flags,
        img,
        *args,
        env=env,
    )
    try:
        assert docker("inspect", "-f", "{{.Config.Labels.p0}}", cid) == root.name
        host = docker("port", cid, str(port) + "/tcp")
        assert host.startswith("127.0.0.1:")
        for _ in range(150):
            try:
                with socket.create_connection(
                    ("127.0.0.1", int(host.split(":")[1])), 0.3
                ) as s:
                    s.settimeout(0.5)
                    if engine == "timescale":
                        s.sendall(bytes.fromhex("0000000804d2162f"))
                    else:
                        s.sendall(b"GET / HTTP/1.0\r\nHost: localhost\r\n\r\n")
                    if s.recv(1):
                        break
            except OSError:
                pass
            time.sleep(0.2)
        else:
            raise RuntimeError("startup failed")
        time.sleep(2)
        pid = docker("inspect", "-f", "{{.State.Pid}}", cid)
        cg = pathlib.Path("/sys/fs/cgroup") / pathlib.Path(
            "/proc", pid, "cgroup"
        ).read_text().split("::")[1].strip().lstrip("/")

        def counter(f, k):
            return int(
                dict(line.split() for line in (cg / f).read_text().splitlines())[k]
            )

        cpu = counter("cpu.stat", "usage_usec")
        peak = 0
        if engine == "timescale":
            env["TSBS_POSTGRES_DSN"] = (
                "postgres://postgres:"
                + envs["POSTGRES_PASSWORD"]
                + "@"
                + host
                + "/postgres?sslmode=disable"
            )
        mode = (
            ["-mode", engine] if engine in ("native", "influxql") else ["-peer", engine]
        )
        with subprocess.Popen(
            [
                "./tsbs",
                "-url",
                "http://" + host,
                "-scale",
                scale,
                "-queries",
                repeats,
                *mode,
            ],
            env=env,
        ) as proc:
            while proc.poll() is None:
                peak = max(peak, counter("memory.stat", "anon"))
                time.sleep(0.05)
            assert proc.returncode == 0
        print(
            json.dumps(
                dict(
                    engine=engine,
                    server_cpu=(counter("cpu.stat", "usage_usec") - cpu) / 1e6,
                    anon_peak=peak,
                    peak=int((cg / "memory.peak").read_text()),
                    oom=counter("memory.events", "oom_kill"),
                )
            )
        )
    finally:
        docker("rm", "-fv", cid)


run(*sys.argv[1:])
