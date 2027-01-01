"""Private, generated-only test stores on a cgroup v2 Docker host."""

import ctypes as c
import http.client
import json
import os
import pathlib
import re
import secrets
import shutil
import subprocess
import threading
import time

root = pathlib.Path.cwd()
if (
    not __debug__
    or not root.name.startswith("btdb-p0.")
    or root.stat().st_uid != os.getuid()
    or root.stat().st_mode & 0o077
):
    raise RuntimeError("Run in a private btdb-p0.* directory with assertions enabled")
lib = c.CDLL(str(root / "stream.so"))
lib.init_fixture(0)
lib.batch.restype = c.c_void_p
T = 1735689600000000
B = 10000000
cols = (
    [["time", "timestamp_us", False]]
    + [
        [x, "text", False]
        for x in "run_id location transaction_name sampler_name".split()
    ]
    + [
        [x, "int64", False]
        for x in "failed request_size response_size response_code response_connect_time response_latency response_time".split()
    ]
)


def batch(i):
    z = c.c_int()
    a = (c.c_uint64 * 5)()
    p = lib.batch(i, c.byref(z), a)
    return c.string_at(p, z.value), list(a)


def keyed(i):
    data, expected = batch(i)
    return b'{"request_id":"batch-' + str(i).encode() + b'",' + data[1:], expected


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def emit(kind, **x):
    print(json.dumps(dict(event=kind, at=time.time(), **x)), flush=True)


class Lab:
    def __init__(self, key, new=False, ramdisk=False, prior=None):
        assert re.fullmatch("[a-z0-9]+", key)
        self.key = key
        cfg = root / (key + ".cfg")
        if new:
            assert not cfg.exists()
            assert shutil.disk_usage(root).free > 28 * 2**30
            binary = root / "breaktest-db"
            if prior is None:
                mount = root / key
                mount.mkdir(mode=0o700)
            else:
                # The only reusable store is one created by this lab. Do not
                # start a second writer or accept arbitrary external paths.
                assert not ramdisk and isinstance(prior, Lab)
                mount = root / prior.key
                assert mount.is_dir() and mount.resolve() == mount
                assert (
                    docker("inspect", "-f", "{{.State.Status}}", prior.cid) == "exited"
                )
                prior_mounts = json.loads(
                    docker("inspect", "-f", "{{json .Mounts}}", prior.cid)
                )
                assert any(
                    m["Destination"] == "/bench" and m["Source"] == str(mount)
                    for m in prior_mounts
                )
                binary = root / "fixed-db"
                assert binary.is_file() and not binary.is_symlink()
            token = secrets.token_hex(24)
            env = dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=token)
            cid = subprocess.check_output(
                [
                    "docker",
                    "create",
                    "--pull=never",
                    "--label",
                    "p0=" + root.name,
                    "--user",
                    f"{os.getuid()}:{os.getgid()}",
                    "--memory=512m",
                    "--memory-swap=512m",
                    "--cpus=4",
                    "--log-opt",
                    "max-size=5m",
                    "-p",
                    "127.0.0.1::8099",
                    "-e",
                    "BREAKTEST_DB_ADMIN_TOKEN",
                    "--mount",
                    f"type=bind,src={binary},dst=/usr/local/bin/breaktest-db,readonly",
                    *(
                        [
                            "--tmpfs",
                            f"/bench:rw,size=80m,uid={os.getuid()},gid={os.getgid()}",
                        ]
                        if ramdisk
                        else ["--mount", f"type=bind,src={mount},dst=/bench"]
                    ),
                    "--entrypoint",
                    "breaktest-db",
                    "breakingit/breaktest-db-standalone:0.6.0",
                    "serve",
                    "/bench",
                    "0.0.0.0:8099",
                ],
                env=env,
                text=True,
            ).strip()
            with os.fdopen(
                os.open(cfg, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
            ) as out:
                json.dump([cid, token], out)
        self.cid, self.token = json.loads(cfg.read_text())
        assert re.fullmatch("[0-9a-f]{64}", self.cid)
        assert docker("inspect", "-f", "{{.Config.Labels.p0}}", self.cid) == root.name
        if new:
            self.start()
        elif docker("inspect", "-f", "{{.State.Running}}", self.cid) == "true":
            self.attach()

    def start(self):
        docker("start", self.cid)
        self.attach()

    def attach(self):
        self.local = threading.local()
        self.port = int(docker("port", self.cid, "8099/tcp").split(":")[-1])
        pid = docker("inspect", "-f", "{{.State.Pid}}", self.cid)
        self.cg = pathlib.Path("/sys/fs/cgroup") / pathlib.Path(
            "/proc", pid, "cgroup"
        ).read_text().split("::")[1].strip().lstrip("/")
        assert (
            self.num("memory.max") == 512 * 2**20 and self.num("memory.swap.max") == 0
        )
        assert (self.cg / "cpu.max").read_text().strip() == "400000 100000"
        for _ in range(600):
            try:
                if self.request("/ready", {})[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.1)
        raise RuntimeError("not ready")

    def num(self, f):
        return int((self.cg / f).read_text())

    def stats(self):
        def read(f):
            return {
                k: int(v)
                for k, v in (
                    line.split() for line in (self.cg / f).read_text().splitlines()
                )
            }

        m = read("memory.stat")
        return dict(
            anon=m["anon"] + m["shmem"],
            cache=m["file"] - m["shmem"],
            peak=self.num("memory.peak"),
            oom=read("memory.events")["oom_kill"],
            cpu=read("cpu.stat")["usage_usec"] / 1e6,
            read=sum(
                int(a[7:])
                for a in (self.cg / "io.stat").read_text().split()
                if a.startswith("rbytes=")
            ),
        )

    def request(self, path, payload):
        if not hasattr(self.local, "conn"):
            self.local.conn = http.client.HTTPConnection(
                "127.0.0.1", self.port, timeout=420
            )
        h = self.local.conn
        url = path if path.startswith("/") else "/datasets/check/" + path
        h.request(
            "POST",
            url,
            payload if isinstance(payload, bytes) else json.dumps(payload).encode(),
            {
                "Authorization": "Bearer " + self.token,
                "Content-Type": "application/json",
            },
        )
        r = h.getresponse()
        return r.status, json.loads(r.read())

    def post(self, path, payload):
        status, body = self.request(path, payload)
        if status != 200:
            raise RuntimeError((path, status, body))
        return body

    def create(self):
        return self.post(
            "create",
            dict(
                version=1,
                lifecycle="continuous",
                settings=dict(
                    flush_rows=150000,
                    flush_ms=60000,
                    flush_bytes=60 << 20,
                    partition="year",
                    durable_writes=True,
                ),
                tables={"samples": cols},
            ),
        )

    def kill(self):
        docker("kill", "--signal=KILL", self.cid)

    def remove(self):
        docker("rm", "-fv", self.cid)
