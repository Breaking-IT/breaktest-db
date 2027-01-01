"""Loopback-only Docker and native server measurements for local DB benchmarks.

Use a prebuilt Linux image with /usr/local/bin/breaktest-db, sh and find.
A disposable named volume keeps /data on Linux across forced restarts. Every
server gets its own cgroup. Counter reads include a small docker-exec shell
in the container, outside the wall-time measurement. Memory peaks are for
the lifetime of this server. Kernel disk I/O can lag or be served from cache.
"""
import contextlib
import ctypes
import http.client
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

from roundtrip import ADMIN, local_client


def _docker(*args, env=None):
    return subprocess.check_output(["docker", *args], env=env, text=True, timeout=90).strip()


@contextlib.contextmanager
def docker_volume():
    name = "bt-bench-" + secrets.token_hex(16)
    _docker("volume", "create", name)
    try:
        yield name
    finally:
        _docker("volume", "rm", name)


@contextlib.contextmanager
def docker_serve(image, volume, *, crash=False, env=None, timeout=60):
    # Pass the test credential through process environment, never CLI arguments.
    variables = {**(env or {}), "BREAKTEST_DB_ADMIN_TOKEN": ADMIN}
    flags = [opt for key in variables for opt in ("--env", key)]
    cid = _docker("run", "-d", "--pull=never", "--cpus=4", "--memory=4g",
                  "--memory-swap=4g", "--user=0:0", "--cgroupns=private",
                  "--mount", f"type=volume,source={volume},target=/data",
                  "--publish", "127.0.0.1::8099", *flags,
                  "--entrypoint", "/usr/local/bin/breaktest-db", str(image),
                  "serve", "/data", "0.0.0.0:8099", env={**os.environ, **variables})
    try:
        endpoint = _docker("port", cid, "8099/tcp")
        if not endpoint.startswith("127.0.0.1:"):
            raise RuntimeError(f"expected a loopback port, got {endpoint}")
        post = local_client(int(endpoint.split(":")[1]), timeout=timeout)
        post.container = cid
        deadline = time.monotonic() + timeout
        while True:
            try:
                post("/ready")
                break
            except (OSError, http.client.HTTPException):
                if time.monotonic() >= deadline:
                    raise TimeoutError("Docker DB startup")
                if _docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
                    raise RuntimeError("Docker DB exited during startup")
                time.sleep(0.05)
        yield post
        if crash:
            if _docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
                raise RuntimeError("Docker DB exited before crash injection")
            _docker("kill", "--signal=KILL", cid)
        else:
            _docker("stop", "--time=60", cid)
        state = json.loads(_docker("inspect", "-f", "{{json .State}}", cid))
        if state["OOMKilled"] or state["ExitCode"] != (137 if crash else 0):
            raise RuntimeError(f"unexpected Docker DB exit: {state}")
    finally:
        _docker("rm", "-f", cid)


def stored_bytes(post, subdir="", *, root=None):
    """Sum logical file lengths, excluding container image, directory and volume overhead."""
    if hasattr(post, "container"):
        text = _docker("exec", post.container, "find", str(Path("/data") / subdir),
                       "-type", "f", "-printf", "%s\\n")
        return sum(map(int, text.split()))
    return sum(f.stat().st_size for f in (Path(root) / subdir).rglob("*") if f.is_file())


_CGROUP = """
set -eu
cd /sys/fs/cgroup
for file in cpu.stat memory.current memory.peak io.stat; do
    while read -r line; do printf '%s %s\\n' "$file" "$line"; done < "$file"
done
"""


def _container(cid):
    values = {}
    io = []
    for line in _docker("exec", cid, "sh", "-ec", _CGROUP).splitlines():
        key, *parts = line.split()
        if key == "cpu.stat":
            values[parts[0]] = int(parts[1])
        elif key == "io.stat":
            io.append(dict(v.split("=", 1) for v in parts[1:]))
        else:
            values[key] = int(parts[0])
    return dict(cpu_usec=values["usage_usec"], user_usec=values["user_usec"],
                system_usec=values["system_usec"], memory_bytes=values["memory.current"],
                peak_memory_bytes=values["memory.peak"],
                read_bytes=sum(int(dev["rbytes"]) for dev in io),
                write_bytes=sum(int(dev["wbytes"]) for dev in io))


def _linux(pid):
    path = Path("/proc") / str(pid)
    fields = (path / "stat").read_text().rsplit(")", 1)[1].split()
    tick = os.sysconf("SC_CLK_TCK")
    user, system = [int(x)*1_000_000//tick for x in fields[11:13]]
    io = dict(line.split(": ") for line in (path / "io").read_text().splitlines())
    mem = {line.split(":")[0]: int(line.split()[1])*1024
           for line in (path / "status").read_text().splitlines()
           if line.startswith(("VmHWM:", "VmRSS:"))}
    return dict(cpu_usec=user+system, user_usec=user, system_usec=system,
                memory_bytes=mem["VmRSS"], peak_memory_bytes=mem["VmHWM"],
                read_bytes=int(io["read_bytes"]), write_bytes=int(io["write_bytes"]))


def _darwin(pid):
    # Darwin SDK sys/resource.h, rusage_info_v4. CPU time is in Mach ticks.
    class Usage(ctypes.Structure):
        _fields_ = [("uuid", ctypes.c_byte * 16),
                    ("user", ctypes.c_uint64), ("system", ctypes.c_uint64),
                    ("unused1", ctypes.c_uint64 * 5), ("footprint", ctypes.c_uint64),
                    ("unused2", ctypes.c_uint64 * 8), ("read", ctypes.c_uint64),
                    ("written", ctypes.c_uint64), ("unused3", ctypes.c_uint64 * 10),
                    ("peak", ctypes.c_uint64), ("unused4", ctypes.c_uint64 * 6)]

    lib = ctypes.CDLL(None, use_errno=True)
    timebase = (ctypes.c_uint32 * 2)()
    usage = Usage()
    if lib.proc_pid_rusage(pid, 4, ctypes.byref(usage)) or lib.mach_timebase_info(timebase):
        raise OSError(ctypes.get_errno(), "native process counters unavailable")
    user, system = [ticks*timebase[0]//(timebase[1]*1000) for ticks in (usage.user, usage.system)]
    return dict(cpu_usec=user+system, user_usec=user, system_usec=system,
                memory_bytes=usage.footprint, peak_memory_bytes=usage.peak,
                read_bytes=usage.read, write_bytes=usage.written)


def snapshot(post):
    if hasattr(post, "container"):
        return _container(post.container)
    if sys.platform == "darwin":
        return _darwin(post.pid)
    if sys.platform.startswith("linux"):
        return _linux(post.pid)
    raise RuntimeError("native resource accounting requires macOS or Linux")


def delta(before, after):
    """CPU time and I/O deltas plus memory at start, end and lifetime peak."""
    result = dict(after, initial_memory_bytes=before["memory_bytes"])
    for key in ("cpu_usec", "user_usec", "system_usec", "read_bytes", "write_bytes"):
        result[key] -= before[key]
    return result
