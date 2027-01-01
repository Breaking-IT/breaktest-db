"""Cross-open dense blocks and recover an unflushed binary batch in the prior image."""
from contextlib import contextmanager
import http.client
import json
import secrets
import struct
import subprocess
import sys
import time


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


@contextmanager
def server(image, volume):
    key = secrets.token_hex(32)
    cid = docker("run", "-d", "--mount", f"source={volume},destination=/bench",
                 "-p", "127.0.0.1::8099", "-e", "BREAKTEST_DB_ADMIN_TOKEN=" + key,
                 image, "serve", "/bench", "0.0.0.0:8099")
    try:
        port = int(docker("port", cid, "8099/tcp").rsplit(":", 1)[1])

        def request(path, data):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                binary = isinstance(data, bytes)
                conn.request("POST", path, data if binary else json.dumps(data),
                             {"Authorization": "Bearer " + key, "Content-Type":
                              "application/octet-stream" if binary else "application/json"})
                response = conn.getresponse()
                body = response.read()
                assert response.status == 200, (path, response.status, body[:300])
                return json.loads(body) if body else None
            finally:
                conn.close()

        for _ in range(100):
            try:
                request("/ready", {})
                break
            except OSError:
                time.sleep(.1)
        else:
            raise TimeoutError(image)
        yield lambda op, data: request("/datasets/test/" + op, data)
    finally:
        # Simulate a crash on this disposable server to exercise WAL recovery.
        docker("rm", "-f", cid)


def check(before, after):
    volume = docker("volume", "create")
    try:
        n = 1024
        profile = dict(version=1, lifecycle="continuous", settings=dict(
            flush_rows=100000, flush_bytes=1 << 24, flush_ms=60000, durable_writes=True),
            tables={"t": [["time", "timestamp_us", False], ["tag", "text", False],
                          ["v", "int64", False]]})
        query = dict(table="t", start=0, end=2*n, interval=2*n,
                     aggregates=[["count", "v"], ["sum", "v"]])
        frame = (b"BTC\x01\x01t" + struct.pack("<I", n) + struct.pack("<q", 1)*n
                 + struct.pack("<I", 1)*n + b"x"*n + struct.pack(">q", -3)*n)
        with server(after, volume) as call:
            call("create", profile)
            assert call("append", frame)["durable"]
            call("flush", {})
            assert call("append", frame)["durable"]
        with server(before, volume) as call:
            assert call("aggregate", query)["rows"][0][-2:] == [2*n, -6*n]
            call("append", {"table": "t", "rows": [[1, "z", 1]]})
            call("flush", {})
        with server(after, volume) as call:
            assert call("aggregate", query)["rows"][0][-2:] == [2*n+1, 1-6*n]
    finally:
        docker("volume", "rm", volume)


if __name__ == "__main__":
    check(*sys.argv[1:])
