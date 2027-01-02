"""Write a temporary dataset and read it back with the same or another DB binary."""
import argparse
import contextlib
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import struct
import subprocess
import tempfile
import time
import uuid

from restore import restore

ADMIN = secrets.token_hex(24)
PRODUCER = secrets.token_hex(24)
MONITOR = "/monitoring/" + "a" * 24
RUN = "/runs/demo"
NOW = time.time_ns() // 1000


def local_client(port, *, timeout=15):
    def post(path, payload=None, token=ADMIN, **headers):
        if not isinstance(payload, bytes):
            payload = json.dumps(payload or {}).encode()
            headers["Content-Type"] = "application/json"
        headers["Authorization"] = "Bearer " + token
        headers["Connection"] = "close"
        with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)) as conn:
            conn.request("POST", path, payload, headers)
            reply = conn.getresponse()
            body = json.loads(reply.read())
            if reply.status != 200:
                raise RuntimeError((path, reply.status, body))
            return body

    post.port = port
    return post


@contextlib.contextmanager
def serve(binary, root, *, crash=False, timeout=15):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=ADMIN)
    env.pop("BREAKTEST_DB_ROLE", None)
    process = subprocess.Popen([binary, "serve", root, f"127.0.0.1:{port}"], env=env)

    post = local_client(port, timeout=timeout)
    post.pid = process.pid

    try:
        for _ in range(200):
            if process.poll() is not None:
                raise RuntimeError("DB exited before startup")
            try:
                post("/ready")
                break
            except ConnectionRefusedError:
                time.sleep(0.05)
        else:
            raise TimeoutError("DB startup")
        yield post
        if crash:
            # Only the disposable child started above is ever signalled.
            if process.poll() is not None:
                raise RuntimeError("DB exited before crash injection")
            process.kill()
            if process.wait(10) != -signal.SIGKILL:
                raise RuntimeError("DB did not stop by SIGKILL")
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(40)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
    if not crash and process.returncode:
        raise RuntimeError(f"DB exit code {process.returncode}")


def batch(second=0):
    # PostgreSQL binary COPY, two series with a deliberately skewed distribution.
    wire = bytearray(b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\n")
    wire.extend(b"PGCOPY\n\xff\r\n" + bytes(9))

    def integer(value):
        return struct.pack(">i", value)

    for i in range(100):
        name, ms = (b"fast", 10) if i < 90 else (b"slow", 1000)
        cells = [struct.pack(">q", second * 1_000_000 + i + 1), b"demo", b"local", None, name, b"\x01",
                 integer(5), integer(20), b"200", integer(0), integer(1), integer(ms)]
        wire.extend(struct.pack(">h", len(cells)))
        for cell in cells:
            wire.extend(integer(-1) if cell is None else integer(len(cell)) + cell)
    wire.extend(b"\xff\xff\r\n--b--\r\n")
    return subprocess.check_output(["zstd", "--zstd=wlog=18", "-q", "-c"], input=wire)


def populate(post, *, legacy=False):
    config = {"run_id": "demo", "source_tokens": [PRODUCER], "origin_us": 0}
    if legacy:
        config["compact_request_columns"] = False
    post("/runs/create", config)
    hello = post(RUN + "/hello", {}, PRODUCER)
    headers = {"X-Incarnation": hello["incarnation"], "X-Sequence": "1"}
    data = batch()
    for _ in range(2):  # Repeat the same delivery, as after a lost acknowledgment.
        post(RUN + "/ingest/batch", data, PRODUCER, **headers,
             **{"Content-Type": "multipart/mixed; boundary=b", "X-Watermark-Us": "1000000"})
    assert len(raw(post)) == 100
    post(RUN + "/finish", b"", PRODUCER, **headers)
    post(RUN + "/prepare-finalize")
    post(RUN + "/finalize")
    host = [NOW, "local", 12.5, None, 4, None, 8192.0, None, None, None, None, 1000, None, None, None]
    post("/host-metrics/append", {"system_metrics": [host]})
    post(MONITOR + "/initialize")
    synthetic_probe(post)


def synthetic_probe(post):
    run = str(uuid.uuid4())
    scope = f"smdb.{MONITOR.split('/')[-1]}.{run}"
    token = scope + "." + hmac.new(ADMIN.encode(), scope.encode(), hashlib.sha256).hexdigest()
    post(MONITOR + "/start", {"scenario_id": "probe", "scenario_name": "Probe", "node": "local",
                              "run": run, "token": token, "expires": int(time.time()) + 600})
    instant = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    sample = (f"--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n"
              f"{instant},Probe,local,local,Flow,,GET /,true,0,2,200,,0,10,{run}\n\r\n--p--\r\n")
    post("/ingest/batch", sample.encode(), token, **{"Content-Type": "multipart/mixed; boundary=p"})
    post(MONITOR + "/complete", {"scenario_id": "probe", "run": run})
    return run


def raw(post):
    return post(RUN + "/query", {"table": "requests_raw", "start_us": 0,
                                  "end_us": 1000000, "limit": 200})["rows"]


def read(post, candidate, hosts_expected=True):
    assert post(RUN + "/snapshot")["sealed"]
    rows = raw(post)
    assert len(rows) == 100 and sum(r[11] for r in rows) == 10900
    if candidate:
        result = post(RUN + "/query", {"table": "pooled_timings"})
        assert result["requests"]["percentiles"][3] == 1000, result
        assert result["requests"]["avg"] == 109, result
    hosts = post("/host-metrics/query", {"stream": "system_metrics", "start_us": NOW - 1000000,
                                         "end_us": NOW + 1000000, "bucket_us": 1000000})
    if hosts_expected:
        assert hosts["rows"][0][1:3] == ["local", 12.5], hosts
    else:
        assert hosts["rows"] == [], hosts
    runs = post(MONITOR + "/records", {"stream": "sm_runs", "columns": ["run_id", "request_count", "p95_response_time"], "limit": 10})
    assert len(runs["rows"]) == 1, runs
    assert runs["rows"][0]["request_count"] == 1 and runs["rows"][0]["p95_response_time"] == 10, runs
    return rows, hosts["rows"], runs["rows"]


def register_queue(post):
    definition = {"name": "custom.queue", "columns": [
        {"name": "time", "type": "timestamp_us", "role": "time", "nullable": False},
        {"name": "queue", "type": "text", "role": "dimension", "nullable": False},
        {"name": "depth", "type": "int64", "role": "gauge", "nullable": True},
    ]}
    try:
        post("/host-metrics/register", definition, PRODUCER)
    except RuntimeError as err:
        assert err.args[0][1] == 403
    else:
        raise AssertionError("producer registered a schema")
    schema = post("/host-metrics/register", definition)
    handle = {k: schema[k] for k in ("name", "version", "digest")}
    batch = {**handle, "import": "page-1", "rows": [[0, "q", 2], [1, "q", None], [2, "q", 6]]}
    assert post("/host-metrics/custom/append", batch)["accepted"] == 3
    assert post("/host-metrics/custom/append", batch)["already_stored"] == 3
    return handle


def check_queue(post, handle):
    schema, = post("/host-metrics/schemas")["schemas"]
    assert all(schema[k] == value for k, value in handle.items())
    query = {**handle, "start_us": 0, "end_us": 1000000, "bucket_us": 1000000}
    assert post("/host-metrics/custom/query", query)["rows"] == [[0, "q", 4.0]]


def write_dataset(post):
    spec = {"version": 1, "lifecycle": "continuous",
            "settings": {"flush_ms": 60000, "flush_rows": 500, "flush_bytes": 65536},
            "tables": {"events": [["time", "timestamp_us", False], ["active", "boolean", False]]}}
    post("/datasets/plant/create", spec)
    post("/datasets/plant/append", {"table": "events", "rows": [[1, True]]})
    check_dataset(post)


def check_dataset(post):
    reply = post("/datasets/plant/query", {"table": "events", "start_us": 0, "end_us": 2})
    assert reply["rows"] == [[1, True]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    binaries = [args.binary] + ([args.previous] if args.previous else [])
    for writer in binaries:
        with tempfile.TemporaryDirectory() as root:
            with serve(writer, root) as post:
                populate(post, legacy=bool(args.previous) and writer == args.binary)
                queue = register_queue(post) if writer == args.binary else None
                if queue:
                    write_dataset(post)
                expected = read(post, writer == args.binary)
            with tempfile.TemporaryFile() as archive:
                # Older online backups intentionally omit installation telemetry.
                extra = ["--offline-include-host-metrics"] if writer == args.binary else []
                # Standalone releases keep offline backup in the sibling CLI.
                cli = writer.with_name("btdb-cli" + writer.suffix) if writer.stem == "btdb" else writer
                if not cli.is_file():  # older combined btdb executable
                    cli = writer
                subprocess.run([cli, "backup", root, *extra], stdout=archive, check=True)
                for reader in binaries:
                    archive.seek(0)
                    with tempfile.TemporaryDirectory() as staging:
                        restored = Path(staging) / "restored"
                        restore(archive, restored)
                        for directory in (root, restored):
                            with serve(reader, directory) as post:
                                hosts = directory == root or bool(extra)
                                reference = expected if hosts else (expected[0], [], expected[2])
                                assert read(post, reader == args.binary, hosts) == reference
                                if queue and reader == args.binary:
                                    check_queue(post, queue)
                                    check_dataset(post)
                        print(f"{writer} -> {reader} passed (reopen and restore)")


if __name__ == "__main__":
    main()
