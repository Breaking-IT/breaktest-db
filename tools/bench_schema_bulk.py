"""Reproducible monthly backfill and schema evolution microbenchmark."""
import argparse
import gzip
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
from time import perf_counter, sleep

from roundtrip import ADMIN, local_client, serve

ROUTE = "/datasets/demo/"
PROFILE = dict(version=1, lifecycle="continuous",
               settings=dict(partition="month", flush_ms=60000, flush_rows=1000000,
                             flush_bytes=64 << 20),
               tables=dict(states=[["time", "timestamp_ms", False], ["watts", "int64", False]]))
ADDITIONS = {"add_columns": {"states": [[key, "float64", True] for key in
             ("brightness", "temperature", "wind_speed", "wind_gust_speed")]},
             "add_tables": {"topology_summary": [["time", "timestamp_ms", False],
                                                   ["total", "int64", False]]}}


def check(post, rows):
    q = dict(table="states", start=0, end=rows, interval=rows,
             aggregates=[["count", "*"], ["sum", "watts"]])
    assert post(ROUTE + "aggregate", q)["rows"] == [[0, rows, rows * (rows - 1) // 2]]
    return post(ROUTE + "status", {"maintenance_plan": True})


def frames(rows, batch):
    for start in range(0, rows, batch):
        n = min(batch, rows - start)
        values = range(start, start + n)
        body = json.dumps(dict(table="states", rows=[[i, i] for i in values]),
                          separators=(",", ":")).encode()
        binary = (b"BTC\x01\x06states" + struct.pack("<Iq", n, start)
                  + struct.pack("<q", 1) * (n - 1) + struct.pack(f">{n}q", *values))
        yield body, gzip.compress(body, compresslevel=1), struct.pack("<I", len(binary)) + binary


def repack(binary, root, rows, after):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = root / "benchmark.toml"
    config.write_text(f'[server]\ndata_dir = "{root}"\nlisten = "127.0.0.1:{port}"\n'
                      f'[databases.demo]\nauto_compact_after = {after}\n')
    process = subprocess.Popen([binary, "serve", "--config", config],
                               env=dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=ADMIN))
    try:
        post = local_client(port)
        start = perf_counter()
        while perf_counter() - start < 120 and process.poll() is None:
            try:
                status = post(ROUTE + "status", {"maintenance_plan": True})
                if status["maintenance_plan"]["period_publications"]["197001"] == 1:
                    check(post, rows)
                    return dict(compacted_bytes=status["container_bytes"],
                                compact_elapsed_ms=round((perf_counter() - start) * 1000, 2))
            except ConnectionRefusedError:
                pass
            sleep(.025)
        raise RuntimeError("no smaller replacement published")
    finally:
        process.terminate()
        process.wait(timeout=30)


def trial(args, batches, mode):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with serve(args.binary, root) as post:
            post(ROUTE + "create", PROFILE)
            if mode != "bulk":
                headers = {"Content-Encoding": "gzip"} if mode == "gzip" else {}
                start = perf_counter()
                for batch in batches:
                    post(ROUTE + "append", batch, **headers)
                    if mode == "fragmented":
                        post(ROUTE + "flush")
                post(ROUTE + "flush")
                elapsed = perf_counter() - start
        if mode == "bulk":
            stream = b"".join(batches) + bytes(4)
            start = perf_counter()
            result = subprocess.run([args.binary, "bulk-import", root, "demo", "197001"],
                                    input=stream, stdout=subprocess.PIPE, check=True)
            elapsed = perf_counter() - start
            assert json.loads(result.stdout)["accepted"] == args.rows
        with serve(args.binary, root) as post:
            status = check(post, args.rows)
            if mode in ("bulk", "fragmented"):
                assert status["generations"] == (1 if mode == "bulk" else len(batches))
            files = list((root / ".datasets/dataset-demo").glob("*.breaktest-db"))
            before = [f.stat().st_mtime_ns for f in files]
            start = perf_counter()
            post(ROUTE + "alter", ADDITIONS)
            alter = perf_counter() - start
            assert files and before == [f.stat().st_mtime_ns for f in files]
            check(post, args.rows)
            assert post(ROUTE + "query", dict(table="states", start=0, end=1))["rows"] == [
                [0, 0, None, None, None, None]]
        result = dict(mode=mode, rows=args.rows, batch=args.batch, rows_per_s=round(args.rows / elapsed),
                      input_bytes=sum(map(len, batches)) + (4 if mode == "bulk" else 0),
                      commits=status["generations"], container_bytes=status["container_bytes"],
                      alter_ms=round(alter * 1000, 2))
        if mode == "fragmented" and len(batches) > 2 and args.batch < 8192:
            result.update(repack(args.binary, root, args.rows, 2))
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/release/breaktest-db")
    parser.add_argument("--rows", type=int, default=262144)
    parser.add_argument("--batch", type=int, default=1024)
    args = parser.parse_args()
    if not 1 <= args.batch <= 65536 or not 1 <= args.rows <= 2678400000:
        parser.error("use 1–65536 rows per batch within January 1970")
    for mode, batches in zip(("json", "gzip", "bulk"), zip(*frames(args.rows, args.batch))):
        if mode == "json":
            trial(args, batches, "fragmented")
        trial(args, batches, mode)
