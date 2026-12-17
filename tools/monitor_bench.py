"""Interleave fresh service processes with identical host and custom measurements."""
import argparse
import hashlib
import json
from pathlib import Path
import resource
import statistics
import subprocess
import sys
import tempfile
import time

from roundtrip import serve

START = 20000 * 86_400_000_000
BATCHES, SECONDS, HOSTS = 12, 60, 64
FIELDS = [
    ("time", "timestamp_us"), ("instance_id", "text"), ("cpu_percent", "float64"),
    ("load_1m", "float64"), ("cpu_count", "int32"), ("memory_free_mb", "float64"),
    ("memory_total_mb", "float64"), ("memory_free_percent", "float64"),
    ("bytes_in_per_sec", "float64"), ("bytes_out_per_sec", "float64"),
    ("interfaces_count", "int32"), ("disk_free_bytes", "int64"),
    ("disk_total_bytes", "int64"), ("disk_used_bytes", "int64"),
    ("disk_free_percent", "float64"),
]
SCHEMA = {"name": "custom.hosts", "columns": [
    {"name": name, "type": kind, "role": "time" if i == 0 else "dimension" if i == 1 else "gauge",
     "nullable": i > 1} for i, (name, kind) in enumerate(FIELDS)
]}


def batch(index):
    rows = []
    for second in range(index * SECONDS, (index + 1) * SECONDS):
        for host in range(HOSTS):
            n = (second * 997 + host * 131) % 8192
            rows.append([START + second * 1000000, f"node-{host}", n % 100, n / 1024, 8,
                         n, 8192, n * 100 / 8192, n * 4096, None if n % 7 == 0 else n * 99,
                         2, 10**12 - n, 10**12, n, 99.9])
    return rows


def sample(binary, root, custom):
    elapsed = 0
    with serve(binary, root) as post:
        idle = post("/status")["memory"]["rss_bytes"]
        prefix = "/host-metrics"
        selector = {"stream": "system_metrics"}
        if custom:
            schema = post(prefix + "/register", SCHEMA)
            selector = {k: schema[k] for k in ("name", "version", "digest")}
            prefix += "/custom"
        # Exclude fixture generation and client serialization from the timed path.
        for i in range(BATCHES):
            rows = batch(i)
            data = {**selector, "rows": rows} if custom else {"system_metrics": rows}
            wire = json.dumps(data, separators=(",", ":")).encode()
            start = time.perf_counter()
            result = post(prefix + "/append", wire, **{"Content-Type": "application/json"})
            elapsed += time.perf_counter() - start
            assert result["accepted"] == len(rows)
        rss = post("/status")["memory"]["rss_bytes"]
        start = time.perf_counter()
        reply = post(prefix + "/query", {**selector, "start_us": START,
                     "end_us": START + BATCHES * SECONDS * 1000000, "bucket_us": SECONDS * 1000000})
        query_ms = (time.perf_counter() - start) * 1000
        assert len(reply["rows"]) == BATCHES * HOSTS
        assert reply["columns"] == [name for name, _ in FIELDS]
    # The DB is this worker's only child. ru_maxrss is bytes on macOS, KiB on Linux.
    peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    peak *= 1 if sys.platform == "darwin" else 1024
    files = [p for p in (root / ".host-metrics").rglob("*") if p.is_file()]
    blocks = sorted(hashlib.sha256(p.read_bytes()).digest() for p in files if p.suffix == ".breaktest-db")
    assert blocks and idle and rss and peak
    count = BATCHES * SECONDS * HOSTS
    return dict(rows_s=count / elapsed, idle_rss=idle, after_append_rss=rss, peak_rss=peak,
                query_ms=query_ms, bytes_per_row=sum(p.stat().st_size for p in files) / count,
                payload=hashlib.sha256(b"".join(blocks)).hexdigest(),
                result=hashlib.sha256(json.dumps(reply, sort_keys=True).encode()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path, nargs="?")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--worker", choices=["host", "custom"], help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        with tempfile.TemporaryDirectory() as folder:
            print(json.dumps(sample(args.baseline.resolve(), Path(folder), args.worker == "custom")))
        return
    cases = {"baseline": args.baseline}
    if args.candidate:
        cases.update(host=args.candidate, custom=args.candidate)
    results = {name: [] for name in cases}
    if args.rounds < 1:
        parser.error("positive round count required")
    for i in range(args.rounds):
        names = list(cases)
        offset = i % len(names)
        for name in names[offset:] + names[:offset]:
            mode = "custom" if name == "custom" else "host"
            cmd = [sys.executable, __file__, cases[name], "--worker", mode]
            results[name].append(json.loads(subprocess.check_output(cmd)))
    for field in ("payload", "result"):
        if len({row[field] for group in results.values() for row in group}) != 1:
            raise SystemExit(f"{field} mismatch: {results}")
    summary = {k: {field: statistics.median(row[field] for row in group)
                   for field in group[0] if field not in ("payload", "result")}
               for k, group in results.items()}
    print(json.dumps(dict(medians=summary, samples=results), indent=2))


if __name__ == "__main__":
    main()
