"""Compare continuous flush latency and file contents at fixed block boundaries."""

import argparse
import hashlib
import json
import os
from pathlib import Path
from statistics import median
import tempfile
from time import perf_counter
from unittest.mock import patch

from grouped_rollup_bench import PREFIX, PROFILE, sample
from roundtrip import serve


def measure(binary, root, workers):
    flushes = []
    with patch.dict(os.environ, BREAKTEST_DB_CONTINUOUS_WORKERS=str(workers)):
        with serve(binary, root) as post:
            post(PREFIX + "create", PROFILE)
            for hour in range(12):
                for start in range(0, 36000, 4000):
                    rows = [sample(hour, i) for i in range(start, start + 4000)]
                    post(PREFIX + "append", {"table": "requests", "rows": rows})
                start = perf_counter()
                post(PREFIX + "flush")
                flushes.append((perf_counter() - start) * 1000)
    store = root / ".datasets" / "dataset-checks"
    files = {
        str(path.relative_to(store)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in store.rglob("*")
        if path.is_file()
    }
    if "catalog.bt" not in files or len(files) < 3:
        raise RuntimeError("Missing calendar storage")
    return median(flushes[1:]), files


def benchmark(binary, workers, pairs):
    timings = {1: [], workers: []}
    reference = None
    for i in range(pairs):
        for count in (1, workers)[:: (-1) ** i]:
            with tempfile.TemporaryDirectory() as root:
                elapsed, files = measure(binary, Path(root), count)
            if reference is not None and files != reference:
                raise RuntimeError("Continuous dataset bytes differ between runs")
            reference = files
            timings[count].append(elapsed)
    return {
        "requested_workers": workers,
        "pairs": pairs,
        "serial_flush_ms": median(timings[1]),
        "parallel_flush_ms": median(timings[workers]),
        "file_sha256": reference,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--workers", type=int, default=3, choices=range(2, 9))
    parser.add_argument("--pairs", type=int, default=3)
    options = parser.parse_args()
    if options.pairs < 1:
        parser.error("--pairs must be positive")
    print(
        json.dumps(benchmark(options.binary, options.workers, options.pairs), indent=2)
    )
