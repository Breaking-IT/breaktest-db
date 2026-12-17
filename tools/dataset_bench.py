"""Measure generic dataset storage and end-to-end flush/read times with a repeatable IoT workload."""

import argparse
import hashlib
import json
from pathlib import Path
import statistics
import tempfile
from time import perf_counter as clock

from roundtrip import serve


def trial(binary, rows):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with serve(binary, root) as post:
            prefix = "/datasets/house/"
            post(
                prefix + "create",
                dict(
                    version=1,
                    lifecycle="continuous",
                    settings=dict(
                        flush_ms=60000, flush_rows=100000, flush_bytes=64 << 20
                    ),
                    tables=dict(
                        states=[
                            ["time", "timestamp_us", False],
                            ["state", "text", True],
                            ["room", "text", False],
                            ["event", "text", False],
                        ]
                    ),
                ),
            )
            start = clock()
            post(prefix + "append", dict(table="states", rows=rows))
            accepted = clock()
            post(prefix + "flush")
            flushed = clock()
            data = post(
                prefix + "query", dict(table="states", start_us=0, end_us=len(rows))
            )
            end = clock()
            assert data["rows"] == rows
            size = sum(f.stat().st_size for f in root.rglob("*.breaktest-db"))
            assert size > 0
            files = [p for p in (root / ".datasets").rglob("*") if p.is_file()]
            index_bytes = sum(
                p.stat().st_size for p in files if p.suffix != ".breaktest-db"
            )
            # Compare the same block payloads across legacy and container layouts.
            # Keep all headers in both segment and total dataset accounting.
            headers = 0
            for path in files:
                if path.suffix == ".breaktest-db":
                    with path.open("rb") as f:
                        if f.read(8) == b"BTCONT01":
                            headers += 40
            return dict(
                segment_bytes=size,
                block_bytes=size - headers,
                dataset_bytes=size + index_bytes,
                files=len(files),
                append_ms=1000 * (accepted - start),
                flush_ms=1000 * (flushed - accepted),
                query_ms=1000 * (end - flushed),
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    rows = [
        [
            i,
            [None, "idle", "heating", "cooling"][(i // 113) % 4],
            f"room-{(i*37%251)%12}",
            hashlib.sha256(str(i).encode()).hexdigest()[:32],
        ]
        for i in range(8192)
    ]
    if args.rounds < 1:
        parser.error("rounds must be positive")
    binaries = [args.binary] + ([args.candidate] if args.candidate else [])
    trials = {path: [] for path in binaries}
    for i in range(args.rounds):
        for path in binaries[:: 1 if i % 2 == 0 else -1]:
            trials[path].append(trial(path, rows))
    for path, samples in trials.items():
        print(
            path,
            json.dumps(
                {k: statistics.median(t[k] for t in samples) for k in samples[0]}
            ),
        )
    if args.candidate and max(t["block_bytes"] for t in trials[args.candidate]) > min(
        t["block_bytes"] for t in trials[args.binary]
    ):
        raise SystemExit("compressed blocks grew")
