"""Interleave platform builds and the native server with concurrent InfluxQL reads.

From the checkout run PYTHONPATH=tools python3 -m tools.ha_influx.benchmark BASE DEFAULT NATIVE
where the arguments are paths to three release btdb binaries.
"""

import argparse
import concurrent.futures
import contextlib
import json
import os
import pathlib
import statistics
import threading
import urllib.parse
from unittest.mock import patch

import bench_run_tags as bench
from roundtrip import serve
from .store import route, PROFILE, Store


@contextlib.contextmanager
def shared(binary, root, counts):
    routes = pathlib.Path(root) / "routes.json"
    routes.write_text(json.dumps(route("ha")))
    env = dict(
        BREAKTEST_DB_INFLUX_ROUTES=str(routes),
        BREAKTEST_DB_INFLUX_BUCKET="ha",
        HA_READ_TOKEN="r" * 48,
        HA_WRITE_TOKEN="w" * 48,
        BREAKTEST_DB_DATASET_READ_TOKEN="r" * 48,
    )
    with patch.dict(os.environ, env), serve(binary, root) as post:
        post("/datasets/ha/create", PROFILE)
        store = Store(f"http://127.0.0.1:{post.port}", "ha")
        start = 1740000000000000000
        store.write(
            (
                "\n".join(
                    f"W,domain=sensor,entity_id=plug value={i} {start+i*1000000000}"
                    for i in range(1000)
                )
            ).encode()
        )
        q = urllib.parse.urlencode(
            dict(db="ha", q="SELECT mean(value) AS value FROM W WHERE entity_id='plug'")
        )
        stop = threading.Event()
        ready = threading.Event()

        def worker():
            n = 0
            while not stop.is_set():
                result = post("/query?" + q, b"", token=env["HA_READ_TOKEN"])
                assert (
                    result["results"][0]["series"][0]["values"][0][1] == 499.5
                ), result
                n += 1
                ready.set()
                stop.wait(0.01)
            return n

        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            f = pool.submit(worker)
            try:
                if not ready.wait(3):
                    f.result(timeout=1)
                yield post
            finally:
                stop.set()
                counts.append(f.result())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = ["baseline", "platform", "native", "mixed"]
    for mode in modes[:3]:
        parser.add_argument(mode, type=pathlib.Path)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    samples = {mode: [] for mode in modes}
    for i in range(args.rounds):
        for mode in modes[i % 4 :] + modes[: i % 4]:
            counts = []

            def run_shared(binary, root):
                return shared(binary, root, counts)

            binary = args.native if mode == "mixed" else getattr(args, mode)
            env = (
                {"BREAKTEST_DB_INFLUX_QUERY_DATASET": "ha"}
                if mode in ("native", "mixed")
                else {}
            )
            with (
                patch.dict(os.environ, env),
                patch.object(bench, "serve", run_shared if mode == "mixed" else serve),
            ):
                result = bench.benchmark(binary.resolve(), "dynamic", 20, 8)
            assert result["p95"] == 97, result
            sample = dict(
                rows_per_s=result["rows_per_s"],
                live_ms=result["live_ms"]["median_ms"],
                sealed_ms=result["sealed_ms"]["median_ms"],
                queries=sum(counts),
            )
            samples[mode].append(sample)
            print(json.dumps({"mode": mode, **sample}), flush=True)
    for mode, data in samples.items():
        print(
            json.dumps(
                {
                    "median": mode,
                    **{k: statistics.median(r[k] for r in data) for k in data[0]},
                }
            )
        )


if __name__ == "__main__":
    main()
