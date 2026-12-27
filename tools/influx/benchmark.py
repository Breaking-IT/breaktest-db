"""Interleaved local release comparison. See docs/influx-compatibility.md."""

import argparse
import contextlib
import json
import os
from pathlib import Path
import statistics
import tempfile
import time
from unittest.mock import patch
from roundtrip import serve

from ..ha_influx import store as ha
from .test_compat import READ, WRITE, server, query, layout, START


@contextlib.contextmanager
def legacy(binary, root, create=True):
    path = Path(root) / "routes.json"
    path.write_text(json.dumps(ha.route("metrics")))
    with (
        patch.dict(
            os.environ,
            BREAKTEST_DB_INFLUX_ROUTES=str(path),
            BREAKTEST_DB_INFLUX_QUERY_DATASET="metrics",
            BREAKTEST_DB_INFLUX_BUCKET="metrics",
            BREAKTEST_DB_DATASET_READ_TOKEN=READ,
            HA_READ_TOKEN=READ,
            HA_WRITE_TOKEN=WRITE,
        ),
        serve(binary, root) as post,
    ):
        if create:
            post("/datasets/metrics/create", ha.PROFILE)
        yield ha.Store(f"http://127.0.0.1:{post.port}", "metrics")


def run(binary, generic, data, n, rounds):
    queries = {
        "mean": "SELECT mean(value) FROM watts",
        "last": "SELECT last(value) FROM watts WHERE entity_id='sensor7'",
        "grouped": "SELECT mean(value) FROM watts GROUP BY entity_id",
        "windows": f"SELECT mean(value) FROM watts WHERE time>={START} AND time<{START+n*1000000} GROUP BY time(1s)",
    }
    with tempfile.TemporaryDirectory() as root:
        ctx = (
            server(binary, root, layout("metrics", ["domain", "entity_id"], ["value"]))
            if generic
            else legacy(binary, root)
        )
        with ctx as db:
            start = time.perf_counter()
            for batch in data:
                db.write(batch)
            result = {"write_points_s": n / (time.perf_counter() - start)}
            for name, q in queries.items():
                samples = []
                for _ in range(rounds + 1):
                    start = time.perf_counter()
                    response = query(db, q)
                    samples.append(1000 * (time.perf_counter() - start))
                    if name == "mean":
                        assert response[0]["values"][0][1] == 49.5
                    elif name == "last":
                        assert response[0]["values"][0][0] == START + (n - 1) * 1000000
                    elif name == "grouped":
                        assert len(response) == 8
                    else:
                        assert len(response[0]["values"]) == n // 1000
                result[name + "_ms"] = statistics.median(samples[1:])
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--points", type=int, default=50000)
    args = parser.parse_args()
    n = args.points
    if n % 1000 or not 1000 <= n <= 90000 or args.rounds < 1:
        parser.error("use 1–90 whole thousands of points and positive rounds")
    data = [
        (
            "\n".join(
                f"watts,domain=sensor,entity_id=sensor{i%8} value={i%100}.0,aux=11i {START+i*1000000}"
                for i in range(j, j + 1000)
            )
        ).encode()
        for j in range(0, n, 1000)
    ]
    with tempfile.TemporaryDirectory() as root:
        with legacy(args.baseline, root) as before:
            before.write(data[0])
            expected = before.points(START, START + n * 1000000)
            assert len(expected) == 1000
        with legacy(args.candidate, root, False) as after:
            assert after.points(START, START + n * 1000000) == expected
            assert (
                query(after, "SELECT mean(value) FROM watts")[0]["values"][0][1] == 49.5
            )
    modes = ["baseline", "candidate", "generic"]
    samples = {mode: [] for mode in modes}
    for i in range(args.rounds):
        for mode in modes[i % 3 :] + modes[: i % 3]:
            result = run(
                args.baseline if mode == "baseline" else args.candidate,
                mode == "generic",
                data,
                n,
                5,
            )
            samples[mode].append(result)
            print(json.dumps({"mode": mode, **result}), flush=True)
    for mode, results in samples.items():
        print(
            json.dumps(
                {
                    "median": mode,
                    **{
                        key: statistics.median(r[key] for r in results)
                        for key in results[0]
                    },
                }
            )
        )


if __name__ == "__main__":
    main()
