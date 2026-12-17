"""Interleave real HTTP service builds under parallel millisecond COPY producers and live queries."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import tempfile
from time import perf_counter as clock
from roundtrip import serve


def measure(binary, profile, batches, workers):
    tokens = [secrets.token_hex(24) for _ in range(workers)]
    prefix = "/runs/example"
    with tempfile.TemporaryDirectory() as root, serve(binary, root) as post:
        created = post(
            "/profiles/create",
            dict(run_id="example", source_tokens=tokens, origin_us=0, profile=profile),
        )

        def produce(token):
            for i, batch in enumerate(batches, 1):
                headers = {
                    "X-Incarnation": created["incarnation"],
                    "X-Sequence": str(i),
                }
                post(
                    prefix + "/ingest/batch",
                    batch,
                    token,
                    **headers,
                    **{
                        "Content-Type": "multipart/mixed; boundary=b",
                        "X-Watermark-Us": str(i * 1000000),
                    },
                )
            return clock(), headers

        live = []
        with ThreadPoolExecutor(max_workers=workers) as pool:
            start = clock()
            pending = [pool.submit(produce, token) for token in tokens]
            while not all(job.done() for job in pending):
                then = clock()
                rows = post(
                    prefix + "/query",
                    dict(table="requests_aggregated_1s", start_us=0, end_us=2000000),
                )["rows"]
                if rows:
                    live.append(clock() - then)
            done = [job.result() for job in pending]
        elapsed = max(t for t, _ in done) - start
        assert live, "no live observations"
        rss = post("/status")["memory"]["rss_bytes"]
        scopes = post("/profile")["scopes"]
        cpu = sum(
            scopes[name]["thread_cpu_seconds"]
            for name in ("full_decode", "full_ingest")
        )
        for token, (_, headers) in zip(tokens, done):
            post(prefix + "/finish", b"", token, **headers)
        post(prefix + "/finalize")
        count = len(batches) * 1500 * workers
        assert (
            post(prefix + "/query", dict(table="summary_bounds"))["total_requests"]
            == count
        )
        query = dict(table="requests_aggregated_1s", start_us=0, end_us=2000000)
        then = clock()
        result = post(prefix + "/query", query)["rows"]
        sealed_ms = (clock() - then) * 1000
        assert result
        (marker,) = Path(root).rglob("bundle.json")
        size = marker.stat().st_size + sum(
            f["bytes"] for f in json.loads(marker.read_text())["files"]
        )
        return dict(
            rows_s=count / elapsed,
            live_p95_ms=sorted(live)[math.ceil(0.95 * len(live)) - 1] * 1000,
            live_queries=len(live),
            sealed_ms=sealed_ms,
            live_mib=rss / 2**20,
            cpu_ms=cpu * 1000,
            bundle_bytes=size,
            digest=hashlib.sha256(json.dumps(result).encode()).hexdigest(),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("profile", type=Path)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--seconds", type=int, default=100, help="simulated seconds per producer"
    )
    parser.add_argument("--pairs", type=int, default=6)
    a = parser.parse_args()
    if min(a.workers, a.seconds, a.pairs) <= 0:
        parser.error("positive counts required")
    os.environ["BT_STORAGE_PROFILE"] = "1"
    os.environ.pop("BT_STORAGE_PROFILE_LEGACY_BUDGETS", None)
    with tempfile.TemporaryDirectory() as fixture:
        subprocess.run(
            [a.candidate / "embedded"],
            check=True,
            env=dict(
                os.environ,
                BT_EXPORT_FIXTURE=fixture,
                BT_FIXTURE_MS="1",
                BT_FIXTURE_BATCH_MS="1000",
                BT_FIXTURE_SECONDS=str(a.seconds),
            ),
        )
        batches = [(Path(fixture) / str(i)).read_bytes() for i in range(a.seconds)]
    profile = json.loads(a.profile.read_text())
    samples = {"before": [], "after": []}
    for i in range(a.pairs):
        for name, folder in [("before", a.baseline), ("after", a.candidate)][
            :: 1 if i % 2 == 0 else -1
        ]:
            row = measure(folder / "server", profile, batches, a.workers)
            if samples["before"] and row["digest"] != samples["before"][0]["digest"]:
                raise SystemExit("sealed aggregate result differs")
            samples[name].append(row)
    medians = {
        k: {
            field: statistics.median(s[field] for s in rows)
            for field in rows[0]
            if field != "digest"
        }
        for k, rows in samples.items()
    }
    print(json.dumps(dict(medians=medians, samples=samples), indent=2))


if __name__ == "__main__":
    main()
