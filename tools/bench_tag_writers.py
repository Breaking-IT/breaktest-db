"""Rotated HTTP native v2 writer fan-out, one reader, and source isolation checks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import secrets
import statistics
import tempfile
import threading
import time
from bench_run_tags import SIZE, fixture, payload
from roundtrip import RUN, serve


def trial(binary, workers, frames):
    tokens = [secrets.token_hex(24) for _ in range(workers)]
    with tempfile.TemporaryDirectory() as root, serve(binary, root) as post:
        created = post(
            "/runs/create", dict(run_id="demo", source_tokens=tokens, origin_us=0)
        )
        start_gate = threading.Barrier(workers + 1)

        def write(token):
            headers = {
                "X-Incarnation": created["incarnation"],
                "Content-Type": "application/x-breaktest-binary-v2",
            }
            retries = 0
            start_gate.wait()
            for seq, frame in enumerate(frames, 1):
                headers.update(
                    {"X-Sequence": str(seq), "X-Watermark-Us": str(seq * 1_000_000)}
                )
                for attempt in range(10):
                    try:
                        post(RUN + "/ingest/batch", frame, token, **headers)
                        break
                    except RuntimeError as err:
                        if err.args[0][1] not in (429, 503) or attempt == 9:
                            raise
                        time.sleep(min(0.002 * 2**attempt, 0.1))
                        retries += 1
            return time.perf_counter(), headers, retries

        reads, rss = [], []
        with ThreadPoolExecutor(max_workers=workers) as pool:
            jobs = [pool.submit(write, token) for token in tokens]
            start = time.perf_counter()
            start_gate.wait()
            while not all(job.done() for job in jobs):
                tick = time.perf_counter()
                post(
                    RUN + "/query",
                    dict(
                        table="requests_aggregated_1s",
                        histograms=False,
                        start_us=0,
                        end_us=2_000_000,
                        bucket_us=1_000_000,
                    ),
                )
                reads.append(1000 * (time.perf_counter() - tick))
                rss.append(post("/status")["memory"]["rss_bytes"])
                time.sleep(0.025)
            done = [job.result() for job in jobs]
        elapsed = max(t for t, _, _ in done) - start
        for token, (_, headers, _) in zip(tokens, done):
            post(RUN + "/finish", b"", token, **headers)
        post(RUN + "/prepare-finalize")
        post(RUN + "/finalize")
        per = SIZE * len(frames)
        q = dict(
            table="requests_by_tag",
            start_us=0,
            end_us=len(frames) * 1_000_000,
            group_by=["source", "service"],
        )
        rows = post(RUN + "/query", q)["rows"]
        assert len(rows) == 10 * workers
        counts = [0] * workers
        for row in rows:
            counts[int(row[1])] += row[3]
        assert counts == [per] * workers
        return dict(
            writers=workers,
            rows=per * workers,
            rows_s=round(per * workers / elapsed),
            retries=sum(n for _, _, n in done),
            reads=len(reads),
            peak_rss=max(rss),
            p50_ms=round(statistics.median(reads), 3),
            p95_ms=round(sorted(reads)[math.ceil(0.95 * len(reads)) - 1], 3),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--batches", type=int, default=256)
    parser.add_argument("--writers", type=int, nargs="+", default=[1, 4, 16, 64])
    args = parser.parse_args()
    if args.rounds < 1 or any(
        n < 1 or args.batches < 2 * n or args.batches % n for n in args.writers
    ):
        parser.error(
            "use positive rounds and at least two batches per writer with equal shares"
        )
    templates = [fixture("dynamic", 555 + i, rotation=i)[:2] for i in range(8)]
    frames = [
        payload(*templates[i % 8], i) for i in range(args.batches // min(args.writers))
    ]
    for i in range(args.rounds):
        for j, n in enumerate(args.writers):
            for name in (
                ["baseline", "candidate"]
                if (i + j) % 2 == 0
                else ["candidate", "baseline"]
            ):
                result = trial(getattr(args, name), n, frames[: args.batches // n])
                print(json.dumps(dict(build=name, round=i + 1, **result)), flush=True)


if __name__ == "__main__":
    main()
