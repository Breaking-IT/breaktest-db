"""Sustained native traffic mixing 100- and 1,000-series dictionaries."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import statistics
import tempfile
import time
from bench_run_tags import SIZE, fixture, payload, check_groups
from roundtrip import PRODUCER, RUN, serve


def measure(binary, batches):
    templates, groups = [], {}
    for i in range(16):
        # Four static seconds, four permuted seconds, eight disjoint banks.
        case = "static" if i < 4 else "dynamic"
        plain, starts, samples = fixture(
            case, 555 + i, rotation=i % 4 if i >= 4 else 0, bank=max(0, i - 7)
        )
        templates.append((plain, starts))
        copies = (batches + 15 - i) // 16
        for key, values in samples.items():
            groups.setdefault(key, Counter()).update(
                {v: n * copies for v, n in Counter(values).items()}
            )

    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root) as post, ThreadPoolExecutor(max_workers=1) as pool:
            run = post(
                "/runs/create",
                dict(
                    run_id="demo",
                    source_tokens=[PRODUCER],
                    origin_us=0,
                    tag_rollups=True,
                    tag_rollup_by=["service"],
                ),
            )
            headers = {
                "Content-Type": "application/x-breaktest-binary-v2",
                "X-Incarnation": run["incarnation"],
            }

            def read(seq):
                t = time.perf_counter()
                q = dict(
                    table="requests_by_tag",
                    start_us=(seq - 2) * 1_000_000,
                    end_us=seq * 1_000_000,
                    group_by=["service"],
                )
                r = post(RUN + "/query", q)
                ms = (time.perf_counter() - t) * 1000
                assert r["rollup"] and sum(x[2] for x in r["rows"]) == SIZE * 2
                return ms, post("/status")["memory"]["rss_bytes"]

            checkpoints, reads = [], []
            ingest = 0
            start = time.perf_counter()
            for i in range(batches):
                seq = i + 1
                frame = payload(*templates[i % 16], i)
                headers.update(
                    {"X-Sequence": str(seq), "X-Watermark-Us": str(seq * 1_000_000)}
                )
                t = time.perf_counter()
                post(RUN + "/ingest/batch", frame, PRODUCER, **headers)
                ingest += time.perf_counter() - t
                if i % 100 == 1:
                    reads.append(pool.submit(read, seq))
                if seq % max(1, batches // 4) == 0:
                    t = time.perf_counter()
                    snap = post(RUN + "/checkpoint", dict(compact=True))
                    assert snap["checkpoint_seq"] == [seq]
                    checkpoints.append(round((time.perf_counter() - t) * 1000, 3))
            latency, rss = zip(*(r.result() for r in reads))
            wall = time.perf_counter() - start
            q = dict(
                table="requests_by_tag",
                start_us=0,
                end_us=batches * 1_000_000,
                group_by=["service"],
            )
            check_groups(post(RUN + "/query", q), groups)
            sets = post(RUN + "/query", dict(table="tags"))["tag_sets"]
            post(RUN + "/finish", b"", PRODUCER, **headers)
            post(RUN + "/prepare-finalize")
            post(RUN + "/finalize")
        with serve(binary, root) as reader:
            check_groups(reader(RUN + "/query", q), groups)
        size = sum(p.stat().st_size for p in Path(root).rglob("*") if p.is_file())
        return dict(
            rows=batches * SIZE,
            tag_sets=sets,
            requests_per_s=round(batches * SIZE / ingest),
            wall_per_s=round(batches * SIZE / wall),
            reads=len(latency),
            query_median_ms=round(statistics.median(latency), 3),
            query_p95_ms=round(sorted(latency)[(95 * len(latency) - 1) // 100], 3),
            checkpoint_ms=checkpoints,
            peak_rss_bytes=max(rss),
            rss_quarters_bytes=[rss[int((len(rss) - 1) * i / 4)] for i in range(5)],
            store_bytes=size,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--batches", type=int, default=20000)
    args = parser.parse_args()
    if args.batches < 16 or args.batches % 4:
        parser.error("use a multiple of four batches, at least 16")
    print(json.dumps(measure(args.binary, args.batches)))
