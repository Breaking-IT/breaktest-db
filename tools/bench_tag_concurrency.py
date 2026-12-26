"""Interleave baseline and candidate runs with one live dashboard reader.

Use Python 3 on macOS/Linux. Measure POST time independently from wall time
(includes generating receipts and waiting for background reads). Sample RSS
using ps on the local, disposable child server.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import statistics
import subprocess
import tempfile
import time

from bench_run_tags import SIZE, fixture, payload
from roundtrip import PRODUCER, RUN, serve


def run(binary, case, templates, seconds, compact=False):
    tagged = case in ("static", "dynamic", "rollups")
    with tempfile.TemporaryDirectory() as root, serve(binary, root) as post:
        config = dict(run_id="demo", source_tokens=[PRODUCER], origin_us=0)
        if compact:
            config.update(compact_request_columns=True)
        if case == "rollups":
            config.update(tag_rollups=True, tag_rollup_by=["service"])
        post("/runs/create", config)
        hello = post(RUN + "/hello", {}, PRODUCER)
        headers = {"X-Incarnation": hello["incarnation"],
                   "Content-Type": f"application/x-breaktest-binary-v{2 if tagged else 1}"}

        def read(end):
            # A common live query across versions, plus an exact tagged read.
            window = dict(start_us=(end-2)*1_000_000, end_us=end*1_000_000)
            start = time.perf_counter()
            answer = post(RUN + "/query", dict(table="requests_aggregated_1s",
                          histograms=False, bucket_us=1_000_000, **window))
            elapsed = time.perf_counter()-start
            assert sum(r[3] for r in answer["rows"]) == SIZE*2
            if tagged:
                answer = post(RUN + "/query", dict(table="requests_by_tag", group_by=["service"], **window))
                assert len(answer["rows"]) == 10 and sum(r[2] for r in answer["rows"]) == SIZE*2
            rss = subprocess.check_output(["ps", "-o", "rss=", "-p", str(post.pid)])
            return elapsed*1000, int(rss)

        pending = []
        took = 0
        wall = time.perf_counter()
        with ThreadPoolExecutor(max_workers=1) as pool:
            for sec in range(seconds):
                headers.update({"X-Sequence": str(sec+1), "X-Watermark-Us": str((sec+1)*1_000_000)})
                frame = payload(*templates[sec % len(templates)], sec)
                start = time.perf_counter()
                post(RUN + "/ingest/batch", frame, PRODUCER, **headers)
                took += time.perf_counter()-start
                if sec % 10 == 1:
                    pending.append(pool.submit(read, sec+1))
        wall = time.perf_counter()-wall
        reads, rss = zip(*(task.result() for task in pending))
        return dict(case=case, requests=SIZE*seconds, rows_per_s=round(SIZE*seconds/took),
                    wall_rows_per_s=round(SIZE*seconds/wall), reads=len(reads),
                    live_ms=round(statistics.median(reads), 3), sampled_max_rss_kib=max(rss))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=200)
    args = parser.parse_args()
    if args.rounds < 1 or args.seconds < 2:
        parser.error("need at least one round and two seconds")
    cases = ["baseline", "untagged", "static", "dynamic", "rollups"]
    templates = {case: [fixture(case, 555+i)[:2] for i in range(8)]
                 for case in ("untagged", "static", "dynamic")}
    templates.update(baseline=templates["untagged"], rollups=templates["dynamic"])
    for i in range(args.rounds):
        for case in cases:
            binary = args.baseline if case == "baseline" else args.candidate
            print(json.dumps(dict(round=i+1, **run(binary, case, templates[case], args.seconds))), flush=True)
        cases = cases[1:] + cases[:1]


if __name__ == "__main__":
    main()
