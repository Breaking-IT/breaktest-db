"""Reproducible local, single-producer native requests benchmark.

Example from the DB checkout:
python3 tools/bench_run_tags.py target/release/breaktest-db --baseline ../breaktest-db-tags-base/target/release/breaktest-db --seconds 20

Each second contains 50k requests. Fixtures are prepared outside the ingestion
timer. Measurements include local HTTP and DB service overhead. Each case uses
a disposable directory. No external servers are contacted.
"""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import random
import resource
import statistics
import struct
import tempfile
import time

from roundtrip import PRODUCER, RUN, serve

SIZE = 50_000


def text(s):
    data = s.encode()
    return struct.pack("<I", len(data)) + data


def fixture(case, seed, rotation=0, bank=0):
    """Same timings, sampler IDs and payloads across all cases, with random interleaving."""
    tagged = case in ("static", "dynamic", "rollups")
    n = 1000 if case in ("dynamic", "rollups") else 100
    plain = bytearray(struct.pack("<4sIII", b"BTI2" if tagged else b"BTI1", n, SIZE, 0))
    sets = bytearray(struct.pack("<II", n, 0))
    sets.extend(struct.pack(f"<{n}I", *range(1, n + 1)))
    for i in range(n):
        plain.extend(text("demo") + text("local") + text(f"api{i%10}") + text(f"step{i%100}"))
        plain.extend(b"\x01" + text("200"))
        pairs = {"cohort": str((i//100 + rotation) % 10 + 10*bank), "device": ["mobile", "desktop"][i%2],
                 "env": "stage", "service": f"api{i%10}", "step": f"step{i%100}"}
        sets.append(len(pairs))
        for k, v in sorted(pairs.items()):
            sets.extend(text(k) + text(v))

    starts = []
    rng = random.Random(seed)
    groups = {}
    for start in range(0, SIZE, 512):
        count = min(512, SIZE-start)
        ids = [rng.randrange(1000) % n for _ in range(count)]
        elapsed = [rng.randrange(25, 100) + (1000 if rng.randrange(50) == 0 else 0)
                   for _ in range(count)]
        for idx, ms in zip(ids, elapsed):
            groups.setdefault(f"api{idx%10}", []).append(ms)
        starts.append((len(plain), start * 20))
        plain.extend(struct.pack(f"<{count}q", start*20, *([20]*(count-1))))
        for values in (ids, [rng.randrange(100, 500) for _ in ids], [rng.randrange(500, 8192) for _ in ids],
                       [0]*count, [v//2 for v in elapsed], elapsed):
            plain.extend(struct.pack(f"<{count}I", *values))
    if tagged:
        plain.extend(sets)
    return plain, starts, groups


def payload(plain, starts, sec):
    for pos, offset in starts:
        struct.pack_into("<q", plain, pos, sec * 1_000_000 + offset)
    return bytes(plain) + hashlib.sha256(plain).digest()


def measure(post, query, repeats):
    times = []
    for _ in range(repeats+1):
        start = time.perf_counter()
        response = post(RUN + "/query", query)
        times.append((time.perf_counter()-start)*1000)
    return response, dict(first_ms=round(times[0], 3),
                          median_ms=round(statistics.median(times[1:]), 3),
                          max_ms=round(max(times[1:]), 3))


def check_groups(data, groups):
    rows = {r[1]: r for r in data["rows"]}
    assert len(rows) == len(data["rows"]) == len(groups), data
    for name, histogram in groups.items():
        row = rows[name]
        count = sum(histogram.values())
        assert row[2:4] == [count, 0], row
        assert abs(row[4]-sum(k*v for k,v in histogram.items())/count) < 0.001, row

        def at(index):
            for value, n in sorted(histogram.items()):
                if index < n:
                    return value
                index -= n
            raise AssertionError("out-of-range quantile rank")

        for p, got in [(95, row[5]), (99, row[6])]:
            rank = (count-1) * (p/100)
            lo = at(math.floor(rank))
            hi = at(math.ceil(rank))
            expect = lo + (hi-lo) * (rank-math.floor(rank))
            assert math.isclose(got, expect), (name, p, got, expect)


def benchmark(binary, case, seconds, repeats, rotate=False, compact=False):
    # Vary samples across blocks while keeping the generator and oracle bounded
    # at 16s even for long benchmarks.
    templates = []
    groups = {}
    for i in range(min(seconds, 16)):
        plain, starts, samples = fixture(case, 555+i, i if rotate else 0)
        templates.append((plain, starts))
        copies = 1 + (seconds-i-1)//16
        for key, values in samples.items():
            groups.setdefault(key, Counter()).update({v: n*copies for v,n in Counter(values).items()})
    tagged = case in ("static", "dynamic", "rollups")
    result = dict(case=case, requests=seconds*SIZE, wire_bytes_per_batch=len(plain)+32)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root) as post:
            config = {"run_id": "demo", "source_tokens": [PRODUCER], "origin_us": 0}
            if compact and case != "baseline":
                config.update(compact_request_columns=True)
                result.update(compact=True)
            if case == "rollups":
                config.update(tag_rollups=True, tag_rollup_by=["service"])
            post("/runs/create", config)
            hello = post(RUN + "/hello", {}, PRODUCER)
            assert hello["native_v2" if tagged else "native_v1_plain"], hello
            took = 0
            for sec in range(seconds):
                headers = {"X-Incarnation": hello["incarnation"], "X-Sequence": str(sec+1)}
                opts = {"Content-Type": f"application/x-breaktest-binary-v{2 if tagged else 1}",
                        "X-Watermark-Us": str((sec+1)*1_000_000)}
                frame = payload(*templates[sec % len(templates)], sec)
                start = time.perf_counter()
                post(RUN + "/ingest/batch", frame, PRODUCER, **headers, **opts)
                took += time.perf_counter()-start
            result.update(ingest_s=round(took, 5), rows_per_s=round(SIZE*seconds/took))
            window = dict(start_us=0, end_us=seconds*1_000_000)
            summary = dict(table="requests_aggregated_1s", histograms=False,
                           bucket_us=1_000_000, start_us=0, end_us=min(seconds,60)*1_000_000)
            _, result["live_ms"] = measure(post, summary, repeats)
            tag_query = dict(table="requests_by_tag", group_by=["service"], **window)
            if tagged:
                answer, result["tag_live_ms"] = measure(post, tag_query, repeats)
                check_groups(answer, groups)
            start = time.perf_counter()
            post(RUN + "/finish", b"", PRODUCER, **headers)
            post(RUN + "/prepare-finalize")
            post(RUN + "/finalize")
            result["seal_ms"] = round((time.perf_counter()-start)*1000, 3)
            assert post(RUN + "/query", {"table": "summary_bounds"})["total_requests"] == seconds*SIZE
            _, result["sealed_ms"] = measure(post, summary, repeats)
            pooled, result["pooled_ms"] = measure(post, {"table": "pooled_timings"}, repeats)
            result["p95"] = pooled["requests"]["percentiles"][3]
            if tagged:
                answer, result["tag_sealed_ms"] = measure(post, tag_query, repeats)
                check_groups(answer, groups)
                answer, result["tag_filtered_ms"] = measure(
                    post, dict(tag_query, tag_filters={"service": "api0"}), repeats)
                check_groups(answer, {"api0": groups["api0"]})
        result["store_bytes"] = sum(f.stat().st_size for f in Path(root).rglob("*") if f.is_file())
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    result["server_cpu_s"] = round(after.ru_utime+after.ru_stime-usage.ru_utime-usage.ru_stime, 3)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--baseline-last", action="store_true")
    parser.add_argument("--cases", nargs="+", choices=["untagged", "static", "dynamic", "rollups"],
                        default=["untagged", "static", "dynamic"])
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--rotate", action="store_true", help="permute cohort IDs across batches")
    parser.add_argument("--compact", action="store_true", help="enable compact request columns on candidate")
    args = parser.parse_args()
    if min(args.seconds, args.repeats) < 1:
        parser.error("seconds and repeats must be positive")
    cases = ([("baseline", args.baseline)] if args.baseline else []) + [
        (case, args.binary) for case in args.cases]
    if args.baseline and args.baseline_last:
        cases.append(cases.pop(0))
    for case, binary in cases:
        print(json.dumps(benchmark(binary, case, args.seconds, args.repeats, args.rotate, args.compact)), flush=True)


if __name__ == "__main__":
    main()
