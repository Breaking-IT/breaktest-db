"""Exercise four independent load-generator processes against disposable services.

Requires zstd. The fixtures use distinct locations, numbered request completions
and a separate producer token per process. No external endpoint is accepted.
"""

import argparse
import hashlib
import json
import multiprocessing
from pathlib import Path
import secrets
import struct
import subprocess
import tempfile
from time import perf_counter as clock

from roundtrip import local_client, serve
from sustained_run_bench import p95, RUN, ROWS

WORKERS = 4


def copy_stream(name):
    return bytearray(
        f"--b\r\nX-Table: public.{name}\r\nX-Format: binary\r\n\r\n".encode()
        + b"PGCOPY\n\xff\r\n"
        + bytes(9)
    )


def add(stream, cells):
    stream.extend(struct.pack(">h", len(cells)))
    for cell in cells:
        stream.extend(struct.pack(">i", len(cell)))
        stream.extend(cell)


def fixture(worker, second, errors):
    requests = copy_stream("requests_raw")
    details = copy_stream("requests_error")
    location = f"site-{worker}".encode()
    node = f"generator-{worker}".encode()
    for i in range(ROWS):
        seq = (second * WORKERS + worker) * ROWS + i
        timestamp = struct.pack(">q", second * 1_000_000 + (i * 1000 // ROWS) * 1000)
        sampler = f"route-{worker}-{i%(16 if errors else 512)}".encode()
        failed = errors and (i + second) % 4 == 0
        code = b"503" if failed else b"200"
        ms = struct.pack(">i", seq % 250 + 1)
        add(
            requests,
            [
                timestamp,
                b"example",
                location,
                b"visit",
                sampler,
                bytes([not failed]),
                struct.pack(">i", 128),
                struct.pack(">i", 2048),
                code,
                bytes(4),
                ms,
                ms,
            ],
        )
        if failed:
            add(
                details,
                [
                    timestamp,
                    b"example",
                    location,
                    node,
                    b"visit",
                    sampler,
                    code,
                    ms,
                    bytes(4),
                    b"https://example.invalid/path",
                    b"[]",
                    b"Service unavailable",
                    b"Accept: application/json",
                    b"Content-Type: application/json",
                    json.dumps(
                        {"message": "temporarily unavailable", "id": seq}
                    ).encode(),
                    (seq + 1).to_bytes(16, "big"),
                ],
            )
    end = b"\xff\xff\r\n"
    body = requests + end + (details + end if errors else b"") + b"--b--\r\n"
    return subprocess.check_output(
        ["zstd", "-q", "-1", "--zstd=wlog=18", "-c"], input=body
    )


def produce(port, token, incarnation, batches, start, pipe):
    post = local_client(port)
    start.wait(timeout=45)
    begin = clock()
    for i, batch in enumerate(batches, 1):
        ack = post(
            RUN + "/ingest/batch",
            batch,
            token,
            **{
                "X-Incarnation": incarnation,
                "X-Sequence": str(i),
                "X-Watermark-Us": str(i * 1_000_000),
                "Content-Type": "multipart/mixed; boundary=b",
            },
        )
        assert ack["accepted"] == i and not ack["duplicate"]
    pipe.send((begin, clock()))


def measure(binary, profile, batches, errors):
    ctx = multiprocessing.get_context("spawn")
    tokens = [secrets.token_hex(24) for _ in batches]
    seconds = len(batches[0])
    count = seconds * ROWS * len(tokens)
    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root) as post:
            inc = post(
                "/profiles/create",
                dict(
                    run_id="example", profile=profile, origin_us=0, source_tokens=tokens
                ),
            )["incarnation"]
            start = ctx.Barrier(len(tokens) + 1)
            jobs = []
            chart = dict(table="requests_aggregated_1s", start_us=0, end_us=1_000_000)
            try:
                for token, payload in zip(tokens, batches):
                    recv, send = ctx.Pipe(duplex=False)
                    p = ctx.Process(
                        target=produce,
                        args=(post.port, token, inc, payload, start, send),
                    )
                    p.start()
                    send.close()
                    jobs.append((p, recv))
                start.wait(timeout=45)
                live = []
                while not all(pipe.poll() for _, pipe in jobs):
                    t = clock()
                    result = post(RUN + "/query", chart)["rows"]
                    if result:
                        live.append((clock() - t) * 1000)
                spans = [pipe.recv() for _, pipe in jobs]
                elapsed = max(v for _, v in spans) - min(v for v, _ in spans)
            finally:
                for p, pipe in jobs:
                    pipe.close()
                    p.join(timeout=3)
                    if p.is_alive():
                        p.kill()
                        p.join()
            assert live and all(p.exitcode == 0 for p, _ in jobs)
            assert post(RUN + "/snapshot")["frontier"] == seconds
            before = post(RUN + "/query", chart)["rows"]
            assert len(before) == (64 if errors else 2048)
            assert sum(r[3] for r in before) == ROWS * len(tokens)
            for token in tokens:
                post(
                    RUN + "/finish",
                    b"",
                    token,
                    **{"X-Incarnation": inc, "X-Sequence": str(seconds)},
                )
            sealed = post(RUN + "/finalize")
            assert sealed["run_complete"] and not sealed["gaps"]
            usage = sealed["usage"]
        with serve(binary, root) as post:
            totals = post(RUN + "/query", dict(table="summary_bounds"))
            assert totals["total_requests"] == count and totals["total_errors"] == (
                count // 4 if errors else 0
            )
            digest = hashlib.sha256()
            reads = []
            for sec in range(seconds):
                t = clock()
                rows = post(
                    RUN + "/query",
                    dict(chart, start_us=sec * 1000000, end_us=(sec + 1) * 1000000),
                )["rows"]
                reads.append((clock() - t) * 1000)
                if sec == 0:
                    assert rows == before
                assert sum(r[3] for r in rows) == ROWS * len(tokens)
                # Distinct generators race to register their labels. The row
                # order follows registration, so compare every cell by key.
                rows.sort(key=lambda row: row[:3])
                digest.update(json.dumps(rows, sort_keys=True).encode())
            if errors:
                for group in ("node", "type"):
                    query = dict(
                        table="error_groups",
                        group_by=group,
                        start_us=0,
                        end_us=seconds * 1000000,
                        bucket_us=1000000,
                    )
                    rows = post(RUN + "/query", query)["rows"]
                    assert sum(row[-1] for row in rows) == count // 4
                    assert (
                        post(RUN + "/query", dict(query, force_raw=True))["rows"]
                        == rows
                    )
                    digest.update(json.dumps(rows, sort_keys=True).encode())
        (marker,) = Path(root).rglob("bundle.json")
        return dict(
            rows_s=count / elapsed,
            live_p95_ms=p95(live),
            live_samples=len(live),
            saved_p95_ms=p95(reads),
            peak_mib=usage["peak_rss_bytes"] / 2**20,
            cpu_ms=usage["cpu_seconds"] * 1000,
            bundle_bytes=marker.stat().st_size
            + sum(f["bytes"] for f in json.loads(marker.read_bytes())["files"]),
            sha256=digest.hexdigest(),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("pin", "new", "profile"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--seconds", type=int, default=10)
    args = parser.parse_args()
    if not __debug__ or args.pairs < 1 or args.seconds < 2:
        parser.error(
            "requires enabled assertions, positive pairs and at least two seconds"
        )
    profile = json.loads(args.profile.read_bytes())
    results = {}
    for errors in (False, True):
        batches = [
            [fixture(w, s, errors) for s in range(args.seconds)] for w in range(WORKERS)
        ]
        samples = []
        for i in range(args.pairs):
            pair = {}
            for name in ["pin", "new"][:: (-1) ** i]:
                pair[name] = measure(getattr(args, name), profile, batches, errors)
            assert pair["pin"]["sha256"] == pair["new"]["sha256"]
            if samples:
                assert pair["pin"]["sha256"] == samples[0]["pin"]["sha256"]
            samples.append(pair)
        results["errors" if errors else "cardinality"] = samples
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
