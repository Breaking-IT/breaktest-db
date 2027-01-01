"""Replay ordered CPU JSON lines into fresh, isolated datasets. Python 3.11+."""

import argparse
import concurrent.futures
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import statistics
import threading
import time

CLOCK = time.perf_counter


def post(host, dataset, action, obj):
    c = http.client.HTTPConnection(host, timeout=60)
    body = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
    try:
        c.request(
            "POST",
            f"/datasets/{dataset}/{action}",
            body,
            {
                "Authorization": "Bearer " + os.environ["BREAKTEST_DB_ADMIN_TOKEN"],
                "Content-Type": "application/json",
            },
        )
        r = c.getresponse()
        data = r.read()
        if r.status == 429 and action == "append":
            return None
        if r.status != 200:
            raise RuntimeError(r.status, data[:200])
        return json.loads(data)
    finally:
        c.close()


def resources(path):
    if not path:
        return 0, 0
    stats = dict(line.split() for line in (path / "cpu.stat").read_text().splitlines())
    memory = dict(
        line.split() for line in (path / "memory.stat").read_text().splitlines()
    )
    return int(stats["usage_usec"]), int(memory["anon"])


def trial(a, batches, count, query, mode, run):
    host, cgroup = (a.old, a.old_cgroup) if mode == "old" else (a.new, a.new_cgroup)
    dataset = "bench_" + secrets.token_hex(6)

    def call(action, obj):
        return post(host, dataset, action, obj)

    settings = dict(flush_rows=a.flush_rows, flush_bytes=60 << 20, flush_ms=60000)
    if mode == "aligned":
        settings["align_rollups"] = True
    call(
        "create",
        dict(
            version=1,
            lifecycle="continuous",
            settings=settings,
            tables={
                "cpu": [
                    ["time", "timestamp_us", False],
                    ["host", "text", True],
                    ["cpu", "text", True],
                    ["usage_idle", "float64", True],
                ]
            },
            grouped_rollups={
                "cpu": dict(
                    dimensions=["host", "cpu"],
                    fields=["usage_idle"],
                    intervals=[60000000, 300000000],
                )
            },
        ),
    )
    latencies = []
    reads = []
    memory = []
    retries = 0
    done = threading.Event()

    def reader():
        while not done.wait(a.read_ms / 1000):
            t = CLOCK()
            call(
                "aggregate", dict(query, group_by=["host"], aggregates=[["count", "*"]])
            )
            reads.append((CLOCK() - t) * 1000)
            memory.append(resources(cgroup)[1])

    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        cpu, mem = resources(cgroup)
        start = CLOCK()
        task = pool.submit(reader) if a.read_ms else None
        try:
            for n, b in batches:
                t = CLOCK()
                delay = 0.002
                while (reply := call("append", b)) is None:
                    retries += 1
                    if CLOCK() - t > 30:
                        raise TimeoutError("flush backlog")
                    time.sleep(delay)
                    delay = min(delay * 2, a.max_backoff_ms / 1000)
                if reply["accepted"] != n:
                    raise RuntimeError("short append")
                latencies.append((CLOCK() - t) * 1000)
            last = CLOCK()
            call("flush", {})
            end = CLOCK()
        finally:
            done.set()
        if task:
            task.result()
        cpu2, mem2 = resources(cgroup)
    status = call("status", {})
    if status["pending_rows"] or status["error"]:
        raise RuntimeError("incomplete flush")
    raw = call("aggregate", dict(query, use_rollups=False))["rows"]
    if sum(r[-1] for r in raw) != count:
        raise ValueError("incorrect row count")
    timings = []
    for _ in range(6):
        t = CLOCK()
        result = call("aggregate", dict(query, explain=True))
        timings.append((CLOCK() - t) * 1000)
        if raw != result["rows"]:
            raise ValueError("summary mismatch")

    def p95(xs):
        return sorted(xs)[math.ceil(0.95 * len(xs)) - 1] if xs else None

    print(
        json.dumps(
            dict(
                mode=mode,
                run=run,
                dataset=dataset,
                rows=count,
                rows_s=round(count / (end - start)),
                flush_ms=(end - last) * 1000,
                append_p95_ms=p95(latencies),
                read_p95_ms=p95(reads),
                reads=len(reads),
                retries=retries,
                cpu_ms=(cpu2 - cpu) / 1000 if cgroup else None,
                sampled_anon_mib=max([mem, mem2, *memory]) / 2**20 if cgroup else None,
                query_ms=statistics.median(timings[1:]),
                plan=result["plan"],
            )
        ),
        flush=True,
    )
    return raw


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("input", type=Path)
    p.add_argument("--old", required=True)
    p.add_argument("--new", required=True)
    for k in ("old", "new"):
        p.add_argument("--" + k + "-cgroup", type=Path)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--batch", type=int, default=4096)
    p.add_argument("--flush-rows", type=int, default=50000)
    p.add_argument("--read-ms", type=int, default=50)
    p.add_argument("--max-backoff-ms", type=int, default=16)
    a = p.parse_args()
    if not (
        1 <= a.batch <= 65536
        and a.max_backoff_ms >= 2
        and a.read_ms >= 0
        and a.runs > 0
    ):
        p.error("invalid batch size, backoff, read delay or run count")
    lines = a.input.read_bytes().splitlines()
    count = len(lines)
    start = json.loads(lines[0])[0] // 300000000 * 300000000
    end = (json.loads(lines[-1])[0] // 300000000 + 1) * 300000000
    query = dict(
        table="cpu",
        start=start,
        end=end,
        interval=300000000,
        group_by=["host", "cpu"],
        aggregates=[["avg", "usage_idle"], ["count", "*"]],
    )
    batches = []
    for i in range(0, count, a.batch):
        part = lines[i : i + a.batch]
        batches.append(
            (len(part), b'{"table":"cpu","rows":[' + b",".join(part) + b"]}")
        )
    del lines
    expected = None
    for run in range(a.runs):
        modes = ["old", "new", "aligned"]
        k = run % 3
        for mode in modes[k:] + modes[:k]:
            actual = trial(a, batches, count, query, mode, run)
            if expected is not None and actual != expected:
                raise ValueError("build mismatch")
            expected = actual


if __name__ == "__main__":
    main()
