"""Compare two local DB servers with paced millisecond producers and live charts.

Both servers receive the same compressed batches and the same closed-window
queries. No production service is contacted. The example creates the fixture
outside the measured intervals. Use parallel_run_bench.py for peak throughput.
"""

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
import sys
import tempfile
import time
from time import perf_counter as clock

from roundtrip import MONITOR, serve, synthetic_probe

RUN = "/runs/example"
ROWS = 1500


def linux_memory(pid):
    """Sample the running server's current executable, excluding the launcher."""
    if not sys.platform.startswith("linux"):
        return {}
    with Path(f"/proc/{pid}/status").open() as status:
        return {
            line.split(":")[0]: int(line.split()[1]) / 1024
            for line in status
            if line.startswith(("VmHWM:", "RssAnon:", "RssFile:"))
        }


def p95(samples):
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1]


def wait_until(target):
    delay = target - clock()
    if delay > 0:
        time.sleep(delay)


def chart(post, end):
    q = dict(
        table="requests_aggregated_1s",
        start_us=(end - 2) * 1_000_000,
        end_us=end * 1_000_000,
    )
    then = clock()
    rows = post(RUN + "/query", q)["rows"]
    elapsed = (clock() - then) * 1000
    count = sum(r[3] for r in rows)
    digest = hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).digest()
    return elapsed, count, digest


def measure(binary, profile, batches, workers, batch_ms, *, probe_every=0,
            live_reads=True, saved_passes=1, analytical=False):
    period = batch_ms / 1000
    seconds = len(batches) * batch_ms // 1000
    rows_per_second = ROWS * workers * (1000 // batch_ms)
    tokens = [secrets.token_hex(24) for _ in range(workers)]
    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root) as post:
            start = clock()
            created = post(
                "/profiles/create",
                dict(
                    run_id="example", source_tokens=tokens, origin_us=0, profile=profile
                ),
            )
            create_ms = (clock() - start) * 1000
            probes = set()
            if probe_every:
                post(MONITOR + "/initialize")
            analytics = []
            extra = {}
            if analytical:
                from bench_fixed_groups import populate, HOUR, PREFIX

                populate(post, 4)
                query = dict(table="requests", start=0, end=4 * HOUR, interval=HOUR,
                             group_by=["scenario", "sampler"], use_rollups=False,
                             filters=[["scenario", "eq", "scenario-2"]],
                             aggregates=[["avg", "duration_ms"], ["count", "*"]])
                expected = post(PREFIX + "aggregate", query)
                assert sum(row[-1] for row in expected["rows"]) == 4 * 36000 // 5

            initial_cpu = post(RUN + "/snapshot")["usage"]["cpu_seconds"]
            live, memory, windows = [], [], {}
            linux_samples = []
            start = clock() + 0.05

            def produce(token):
                latency = []
                for i, body in enumerate(batches, 1):
                    wait_until(start + (i - 1) * period)
                    headers = {
                        "X-Incarnation": created["incarnation"],
                        "X-Sequence": str(i),
                    }
                    then = clock()
                    response = post(
                        RUN + "/ingest/batch",
                        body,
                        token,
                        **headers,
                        **{
                            "Content-Type": "multipart/mixed; boundary=b",
                            "X-Watermark-Us": str(i * batch_ms * 1000),
                        },
                    )
                    latency.append((clock() - then) * 1000)
                    assert response["accepted"] == i and not response["duplicate"]
                return clock(), headers, latency

            def monitor():
                for second in range(0, seconds, probe_every):
                    wait_until(start + second + 0.125)
                    probes.add(synthetic_probe(post))

            def analyze():
                # Keep the offered query rate identical across builds.
                for tick in range(seconds * 10):
                    wait_until(start + tick / 10)
                    then = clock()
                    result = post(PREFIX + "aggregate", query)
                    analytics.append((clock() - then) * 1000)
                    assert result == expected

            with ThreadPoolExecutor(max_workers=workers + bool(probe_every) + analytical) as pool:
                analytical_job = pool.submit(analyze) if analytical else None
                monitor_job = pool.submit(monitor) if probe_every else None
                producers = [pool.submit(produce, token) for token in tokens]
                for second in range(2, seconds):
                    # Query the same two recently completed seconds eight times.
                    for k in range(8 if live_reads else 0):
                        wait_until(start + second + (k + 0.5) / 8)
                        ms, count, result = chart(post, second)
                        live.append(ms)
                        assert count == 2 * rows_per_second, second
                        assert windows.setdefault(second, result) == result
                    memory.append(post("/status")["memory"]["rss_bytes"] / 2**20)
                    sample = linux_memory(post.pid)
                    if sample:
                        linux_samples.append(sample)
                    if second % 60 == 0:
                        print(
                            "Elapsed seconds",
                            second,
                            "RSS MiB",
                            round(memory[-1], 2),
                            file=sys.stderr,
                            flush=True,
                        )
                results = [job.result() for job in producers]
                if monitor_job:
                    monitor_job.result()
                if analytical_job:
                    analytical_job.result()
            end = max(t for t, _, _ in results)
            status = post("/status")
            snapshot = post(RUN + "/snapshot")
            live_memory = linux_memory(post.pid)
            usage = snapshot["usage"]
            assert snapshot["frontier"] == seconds and not snapshot["gaps"]
            assert not snapshot["pending_records"]
            counters = status["counters"]
            assert counters["accepted_batches_total"] == len(batches) * workers
            assert (
                counters["accepted_request_samples_total"] == seconds * rows_per_second
            )
            assert counters["http_429_total"] == counters["http_5xx_total"] == 0
            scopes = post("/profile")["scopes"]
            ingest_cpu = sum(
                scopes[k]["thread_cpu_seconds"] for k in ("full_decode", "full_ingest")
            )
            then = clock()
            for token, (_, headers, _) in zip(tokens, results):
                post(RUN + "/finish", b"", token, **headers)
            sealed = post(RUN + "/finalize")
            seal_ms = (clock() - then) * 1000
            assert sealed["sealed"] and sealed["run_complete"] and not sealed["gaps"]
            # Linux ru_maxrss may retain the fixture-heavy parent RSS across
            # exec. VmHWM belongs to the new address space of this server.
            peak_rss = sealed["usage"]["peak_rss_bytes"] / 2**20
            if linux_samples:
                extra["launcher_inclusive_peak_mib"] = peak_rss
                extra["anonymous_mib"] = statistics.median(s["RssAnon"] for s in linux_samples)
                extra["file_mib"] = statistics.median(s["RssFile"] for s in linux_samples)
                # Linux counters are approximate. Keep raw readings and
                # never report a peak below RSS observed in this run.
                extra["seal_hwm_mib"] = linux_memory(post.pid)["VmHWM"]
                extra["live_hwm_mib"] = live_memory["VmHWM"]
                live_memory["VmHWM"] = max(live_memory["VmHWM"], max(memory))
                peak_rss = max(extra["seal_hwm_mib"], live_memory["VmHWM"])
            cpu_to_seal = sealed["usage"]["cpu_seconds"] - initial_cpu

        # Use a fresh process for all saved queries. Verify even the last second.
        with serve(binary, root) as post:
            if probes:
                records = post(
                    MONITOR + "/records",
                    {
                        "stream": "sm_runs",
                        "columns": ["run_id", "request_count", "p95_response_time"],
                        "limit": len(probes) + 1,
                    },
                )["rows"]
                assert (
                    len(records) == len(probes)
                    and {r["run_id"] for r in records} == probes
                )
                assert all(
                    r["request_count"] == 1 and r["p95_response_time"] == 10
                    for r in records
                )
            summary = post(RUN + "/query", {"table": "summary_bounds"})
            assert summary["total_requests"] == seconds * rows_per_second
            saved, digest = [], hashlib.sha256()
            # Preserve the first sweep for cold-reader comparisons. Every sweep
            # must reproduce its rows, including the final window absent live.
            for sweep in range(saved_passes):
                for second in range(2, seconds + 1):
                    ms, count, result = chart(post, second)
                    saved.append(ms)
                    assert count == 2 * rows_per_second
                    assert windows.setdefault(second, result) == result
                    if sweep == 0:
                        digest.update(result)
            assert post(RUN + "/snapshot")["run_complete"]
        (marker,) = Path(root).rglob("bundle.json")
        size = marker.stat().st_size + sum(
            f["bytes"] for f in json.loads(marker.read_text())["files"]
        )
        if analytical:
            extra["analytical_p95_ms"] = p95(analytics)
            extra["analytical_sha256"] = hashlib.sha256(
                json.dumps(expected, sort_keys=True).encode()
            ).hexdigest()
        return dict(
            **extra,
            synthetic_runs=len(probes),
            rss_series_mib=memory,
            create_ms=create_ms,
            elapsed_s=end - start,
            rows=seconds * rows_per_second,
            live_queries=len(live),
            saved_queries=len(saved),
            batch_p95_ms=p95([x for _, _, times in results for x in times]),
            live_p95_ms=p95(live) if live else None,
            scopes=scopes,
            saved_p95_ms=p95(saved),
            first_saved_p95_ms=p95(saved[:seconds - 1]),
            seal_ms=seal_ms,
            ingest_cpu_ms=ingest_cpu * 1000,
            live_cpu_ms=(usage["cpu_seconds"] - initial_cpu) * 1000,
            cpu_to_seal_ms=cpu_to_seal * 1000,
            peak_mib=peak_rss,
            live_rss_mib=statistics.median(memory),
            peak_live_mib=live_memory.get("VmHWM", usage["peak_rss_bytes"] / 2**20),
            bundle_bytes=size,
            chart_sha256=digest.hexdigest(),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument(
        "fixture_builder", type=Path, help="release example schema_bench"
    )
    parser.add_argument("profile", type=Path)
    parser.add_argument("--analytical", action="store_true",
                        help="Run ten filtered grouping queries per second alongside ingestion")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument(
        "--saved-passes", type=int, default=1,
        help="Repeat the saved chart sweep in the reopened process, checking every response",
    )
    parser.add_argument("--batch-ms", type=int, default=50)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument(
        "--probe-every",
        type=int,
        default=0,
        help="Seconds between simultaneous synthetic monitoring runs, zero disables",
    )
    parser.add_argument(
        "--no-live-reads", action="store_true",
        help="Skip live chart requests while retaining status sampling and reopened checks",
    )
    args = parser.parse_args()
    if args.saved_passes < 1:
        parser.error("saved passes must be positive")
    if args.probe_every < 0:
        parser.error("probe interval must be nonnegative")
    if (
        not __debug__
        or args.seconds < 3
        or min(args.workers, args.pairs, args.batch_ms) < 1
    ):
        parser.error(
            "requires assertions enabled, at least 3 seconds, and positive counts"
        )
    if 1000 % args.batch_ms:
        parser.error("batch-ms must divide one second")
    os.environ["BT_STORAGE_PROFILE"] = "1"
    os.environ.pop("BT_STORAGE_PROFILE_LEGACY_BUDGETS", None)
    with tempfile.TemporaryDirectory() as folder:
        subprocess.run(
            [args.fixture_builder],
            check=True,
            env=dict(
                os.environ,
                BT_EXPORT_FIXTURE=folder,
                BT_FIXTURE_MS="1",
                BT_FIXTURE_SECONDS=str(args.seconds),
                BT_FIXTURE_BATCH_MS=str(args.batch_ms),
            ),
        )
        batches = [
            (Path(folder) / str(i)).read_bytes()
            for i in range(args.seconds * 1000 // args.batch_ms)
        ]
    samples = {"baseline": [], "candidate": []}
    hashes = {
        name: hashlib.sha256(getattr(args, name).read_bytes()).hexdigest()
        for name in ("baseline", "candidate", "profile", "fixture_builder")
    }
    profile = json.loads(args.profile.read_text())
    for i in range(args.pairs):
        for name in list(samples)[:: 1 if i % 2 == 0 else -1]:
            row = measure(
                getattr(args, name),
                profile,
                batches,
                args.workers,
                args.batch_ms,
                probe_every=args.probe_every,
                live_reads=not args.no_live_reads,
                saved_passes=args.saved_passes,
                analytical=args.analytical,
            )
            if (
                samples["baseline"]
                and row["chart_sha256"] != samples["baseline"][0]["chart_sha256"]
            ):
                raise SystemExit("saved chart digest differs")
            if (args.analytical and samples["baseline"]
                    and row["analytical_sha256"] != samples["baseline"][0]["analytical_sha256"]):
                raise SystemExit("analytical result digest differs")
            samples[name].append(row)
            summary = {k: v for k, v in row.items() if k not in ("rss_series_mib", "scopes")}
            print(
                f"Pair {i+1}, {name}", json.dumps(summary), file=sys.stderr, flush=True
            )
    medians = {
        k: {
            field: statistics.median(s[field] for s in rows)
            for field in rows[0]
            if field not in ("chart_sha256", "analytical_sha256", "rss_series_mib", "scopes") and rows[0][field] is not None
        }
        for k, rows in samples.items()
    }
    print(
        json.dumps(
            dict(
                seconds=args.seconds,
                workers=args.workers,
                batch_ms=args.batch_ms,
                saved_passes=args.saved_passes,
                analytical=args.analytical,
                sha256=hashes,
                medians=medians,
                samples=samples,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
