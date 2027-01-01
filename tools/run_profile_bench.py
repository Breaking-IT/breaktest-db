"""Measure the same run through the embedded store and the managed HTTP service."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import statistics
import subprocess
import sys
import tempfile
from time import perf_counter as clock

from roundtrip import PRODUCER, serve


def managed(binary, fixture, root, profile, repeats, sealed_cycles=1):
    seconds = int(os.environ.get("BT_BENCH_BLOCK_SECONDS", "300"))
    batches = [(fixture / str(i)).read_bytes() for i in range(50)]
    times, live, sealed = [], [], []
    answers = hashlib.sha256()
    run = "/runs/example"
    with serve(binary, root) as post:
        config = dict(run_id="example", source_tokens=[PRODUCER], origin_us=0)
        if os.environ.get("BT_BENCH_LEGACY_COLUMNS") == "1":
            config["compact_request_columns"] = False
        if profile:
            config["profile"] = json.loads(profile.read_text())
            config["profile"]["settings"]["block_seconds"] = seconds
            created = post("/profiles/create", config)
        else:
            created = post("/runs/create", dict(config, block_seconds=seconds))
        reads = []
        if os.environ.get("BT_BENCH_LIVE_SQL"):
            from concurrent.futures import ThreadPoolExecutor
            pool = ThreadPoolExecutor(max_workers=1)

            def live_sql(seconds):
                end = 946684800000000 + seconds * 1000000
                sql = ("SELECT time_bucket('1s', time) AS bucket, count(*), avg(response_time), "
                       f"percentile(response_time,0.95) FROM requests_raw WHERE time < {end} "
                       "GROUP BY bucket ORDER BY bucket")
                if os.environ.get("BT_BENCH_SCALAR"):
                    sql = sql.replace("percentile(response_time,0.95)", "max(response_time)")
                start = clock()
                rows = post(run + "/sql", {"sql": sql})["rows"]
                elapsed = clock() - start
                assert len(rows) == seconds and all(r[1] == 1500 and r[3] is not None for r in rows)
                return elapsed

        for i, batch in enumerate(batches):
            if os.environ.get("BT_BENCH_LIVE_SQL") and i and i % 10 == 0:
                reads.append(pool.submit(live_sql, i))
            headers = {
                "X-Incarnation": created["incarnation"],
                "X-Sequence": str(i + 1),
            }
            start = clock()
            post(
                run + "/ingest/batch",
                batch,
                PRODUCER,
                **headers,
                **{
                    "Content-Type": "multipart/mixed; boundary=b",
                    "X-Watermark-Us": str((i + 1) * 1000000),
                },
            )
            times.append(clock() - start)
            if i % 2:
                for _ in range(repeats):
                    start = clock()
                    rows = post(
                        run + "/query",
                        dict(
                            table="requests_aggregated_1s",
                            start_us=(i - 1) * 1000000,
                            end_us=(i + 1) * 1000000,
                        ),
                    )["rows"]
                    live.append(clock() - start)
                    assert rows
                    answers.update(json.dumps(rows).encode())
        if reads:
            pool.shutdown()
            sql_us = statistics.mean(task.result() for task in reads) * 1e6
        rss = post("/status")["memory"]["rss_bytes"] / 1048576
        scopes = post("/profile")["scopes"]
        ingest_cpu = 0
        for key in ("full_decode", "full_ingest"):
            assert scopes[key]["calls"] == len(batches)
            ingest_cpu += scopes[key]["thread_cpu_seconds"] * 1000
        start = clock()
        post(run + "/finish", b"", PRODUCER, **headers)
        post(run + "/finalize")
        seal_ms = (clock() - start) * 1000
        assert (
            post(run + "/query", {"table": "summary_bounds"})["total_requests"] == 75000
        )
        for query in range(40 * sealed_cycles):
            i = query % 40
            start = clock()
            rows = post(
                run + "/query",
                dict(
                    table="requests_raw",
                    start_us=i * 1000000,
                    end_us=(i + 1) * 1000000,
                    limit=500,
                ),
            )["rows"]
            sealed.append(clock() - start)
            assert len(rows) == 500
            answers.update(json.dumps(rows).encode())
        aggregate = []
        if os.environ.get("BT_BENCH_AGGREGATES") == "1":
            for i in range(1, 6):
                query = dict(table="requests_aggregated_1s", start_us=i * 1000000,
                             end_us=(i + 5) * 1000000, collapse_time=True,
                             histograms=True, final_statistics=True)
                start = clock()
                rows = post(run + "/query", query)["rows"]
                aggregate.append(clock() - start)
                assert rows
                answers.update(json.dumps(rows).encode())
        grouped = []
        if os.environ.get("BT_BENCH_GROUPED") == "1":
            for i in range(5):
                query = dict(table="requests_reduced", start_us=i * 10000000,
                             end_us=(i + 1) * 10000000, bucket_us=1000000)
                start = clock()
                rows = post(run + "/query", query)["rows"]
                grouped.append(clock() - start)
                assert len(rows) == 320
                answers.update(json.dumps(rows).encode())
        # Sample only after all timed calls. These scopes include the final
        # checkpoint and any background publications during ingestion.
        published = post("/profile")["scopes"]
        checkpoint = published.get("checkpoint_encode_publish", {})
        sync = published.get("checkpoint_sync_hash", {})
    (marker,) = root.rglob("bundle.json")
    files = json.loads(marker.read_text())["files"]
    sizes = {f["name"]: f["bytes"] for f in files}
    hashes = sorted(
        hashlib.sha256((marker.parent / f["name"]).read_bytes()).digest()
        for f in files
        if not f.get("metadata")
    )
    assert hashes
    return dict(
        **({"live_sql_us": sql_us} if reads else {}),
        **({"aggregate_us": statistics.median(aggregate) * 1e6} if aggregate else {}),
        **({"grouped_us": statistics.median(grouped) * 1e6} if grouped else {}),
        checkpoint_encode_cpu_ms=checkpoint.get("thread_cpu_seconds", 0) * 1000,
        checkpoint_sync_ms=sync.get("wall_seconds", 0) * 1000,
        checkpoint_count=checkpoint.get("calls", 0),
        ingest_cpu_ms=ingest_cpu,
        decode_cpu_ms=scopes["full_decode"]["thread_cpu_seconds"] * 1000,
        apply_cpu_ms=scopes["full_ingest"]["thread_cpu_seconds"] * 1000,
        live_rss_mib=rss,
        rows_per_s=75000 / sum(times),
        peak_rows_s=7500 / min(sum(times[i : i + 5]) for i in range(46)),
        live_p95_us=sorted(live)[(95 * len(live) - 1) // 100] * 1e6,
        query_p50_us=statistics.median(sealed) * 1e6,
        query_p95_us=sorted(sealed)[(95 * len(sealed) - 1) // 100] * 1e6,
        # The first two slices of each nominal block exercise second-touch
        # admission. Checkpoint timing can shift the physical boundaries.
        block_start_us=statistics.median(
            t for i, t in enumerate(sealed) if (i % 40) % seconds < 2
        ) * 1e6,
        segment_bytes=sum(f["bytes"] for f in files if not f.get("metadata")),
        checkpoint_bytes=sizes.get("sealed-manifest.bin", 0),
        summary_bytes=sizes.get("summary-v1.json.zstd", 0),
        seal_ms=seal_ms,
        payload_sha256=hashlib.sha256(b"".join(hashes)).hexdigest(),
        results_sha256=answers.hexdigest(),
        bundle_bytes=marker.stat().st_size + sum(f["bytes"] for f in files),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--profile", type=Path)
    parser.add_argument(
        "--http-profile",
        type=Path,
        help="Enterprise profile if different from the embedded profile",
    )
    parser.add_argument(
        "--baseline-profile",
        action="store_true",
        help="use the same product profile on both builds",
    )
    parser.add_argument(
        "--record-payload-variation",
        action="store_true",
        help="report variable block layouts for checkpoint trials, still enforce identical query hashes",
    )
    parser.add_argument("--candidate-live-sql", action="store_true", help="Run four concurrent live SQL reads on the candidate only")
    parser.add_argument("--server-only", action="store_true")
    parser.add_argument(
        "--sealed-cycles",
        type=int,
        default=1,
        help="repeat the 40 sealed HTTP queries per reader process for stall testing",
    )
    parser.add_argument(
        "--live-repeats",
        type=int,
        default=1,
        help="HTTP live reads at each sampling point",
    )
    parser.add_argument(
        "--max-regression-pct",
        type=float,
        help="fail if any performance median regresses further (dedicated benchmark machines)",
    )
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument(
        "--worker", choices=["embedded", "server"], help=argparse.SUPPRESS
    )
    parser.add_argument("--fixture", type=Path, help=argparse.SUPPRESS)
    a = parser.parse_args()
    if a.worker:
        os.environ["BT_STORAGE_PROFILE"] = "1"
        os.environ.pop("BT_STORAGE_PROFILE_LEGACY_BUDGETS", None)
        binary = (a.baseline / a.worker).resolve()
        with tempfile.TemporaryDirectory() as root:
            if a.worker == "embedded":
                env = os.environ.copy()
                env.pop("BT_EXPORT_FIXTURE", None)
                env.pop("BT_RUN_PROFILE", None)
                if a.profile:
                    env["BT_RUN_PROFILE"] = str(a.profile)
                result = json.loads(subprocess.check_output([binary], env=env))
            else:
                result = managed(
                    binary, a.fixture, Path(root), a.profile, a.live_repeats, a.sealed_cycles
                )
            usage = resource.getrusage(resource.RUSAGE_CHILDREN)
            result["cpu_ms"] = 1000 * (usage.ru_utime + usage.ru_stime)
            result["peak_mib"] = usage.ru_maxrss / (
                1048576 if sys.platform == "darwin" else 1024
            )
            print(json.dumps(result))
        return
    if min(a.rounds, a.live_repeats, a.sealed_cycles) < 1:
        parser.error("sample counts must be positive")
    if (a.candidate or a.baseline_profile or a.http_profile) and not a.profile:
        parser.error("--profile is required for product comparisons")
    if a.profile and not (a.candidate or a.baseline_profile):
        parser.error("use --baseline-profile to apply a profile to a single build")
    if a.max_regression_pct is not None and (
        not a.candidate or not 0 <= a.max_regression_pct < float("inf")
    ):
        parser.error(
            "regression threshold requires a candidate and a nonnegative finite percent"
        )
    samples = {}
    with tempfile.TemporaryDirectory() as fixture:
        subprocess.run(
            [a.baseline / "embedded"],
            env=dict(os.environ, BT_EXPORT_FIXTURE=fixture),
            check=True,
        )
        for mode in ("server",) if a.server_only else ("embedded", "server"):
            cases = [("base", a.baseline)] + (
                [("profile", a.candidate)] if a.candidate else []
            )
            for i in range(a.rounds):
                for name, folder in cases[:: 1 if i % 2 == 0 else -1]:
                    cmd = [
                        sys.executable,
                        __file__,
                        folder,
                        "--worker",
                        mode,
                        "--fixture",
                        fixture,
                        "--live-repeats",
                        str(a.live_repeats),
                        "--sealed-cycles",
                        str(a.sealed_cycles),
                    ]
                    if name == "profile" or a.baseline_profile:
                        profile = (
                            (a.http_profile or a.profile)
                            if mode == "server"
                            else a.profile
                        )
                        if not profile:
                            parser.error("profile required for baseline")
                        cmd += ["--profile", profile]
                    env = os.environ.copy()
                    if name == "profile" and os.getenv("BT_COMPARE_LEGACY_PAYLOAD") == "1":
                        # Only the candidate understands this option. Compare
                        # identical codecs in the byte-for-byte compatibility job.
                        env["BT_BENCH_LEGACY_COLUMNS"] = "1"

                    if a.candidate_live_sql and name == "profile":
                        env["BT_BENCH_LIVE_SQL"] = "1"
                    row = json.loads(subprocess.check_output(cmd, env=env))
                    for key in row:
                        if (
                            key.endswith("sha256")
                            and row[key] != samples.get(mode + "_base", [row])[0][key]
                        ):
                            if key == "payload_sha256" and a.record_payload_variation:
                                continue
                            raise SystemExit(f"{mode} {key} mismatch")
                    samples.setdefault(mode + "_" + name, []).append(row)
    medians = {
        k: {
            field: statistics.median(r[field] for r in rows)
            for field in rows[0]
            if not field.endswith("sha256")
        }
        for k, rows in samples.items()
    }
    layouts = {
        k: len({r["payload_sha256"] for r in rows}) for k, rows in samples.items()
    }
    changes = {}
    failures = []
    if a.candidate:
        for mode in ("embedded", "server"):
            if mode + "_base" not in samples:
                continue
            before, after = medians[mode + "_base"], medians[mode + "_profile"]
            changes[mode] = {}
            for field, value in before.items():
                if value == 0:
                    continue
                delta = 100 * (after[field] - value) / value
                changes[mode][field] = round(delta, 3)
                regression = -delta if field in ("rows_per_s", "peak_rows_s") else delta
                if (
                    a.max_regression_pct is not None
                    and regression > a.max_regression_pct
                ):
                    failures.append(f"{mode}.{field} regressed {regression:.2f}%")
    print(
        json.dumps(
            dict(
                medians=medians,
                change_pct=changes,
                distinct_payloads=layouts,
                samples=samples,
            ),
            indent=2,
        )
    )
    if failures:
        raise SystemExit(", ".join(failures))


if __name__ == "__main__":
    main()
