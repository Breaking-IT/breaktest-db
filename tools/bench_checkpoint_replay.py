"""Measure the real bt-writer-db checkpoint_replay example against disposable DBs.

Run with SERVER WRITER [--baseline OLD_SERVER OLD_WRITER] [--runtime docker].
Use --baseline-replay for an earlier pair that already supports replay.
--finish-crashes additionally requires a candidate with deferred lane finishes.
The producer always runs locally. Only crash trials use a loopback proxy. For
old writers omit the example's totals.replay*, totals.reconciliations and
totals.verified_request_rows fields before building both versions with
cargo build --locked --release -p bt-writer-db --example checkpoint_replay.
"""

import argparse
from contextlib import closing
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import secrets
import signal
import subprocess
import tempfile
import threading
import sys
import time

from docker_bench import delta, docker_serve, docker_volume, snapshot, stored_bytes
from roundtrip import RUN, serve


def check(ok, detail):
    if not ok:
        raise AssertionError(detail)


def prepare(post, writer, port, lanes, count, budget, *, crash=False, start=None):
    tokens = [secrets.token_hex(24) for _ in range(lanes)]
    if start is None:
        start = int(time.time()) - count // 200_000 - 2
    if crash:
        # Keep the fixed final watermark safely away from a ten-second
        # aligned checkpoint. A live clock could publish the tail mid-kill.
        start -= start % 10
    origin = (start - 946684800) * 1_000_000
    post("/runs/create", dict(run_id="demo", source_tokens=tokens, origin_us=origin))
    cmd = [writer, str(port), str(count), str(start)]
    if crash:
        cmd.append("fixed-end")
    env = dict(
        os.environ,
        BT_BENCH_TOKENS=",".join(tokens),
        BT_DB_WRITER_LANES=str(lanes),
        BT_DB_NATIVE_COMPRESSION="on",
        BT_DB_CHECKPOINT_REPLAY_BYTES=str(budget),
    )
    return origin, cmd, env


def checkpoint(post, replay):
    # Replay finish already waits for checkpoint publication. Legacy finish
    # merely requests one, so include its completion in the measured interval.
    # State::control applies compact to the JSON reply after checkpointing.
    # It does not change file layout or checkpoint work.
    if not replay:
        post(RUN + "/checkpoint", {"compact": True})


def verify(post, origin, count, *, crash=False, legacy=False):
    state = post(RUN + "/snapshot")
    check(all(s["finished"] for s in state["sources"]), state["sources"])
    seq = [s["seq"] for s in state["sources"]]
    check(seq == state["checkpoint_seq"], (seq, state["checkpoint_seq"]))
    sealed = post(RUN + "/finalize")
    check(sealed["sealed"] and sealed["run_complete"] != crash, sealed["gaps"])
    check(bool(sealed["gaps"]) == crash, sealed["gaps"])
    if crash:
        check(any(g["kind"] == "restart_unknown_tail" for g in sealed["gaps"]), sealed["gaps"])
    end = origin + (count // 200_000 + 1) * 1_000_000
    chart = post(
        RUN + "/query",
        dict(
            table="requests_aggregated_1s",
            collapse_time=True,
            start_us=origin,
            end_us=end,
            histograms=False,
        ),
    )
    rows = sum(r[3] for r in chart["rows"])
    duration = sum(r[6][0] for r in chart["rows"])
    sent = sum(r[6][4] for r in chart["rows"])
    summary = post(RUN + "/query", {"table": "summary_bounds"})
    check(rows == summary["total_requests"], summary)
    if crash and legacy:
        check(0 < rows < count, ("expected prefix only", rows, count))
    else:
        check(rows == count, (rows, count))
        periods, tail = divmod(count, 101)
        check(duration == periods * 5151 + tail * (tail + 1) // 2, duration)
        check(sent == count * (count + 1) // 2, sent)
    return dict(
        rows=rows,
        missing=count - rows,
        elapsed_ms_sum=duration,
        ordinal_sum=sent,
        checkpoints=seq,
        checkpoint_generation=state["checkpoint_generation"],
        complete=sealed["run_complete"],
        gaps=len(sealed["gaps"]),
    )


def measure(post, cmd, env, lanes, budget):
    # Timestamp the existing diagnostic lines outside the producer. This gives
    # approximate per-lane barrier costs without a proxy or a patched baseline.
    events = []
    read_fd, write_fd = os.pipe()

    def observe():
        with os.fdopen(read_fd) as log:
            for line in log:
                if line.startswith(
                    (
                        "BREAKTEST_DB_SHUTDOWN phase=finish ",
                        "BREAKTEST_DB_SHUTDOWN phase=finish_ack ",
                    )
                ):
                    events.append(time.perf_counter())
                elif not line.startswith("BREAKTEST_DB_SHUTDOWN"):
                    sys.stderr.write(line)

    reader = threading.Thread(target=observe)
    reader.start()
    try:
        with os.fdopen(write_fd, "w") as log:
            start = time.perf_counter()
            output = subprocess.check_output(cmd, env=env, text=True, timeout=120, stderr=log)
        before_checkpoint = time.perf_counter()
        checkpoint(post, budget)
        end = time.perf_counter()
    finally:
        reader.join()
    check(len(events) == lanes + 1, ("missing finish markers", events))
    producer = json.loads(output)
    producer["lane_finish_ms"] = [(b - a) * 1000 for a, b in zip(events, events[1:])]
    producer["admin_checkpoint_ms"] = (end - before_checkpoint) * 1000 if not budget else 0
    return end - start, producer


def timed(server, store, db, writer, lanes, count, budget, *, start=None):
    with store() as root, server(db, root, timeout=60) as post:
        origin, cmd, env = prepare(post, writer, post.port, lanes, count, budget, start=start)
        initial = post(RUN + "/snapshot")["checkpoint_generation"]
        before = snapshot(post)
        seconds, producer = measure(post, cmd, env, lanes, budget)
        usage = delta(before, snapshot(post))
        check(not producer["retries"], producer)
        check(producer.get("verified_request_rows", 0) == (count if budget else 0), producer)
        check(not budget or 0 < producer["replay_peak_bytes"] <= lanes * budget, producer)
        result = verify(post, origin, count)
        return dict(
            seconds=seconds,
            rows_per_s=round(count / seconds),
            origin_us=origin,
            publications=result["checkpoint_generation"] - initial,
            producer=producer,
            server=usage,
            stored_bytes=stored_bytes(post, root=root),
            **result,
        )


class Forward(BaseHTTPRequestHandler):
    """Serialize a fault trial so the kill point cannot race another request."""

    def log_message(self, *args):
        pass

    def do_POST(self):
        proxy = self.server
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        ingest = self.path == RUN + "/ingest/batch"
        finish = self.path == RUN + "/finish"
        if finish and proxy.stage == 0 and proxy.fault == "before-finish":
            # The live producer has observed every batch ACK. Lose the finish
            # request and kill the DB before it can persist the tail.
            proxy.kill_now = True
            return
        if finish and not proxy.crashes:
            before = proxy.post(RUN + "/snapshot")["checkpoint_generation"]
        with closing(http.client.HTTPConnection("127.0.0.1", proxy.post.port, timeout=30)) as conn:
            conn.request("POST", self.path, body, dict(self.headers))
            response = conn.getresponse()
            data = response.read()
        if response.status == 200 and ingest:
            ack = json.loads(data)
            if ack.get("duplicate"):
                proxy.duplicates += 1
            if proxy.crashes and not proxy.prefix:
                proxy.prefix = proxy.post(RUN + "/checkpoint", {"compact": True})["checkpoint_seq"]
                # Lose an accepted ACK and require an idempotent retry.
                return
            if 0 < proxy.stage < proxy.crashes:
                # Interrupt recovery after the first replayed frame.
                proxy.kill_now = True
        if response.status == 200 and finish:
            deferred = json.loads(data).get("finish_deferred", False)
            if not proxy.crashes:
                after = proxy.post(RUN + "/snapshot")["checkpoint_generation"]
                proxy.finishes.append(dict(deferred=deferred, before=before, after=after))
            elif proxy.stage == 0 and proxy.fault == "after-defer" and deferred:
                # Forward this acknowledgement. The next request waits on
                # this single-threaded proxy until the DB has restarted.
                proxy.kill_now = True
            elif proxy.stage == 0 and proxy.fault == "after-publish" and not deferred:
                # The synchronous finish was published but its reply never
                # reached the producer. Older deferred lanes must also survive.
                proxy.kill_now = True
                proxy.dropped_finish = True
                return
            elif proxy.stage > 0 and not proxy.dropped_finish:
                proxy.dropped_finish = True
                return
        self.send_response(response.status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def replacement_trial(post, cmd, env, origin, count, cuts):
    # A new producer has no surviving journal. It cannot safely decide which
    # rows to skip when the original source already has a durable prefix.
    cmd[1] = str(post.port)
    replacement = subprocess.run(cmd, env=env, text=True, capture_output=True, timeout=30)
    check(
        replacement.returncode != 0 and "requires a fresh source" in replacement.stderr,
        replacement.stderr,
    )
    raw = post(
        RUN + "/query",
        dict(table="requests_raw", start_us=origin, end_us=origin + 2_000_000, limit=8193),
    )["rows"]
    check(sorted(r[6] for r in raw) == list(range(1, 8193)), len(raw))
    state = post(RUN + "/snapshot")
    check([s["seq"] for s in state["sources"]] == cuts[0]["saved"], state["sources"])
    check(state["gaps"] and not state["run_complete"], "missing restart warning")
    return dict(cuts=cuts, rejected=True, rows=len(raw), missing=count - len(raw), complete=False)


def crash_trial(
    server,
    store,
    db,
    writer,
    lanes,
    count,
    budget,
    crashes,
    *,
    lose_writer=False,
    fault="before-finish",
):
    published = not crashes or fault == "after-publish"
    with store() as root, HTTPServer(("127.0.0.1", 0), Forward) as proxy:
        proxy.timeout = 0.1
        proxy.prefix = None
        proxy.duplicates = 0
        proxy.dropped_finish = False
        proxy.crashes = crashes
        proxy.fault = fault
        proxy.finishes = []
        process = None
        cuts = []
        try:
            for stage in range(crashes + 1):
                kill = stage < crashes
                with server(db, root, crash=kill, timeout=60) as post:
                    proxy.post, proxy.stage, proxy.kill_now = post, stage, False
                    if stage == 0:
                        origin, cmd, env = prepare(
                            post, writer, proxy.server_port, lanes, count, budget, crash=True
                        )
                        process = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, text=True)
                        deadline = time.monotonic() + 120
                    else:
                        recovered = post(RUN + "/snapshot")
                        # A publication may finish between snapshot and SIGKILL.
                        # The publication test requires all rows to survive.
                        # Earlier kill points must roll back a real suffix.
                        cut = cuts[-1]
                        restored = recovered["checkpoint_seq"]
                        check(
                            recovered["recovered"]
                            and (restored == cut["accepted"]) == published
                            and all(
                                lo <= n <= hi
                                for lo, n, hi in zip(
                                    cut["saved"], restored, cut["accepted"], strict=True
                                )
                            ),
                            (cut, restored),
                        )
                        cut["restored"] = restored
                        cut["restored_finished"] = [s["finished"] for s in recovered["sources"]]
                        check(all(cut["restored_finished"]) == published, cut)
                        if lose_writer:
                            return replacement_trial(post, cmd, env, origin, count, cuts)
                    while not proxy.kill_now and process.poll() is None:
                        check(time.monotonic() < deadline, "producer timeout")
                        proxy.handle_request()
                    if kill:
                        check(proxy.kill_now, ("producer exited before kill", process.poll()))
                        state = post(RUN + "/snapshot")
                        seq = [s["seq"] for s in state["sources"]]
                        finished = [s["finished"] for s in state["sources"]]
                        check(
                            (seq == state["checkpoint_seq"]) == published,
                            (seq, state["checkpoint_seq"]),
                        )
                        if fault == "after-defer":
                            check(sum(finished) == 1, finished)
                        if published:
                            check(all(finished), finished)
                        cuts.append(
                            dict(accepted=seq, saved=state["checkpoint_seq"], finished=finished)
                        )
                        if lose_writer:
                            process.kill()
                            process.communicate(timeout=10)
                            check(
                                process.returncode == -signal.SIGKILL,
                                "producer did not die by SIGKILL",
                            )
                    else:
                        check(process.returncode == 0, ("producer failed", process.returncode))
                        producer = json.loads(process.communicate()[0])
                        if crashes:
                            check(
                                proxy.duplicates == 1 and proxy.dropped_finish,
                                "retry not exercised",
                            )
                        else:
                            # This fixed fixture has no exposure or aligned cuts.
                            # Only the synchronous finish should advance the generation.
                            staged = lanes - 1 if fault == "coalesced" else 0
                            expected = [0] * staged + [1] * (lanes - staged) + [0] * staged
                            check(
                                [f["after"] - f["before"] for f in proxy.finishes] == expected,
                                proxy.finishes,
                            )
                            check(
                                [f["deferred"] for f in proxy.finishes]
                                == [True] * staged + [False] * lanes,
                                proxy.finishes,
                            )

                        checkpoint(post, budget)
                        result = verify(post, origin, count, crash=not published, legacy=not budget)
                        if not crashes:
                            result["finishes"] = proxy.finishes
                        if budget:
                            check((producer["replayed_batches"] == 0) == published, producer)
                            check(producer["verified_request_rows"] == count, producer)
        finally:
            if process and process.poll() is None:
                process.kill()
                process.communicate()

        # A fresh reader must recover the sealed rows without duplicates.
        with server(db, root, timeout=60) as post:
            seen = set()
            for offset in range(0, count, 20_000):
                start = origin + offset // 200 * 1000
                raw = post(
                    RUN + "/query",
                    dict(
                        table="requests_raw", start_us=start, end_us=start + 100_000, limit=20_001
                    ),
                )
                for row in raw["rows"]:
                    i = row[6] - 1
                    check(0 <= i < count and i not in seen, ("invalid or duplicate ordinal", i))
                    check(row[0] == origin + i // 200 * 1000 and row[11] == 1 + i % 101, row)
                    seen.add(i)
            check(len(seen) == result["rows"], len(seen))
            check(sum(i + 1 for i in seen) == result["ordinal_sum"], result)
            check(sum(i % 101 + 1 for i in seen) == result["elapsed_ms_sum"], result)
            check(
                post(RUN + "/snapshot")["run_complete"] == published, "coverage changed on reopen"
            )
        return dict(cuts=cuts, duplicate_acks=proxy.duplicates, producer=producer, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server")
    parser.add_argument("writer")
    parser.add_argument("--baseline", nargs=2, metavar=("OLD_SERVER", "OLD_WRITER"))
    parser.add_argument(
        "--baseline-replay",
        action="store_true",
        help="include matching replay budgets on the baseline pair",
    )
    parser.add_argument("--replay-only", action="store_true", help="omit replay-off timings")
    parser.add_argument(
        "--finish-crashes",
        action="store_true",
        help="probe four-lane publication counts and interrupt deferred and published finishes",
    )
    parser.add_argument("--runtime", choices=["native", "docker"], default="native")
    parser.add_argument("--lanes", nargs="+", type=int, choices=range(1, 5), default=[1, 4])
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--rounds", type=int, default=3, help="zero for crashes only")
    parser.add_argument("--replay-bytes", type=int, default=64 << 20)
    parser.add_argument(
        "--pressure-bytes",
        type=int,
        default=0,
        help="also time a tighter replay budget to exercise checkpoint backpressure",
    )
    parser.add_argument("--skip-crashes", action="store_true")
    args = parser.parse_args()
    if args.replay_bytes <= 0 or args.rows <= 0 or args.rounds < 0 or args.pressure_bytes < 0:
        parser.error("positive rows and replay bytes required, rounds must be non-negative")
    if args.baseline_replay and not args.baseline:
        parser.error("--baseline-replay requires --baseline")
    if args.finish_crashes and (args.skip_crashes or 4 not in args.lanes):
        parser.error("--finish-crashes needs crash tests and four lanes")
    server, store = (
        (docker_serve, docker_volume)
        if args.runtime == "docker"
        else (serve, tempfile.TemporaryDirectory)
    )
    cases = [
        ("off", args.server, args.writer, 0),
        ("replay", args.server, args.writer, args.replay_bytes),
    ]
    if args.baseline:
        cases.insert(0, ("current", *args.baseline, 0))
    if args.baseline_replay:
        cases.insert(-1, ("current-replay", *args.baseline, args.replay_bytes))
    if args.pressure_bytes:
        if args.baseline_replay:
            cases.append(("current-pressure", *args.baseline, args.pressure_bytes))
        cases.append(("pressure", args.server, args.writer, args.pressure_bytes))
    timing = [case for case in cases if case[3] or not args.replay_only]
    for lanes in args.lanes:
        for iteration in range(args.rounds):
            # Identical sample timestamps across each paired round keep block
            # boundaries and the fixture's compressibility comparable.
            start = int(time.time()) - args.rows // 200_000 - 2
            # Keep each old/new replay pair adjacent and alternate its order.
            order = reversed(timing) if args.baseline_replay and iteration % 2 else timing
            for name, db, writer, budget in order:
                result = timed(server, store, db, writer, lanes, args.rows, budget, start=start)
                if name.endswith("pressure"):
                    check(
                        result["producer"]["replay_checkpoints"] > 0,
                        "pressure budget too large for row count",
                    )
                print(
                    json.dumps(
                        dict(
                            runtime=args.runtime,
                            lanes=lanes,
                            mode=name,
                            round=iteration + 1,
                            budget=budget,
                            **result,
                        )
                    ),
                    flush=True,
                )
            if not args.baseline_replay:
                timing.append(timing.pop(0))
        if not args.skip_crashes:
            faults = [
                (*case, "before-finish") for case in cases if not case[0].endswith("pressure")
            ]
            if lanes == 1:
                faults.append(
                    ("producer-lost", args.server, args.writer, args.replay_bytes, "before-finish")
                )
            if lanes == 4 and args.finish_crashes:
                # Also run each writer without faults through the proxy to
                # isolate per-finish publications from the overall timed counts.
                if args.baseline_replay:
                    faults.append(("current-probe", *args.baseline, args.replay_bytes, "serial"))
                faults.append(("probe", args.server, args.writer, args.replay_bytes, "coalesced"))
                for fault in ("after-defer", "after-publish"):
                    faults.append((fault, args.server, args.writer, args.replay_bytes, fault))
            for name, db, writer, budget, fault in faults:
                lose_writer = name == "producer-lost"
                crashes = 2 if lanes == 1 and budget and not lose_writer else 1
                if name.endswith("probe"):
                    crashes = 0
                result = crash_trial(
                    server,
                    store,
                    db,
                    writer,
                    lanes,
                    327_680,
                    budget,
                    crashes,
                    lose_writer=lose_writer,
                    fault=fault,
                )
                print(
                    json.dumps(
                        dict(
                            runtime=args.runtime,
                            lanes=lanes,
                            mode=name,
                            crashes=crashes,
                            budget=budget,
                            **result,
                        )
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
