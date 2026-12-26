"""Measure the real bt-writer-db checkpoint_replay example against disposable DBs.

Run with SERVER WRITER [--baseline OLD_SERVER OLD_WRITER] [--runtime docker].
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


def prepare(post, writer, port, lanes, count, budget, *, crash=False):
    tokens = [secrets.token_hex(24) for _ in range(lanes)]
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


def timed(server, store, db, writer, lanes, count, budget):
    with store() as root, server(db, root, timeout=60) as post:
        origin, cmd, env = prepare(post, writer, post.port, lanes, count, budget)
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
        if finish and proxy.stage == 0:
            # The live producer has observed every batch ACK. Lose the finish
            # request and kill the DB before it can persist the tail.
            proxy.kill_now = True
            return
        with closing(http.client.HTTPConnection("127.0.0.1", proxy.post.port, timeout=30)) as conn:
            conn.request("POST", self.path, body, dict(self.headers))
            response = conn.getresponse()
            data = response.read()
        if response.status == 200 and ingest:
            ack = json.loads(data)
            if ack.get("duplicate"):
                proxy.duplicates += 1
            if not proxy.prefix:
                proxy.prefix = proxy.post(RUN + "/checkpoint", {"compact": True})["checkpoint_seq"]
                # Lose an accepted ACK and require an idempotent retry.
                return
            if 0 < proxy.stage < proxy.crashes:
                # Interrupt recovery after the first replayed frame.
                proxy.kill_now = True
        if response.status == 200 and finish and not proxy.dropped_finish:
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


def crash_trial(server, store, db, writer, lanes, count, budget, crashes, *, lose_writer=False):
    with store() as root, HTTPServer(("127.0.0.1", 0), Forward) as proxy:
        proxy.timeout = 0.1
        proxy.prefix = None
        proxy.duplicates = 0
        proxy.dropped_finish = False
        proxy.crashes = crashes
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
                        # Reject a test that failed to roll back any accepted data.
                        cut = cuts[-1]
                        restored = recovered["checkpoint_seq"]
                        check(
                            recovered["recovered"]
                            and sum(restored) < sum(cut["accepted"])
                            and all(
                                lo <= n <= hi
                                for lo, n, hi in zip(
                                    cut["saved"], restored, cut["accepted"], strict=True
                                )
                            ),
                            (cut, restored),
                        )
                        cut["restored"] = restored
                        if lose_writer:
                            return replacement_trial(post, cmd, env, origin, count, cuts)
                    while not proxy.kill_now and process.poll() is None:
                        check(time.monotonic() < deadline, "producer timeout")
                        proxy.handle_request()
                    if kill:
                        check(proxy.kill_now, ("producer exited before kill", process.poll()))
                        state = post(RUN + "/snapshot")
                        seq = [s["seq"] for s in state["sources"]]
                        check(sum(seq) > sum(state["checkpoint_seq"]), "no uncheckpointed tail")
                        cuts.append(dict(accepted=seq, saved=state["checkpoint_seq"]))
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
                        check(proxy.duplicates == 1 and proxy.dropped_finish, "retry not exercised")
                        checkpoint(post, budget)
                        result = verify(post, origin, count, crash=True, legacy=not budget)
                        if budget:
                            check(producer["replayed_batches"] > 0, producer)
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
            check(not post(RUN + "/snapshot")["run_complete"], "unknown gap lost on reopen")
        return dict(cuts=cuts, duplicate_acks=proxy.duplicates, producer=producer, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server")
    parser.add_argument("writer")
    parser.add_argument("--baseline", nargs=2, metavar=("OLD_SERVER", "OLD_WRITER"))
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
    if args.pressure_bytes:
        cases.append(("pressure", args.server, args.writer, args.pressure_bytes))
    for lanes in args.lanes:
        for iteration in range(args.rounds):
            for name, db, writer, budget in cases:
                result = timed(server, store, db, writer, lanes, args.rows, budget)
                if name == "pressure":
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
            cases.append(cases.pop(0))
        if not args.skip_crashes:
            if lanes == 1:
                result = crash_trial(
                    server,
                    store,
                    args.server,
                    args.writer,
                    lanes,
                    327_680,
                    args.replay_bytes,
                    1,
                    lose_writer=True,
                )
                print(
                    json.dumps(
                        dict(
                            runtime=args.runtime,
                            lanes=lanes,
                            mode="producer-lost",
                            crashes=1,
                            budget=args.replay_bytes,
                            **result,
                        )
                    ),
                    flush=True,
                )
            for name, db, writer, budget in cases:
                if name == "pressure":
                    continue
                crashes = 2 if lanes == 1 and budget else 1
                result = crash_trial(server, store, db, writer, lanes, 327_680, budget, crashes)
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
