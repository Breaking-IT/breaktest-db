"""Accelerated native-run comparison. Python 3.14+, local release binaries only."""

import argparse
from compression import zstd
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
from pathlib import Path
import resource
import subprocess
import struct
import tempfile
import time
from roundtrip import ADMIN, PRODUCER, RUN, serve

SECOND = 1_000_000
TOKENS = [PRODUCER, PRODUCER[::-1]]


def cell(x):
    return struct.pack(">i", -1) if x is None else struct.pack(">i", len(x)) + x


def template(source, spike):
    def integer(x):
        return struct.pack(">i", x)

    rows = []
    for i in range(50):
        failed = source == 0 and i == 0
        rt = (900 if spike else 20) + (i * 13 + source) % 70
        suffix = [
            b"demo",
            b"east" if source else b"west",
            None,
            f"page-{i%4}".encode(),
            bytes([not failed]),
            integer(5),
            integer(20),
            b"503" if failed else b"200",
            integer(0),
            integer(1),
            integer(rt),
        ]
        rows.append(b"".join(map(cell, suffix)))
    return rows


TEMPLATES = {(s, p): template(s, p) for s in range(4) for p in (False, True)}


def batch(minute, source):
    buf = bytearray(
        b"--b\r\nX-Table: public.requests_raw\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n"
        + bytes(9)
    )
    for sec in range(minute * 60, minute * 60 + 60):
        for i, suffix in enumerate(TEMPLATES[source, sec % 600 == 599]):
            buf.extend(struct.pack(">hiq", 12, 8, sec * SECOND + i * 20000 + source))
            buf.extend(suffix)
    buf.extend(
        b"\xff\xff\r\n--b\r\nX-Table: public.transactions\r\nX-Format: binary\r\n\r\nPGCOPY\n\xff\r\n"
        + bytes(9)
    )
    for sec in range(minute * 60, minute * 60 + 60):
        buf.extend(struct.pack(">hiq", 8, 8, sec * SECOND + source))
        fields = [
            b"demo",
            b"east" if source else b"west",
            b"search" if source else b"login",
            bytes([sec % 100 != 0]),
            struct.pack(">i", 5),
            struct.pack(">i", 20),
            struct.pack(">i", 900 if sec % 600 == 599 else 20 + sec % 31),
        ]
        buf.extend(b"".join(map(cell, fields)))
    buf.extend(b"\xff\xff\r\n--b--\r\n")
    return zstd.compress(
        buf,
        options={
            zstd.CompressionParameter.compression_level: 1,
            zstd.CompressionParameter.window_log: 18,
        },
    )


def call(post, op, body, token=ADMIN, headers=None):
    if not isinstance(body, bytes):
        body = json.dumps(body).encode()
    conn = http.client.HTTPConnection("127.0.0.1", post.port, timeout=600)
    start = time.perf_counter()
    try:
        conn.request(
            "POST",
            RUN + "/" + op,
            body,
            {
                "Authorization": "Bearer " + token,
                "Content-Type": "application/json",
                **(headers or {}),
            },
        )
        response = conn.getresponse()
        raw = response.read()
        ms = round((time.perf_counter() - start) * 1000, 3)
        if response.status != 200:
            raise RuntimeError(op, response.status, raw[:200])
        return ms, json.loads(raw)
    finally:
        conn.close()


def run(binary, hours, block_seconds, restart, crash_profile=None, retirement=False):
    tokens = TOKENS.copy()
    if crash_profile:
        tokens.extend(
            hashlib.sha256((PRODUCER + str(i)).encode()).hexdigest() for i in (2, 3)
        )
    producer_hours = 3 * hours + 1 if crash_profile else 2 * hours
    started = time.monotonic()
    result = dict(
        hours=hours,
        block_seconds=block_seconds,
        restart=restart,
        requests=producer_hours * 180000,
        transactions=producer_hours * 3600,
        live={},
    )
    with tempfile.TemporaryDirectory() as root:
        path = Path(root) / "demo" / "data"
        with ExitStack() as servers:
            post = servers.enter_context(serve(binary, root, crash=restart))
            config = dict(
                run_id="demo",
                source_tokens=tokens,
                origin_us=0,
                block_seconds=block_seconds,
            )
            if crash_profile:
                profile = json.loads(crash_profile.read_text())
                settings = profile["settings"]
                settings.pop("producer_timeout_ms", None)
                settings.update(block_seconds=block_seconds, grace_ms=20)
                if retirement:
                    settings.update(producer_timeout_ms=3000)
                config.pop("block_seconds")
                post("/profiles/create", dict(config, profile=profile))
            else:
                post("/runs/create", config)
            inc = post(RUN + "/hello", {}, TOKENS[0])["incarnation"]
            writes = []
            for minute in range(hours * 60):
                sec = 60 * (minute + 1)
                if minute == 60 and crash_profile:
                    # No more traffic from source 3, including no finish barrier.
                    tokens.pop()
                if crash_profile and 60 <= minute < 64:
                    # Keep sending real batches on the surviving lanes during the timeout.
                    time.sleep(0.9)
                if retirement and minute == 63:
                    snap = post(RUN + "/snapshot", {})
                    assert [
                        i for i, s in enumerate(snap["sources"]) if s["retired"]
                    ] == [3]
                    assert snap["gaps"][0]["min_second"] == 3600
                    assert snap["gaps"][0]["retirement_frontier"] > 3600
                for source, token in enumerate(tokens):
                    headers = {
                        "X-Incarnation": inc,
                        "X-Sequence": str(minute + 1),
                        "X-Watermark-Us": str(sec * SECOND),
                        "Content-Type": "multipart/mixed; boundary=b",
                    }
                    writes.append(
                        call(
                            post, "ingest/batch", batch(minute, source), token, headers
                        )[0]
                    )
                writes.append(call(post, "checkpoint", {"compact": True})[0])
                if sec % 3600 or sec // 3600 not in (1, 6, 12, hours):
                    continue
                if crash_profile:
                    time.sleep(0.15)
                    post(RUN + "/checkpoint", {"compact": True})
                rate = 50 * len(tokens)
                q = dict(
                    table="requests_aggregated_1s",
                    start_us=0,
                    end_us=sec * SECOND,
                    metrics_bucket_us=120 * SECOND,
                    correct_connect=True,
                )

                def view(_):
                    ms, data = call(post, "query", q)
                    rows = data["rows"]
                    assert len(rows) == sec // 120 and all(
                        row[1] == (24000 if crash_profile and i < 30 else rate * 120)
                        for i, row in enumerate(rows)
                    )
                    return ms, hashlib.sha256(json.dumps(rows).encode()).hexdigest()

                first, digest = view(0)
                with ThreadPoolExecutor(4) as viewers:
                    concurrent = list(viewers.map(view, range(4)))
                assert all(x[1] == digest for x in concurrent)
                zoom, z = call(
                    post,
                    "query",
                    dict(q, start_us=(sec - 300) * SECOND, metrics_bucket_us=SECOND),
                )
                assert len(z["rows"]) == 300 and all(
                    row[1] == rate for row in z["rows"]
                )
                assert float(z["rows"][-1][2]) >= 900
                tx_query = dict(
                    table="transaction_live",
                    start_us=0,
                    end_us=sec * SECOND,
                    bucket_us=120 * SECOND,
                )
                tx_ms, tx = call(post, "query", tx_query)
                assert len(tx["rows"]) == sec // 60 and all(
                    count
                    == 120
                    * (
                        1
                        if name == "login" or not crash_profile
                        else 3
                        if t < 3600 * SECOND
                        else 2
                    )
                    for t, name, count, *_ in tx["rows"]
                )
                assert sum(r[2] for r in tx["rows"]) == sec * len(tokens) + (
                    3600 if crash_profile and sec > 3600 else 0
                )
                hist_ms, hist = call(
                    post,
                    "query",
                    dict(
                        table="window_statistics",
                        source="requests",
                        start_us=(sec - 300) * SECOND,
                        end_us=sec * SECOND,
                    ),
                )
                assert (
                    sum(r[2] for r in hist["rows"]) == 300 * rate
                    and sum(r[3] for r in hist["rows"]) == 300
                )
                assert sum(n for r in hist["rows"] for t, n in r[4] if t >= 900) == rate
                files = list(path.iterdir())
                hour = dict(
                    rss_kib=int(
                        subprocess.check_output(
                            ["ps", "-o", "rss=", "-p", str(post.pid)]
                        )
                    ),
                    first_ms=first,
                    viewers_ms=[x[0] for x in concurrent],
                    zoom_ms=zoom,
                    tx_ms=tx_ms,
                    tx_digest=hashlib.sha256(
                        json.dumps(tx["rows"]).encode()
                    ).hexdigest(),
                    hist_ms=hist_ms,
                    hist_digest=hashlib.sha256(
                        json.dumps(hist["rows"]).encode()
                    ).hexdigest(),
                    digest=digest,
                    zoom_digest=hashlib.sha256(
                        json.dumps(z["rows"]).encode()
                    ).hexdigest(),
                    live_bytes=sum(p.stat().st_size for p in files if p.is_file()),
                    checkpoint_bytes=sum(
                        p.stat().st_size for p in files if p.name.startswith("delta-")
                    ),
                )
                result["live"][str(sec // 3600)] = hour
                print(sec // 3600, hour, flush=True)
            result["write_rpc_seconds"] = round(sum(writes) / 1000, 3)
            if restart:
                # The child belongs to this disposable temporary directory.
                servers.close()
                post = servers.enter_context(serve(binary, root))
                result["restart_chart_ms"], recovered = view(0)
                assert recovered == digest
                assert call(post, "query", tx_query)[1]["rows"] == tx["rows"]
                for token in tokens:
                    inc = post(
                        RUN + "/hello",
                        dict(
                            clock_contract="sample-end-monotonic-v1",
                            source_clock_us=sec * SECOND,
                        ),
                        token,
                    )["incarnation"]
            for token in tokens:
                call(
                    post,
                    "finish",
                    b"",
                    token,
                    {"X-Incarnation": inc, "X-Sequence": str(minute + 1)},
                )
            result["seal_ms"], coverage = call(
                post,
                "finalize",
                {
                    "coverage_only": True,
                    "allow_incomplete": bool(crash_profile and not retirement),
                },
            )
            if crash_profile:
                assert not coverage["run_complete"]
                result["coverage"] = coverage
                if retirement:
                    assert len(coverage["gaps"]) == 1
                    assert coverage["gaps"][0]["source"] == 3
            elif restart:
                assert not coverage["run_complete"] and coverage["gaps"]
            else:
                assert coverage["run_complete"]
            result["sealed_bytes"] = sum(
                f.stat().st_size for f in path.iterdir() if f.is_file()
            )
        with serve(binary, root) as post:
            result["open_ms"], bounds = call(post, "query", {"table": "summary_bounds"})
            assert (
                bounds["total_requests"] == producer_hours * 180000
                and bounds["total_errors"] == hours * 3600
            ), bounds
            result["saved_ms"], saved = view(0)
            assert saved == digest
            if retirement:
                reopened = post(RUN + "/snapshot", {"coverage_only": True})
                assert (
                    reopened["gaps"] == coverage["gaps"]
                    and not reopened["run_complete"]
                )
            result["saved_tx_ms"], saved_tx = call(post, "query", tx_query)
            assert saved_tx["rows"] == tx["rows"]
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        result["child_cpu_seconds"] = round(usage.ru_utime + usage.ru_stime, 3)
        result["elapsed_seconds"] = round(time.monotonic() - started, 3)
        return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--hours", type=int, default=24)
    p.add_argument("--block-seconds", type=int, default=300, choices=[1, 5, 10, 300])
    p.add_argument(
        "--restart",
        action="store_true",
        help="Kill and recover the test server after the final live checkpoint",
    )
    p.add_argument(
        "--compare",
        type=Path,
        help="Require identical result rows to an earlier report",
    )
    p.add_argument(
        "--crash-profile",
        type=Path,
        help="Four producers, lose #4 at 1h. Supply the application run-profile.json",
    )
    p.add_argument(
        "--retirement",
        action="store_true",
        help="Enable producer timeout in crash simulation",
    )
    args = p.parse_args()
    if args.crash_profile and (args.hours < 2 or args.restart):
        p.error("Crash scenario requires at least two hours and no server restart")
    if args.retirement and not args.crash_profile:
        p.error("Retirement needs --crash-profile")
    if not __debug__ or args.hours <= 0:
        p.error("requires enabled assertions and a positive duration")
    report = run(
        args.binary.resolve(),
        args.hours,
        args.block_seconds,
        args.restart,
        args.crash_profile,
        args.retirement,
    )
    if args.compare:
        baseline = json.loads(args.compare.read_text())
        assert baseline["live"].keys() == report["live"].keys()
        for hour, metrics in report["live"].items():
            for key in ["digest", "zoom_digest", "hist_digest", "tx_digest"]:
                assert metrics[key] == baseline["live"][hour][key], (hour, key)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print({k: v for k, v in report.items() if k != "live"})
