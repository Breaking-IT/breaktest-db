"""Measure batching and concurrent HTTP sends with a private UniFi CSV or generated telemetry.

Examples (one disposable server per combination):
  python3 tools/bench_unifi_clients.py ports.csv ./breaktest-db --batches 4096 16384 --writers 1 4
  python3 tools/bench_unifi_clients.py ports.csv bt-durable:baseline --runtime docker --copies 4

  python3 tools/bench_unifi_clients.py ./breaktest-db --synthetic-series 16384 --copies 2

Every mode explicitly flushes the timed data. For durable modes, send another
untimed burst and kill the server before another explicit flush. Every row
must return on reopen. Buffered runs check only the flushed rows.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
import http.client
from itertools import product
import json
import math
import os
from pathlib import Path
import subprocess
from threading import Barrier
from statistics import median
import struct
import tempfile
from time import perf_counter, process_time, sleep
from unittest.mock import patch

from bench_unifi_columns import (PACK, ROUTE, SCHEMA, STEP, TABLE, columns, encode,
                                 exact, grouped, load, profile, read_rows)
from docker_bench import delta, docker_serve, docker_volume, snapshot, stored_bytes
from roundtrip import ADMIN, serve


DIRECT_FLAGS = ("delta", "rollups", "accumulate")


def synthetic_rows(series):
    """Cycle through all series in one five-minute window, 64 ports per device."""
    rows = []
    start = 1_735_689_600_000_000  # 2025-01-01 UTC
    for i in range(65_536):
        sample, sid = divmod(i, series)
        device, port = divmod(sid, 64)
        # Interleaved keys, intermittent nulls, counters above 2**53, and
        # exactly representable power values for independent sum checks.
        tick = start + i * STEP // 65_536
        rows.append([tick, f"edge-{device:05}", port,
                     (None, "auto", "manual")[sid % 3],
                     None if i % 23 == 0 else ((sid * 37 + sample) % 512) / 8,
                     None if i % 31 == 0 else (1 << 53) + sid * 100_000 + sample * 97,
                     None if i % 17 == 0 else sid * 30_000 + sample * 47])
    return rows


def packed(rows):
    """Same BTC cells as columns(), bulk-pack each numeric column in one call."""
    name = TABLE.encode()
    out = bytearray(struct.pack(f"<B{len(name)}sI", len(name), name, len(rows)))
    ticks, *values = zip(*rows)
    out.extend(struct.pack(f"<{len(rows)}q", ticks[0],
                           *(b-a for a, b in zip(ticks, ticks[1:]))))
    for (_, kind, nullable), data in zip(SCHEMA[1:], values):
        if kind == "text":
            cells = [None if x is None else x.encode() for x in data]
            if not nullable and None in cells:
                raise ValueError("null in required text column")
            out.extend(struct.pack(f"<{len(rows)}I",
                                   *(0xffffffff if x is None else len(x) for x in cells)))
            out.extend(b"".join(x for x in cells if x is not None))
        else:
            fmt = PACK[kind]
            if nullable:
                width = struct.calcsize(fmt)
                out.extend(struct.pack(f"<{len(rows)}I",
                                       *(0xffffffff if x is None else width for x in data)))
                data = [x for x in data if x is not None]
            out.extend(struct.pack(f">{len(data)}{fmt[-1]}", *data))
    return bytes(out)


def frame(rows, wire, encoder):
    return encode(rows, wire, packed if encoder == "bulk" else columns)


@contextmanager
def server(args, root, mode, crash):
    env = {"BREAKTEST_DB_DIRECT_COMMIT": str(int(mode.startswith("direct"))),
           "BREAKTEST_DB_DIRECT_SYNC": "serial" if mode == "direct-serial" else "parallel",
           "BREAKTEST_DB_WAL_GROUP": str(int(mode == "grouped"))}
    if mode.startswith("direct"):
        for flag in DIRECT_FLAGS:
            if getattr(args, flag, None) is not None:
                env["BREAKTEST_DB_DIRECT_" + flag.upper()] = getattr(args, flag)
    if args.runtime == "docker":
        with docker_serve(args.server, root, env=env, crash=crash) as post:
            yield post
    else:
        with patch.dict(os.environ, env), serve(args.server, root, crash=crash, timeout=60) as post:
            yield post


def write(post, batches, connection, content, durable, barrier):
    """One HTTP client per worker. Only explicit backlog refusals are retried."""
    latencies = []
    retries = 0
    headers = {"Content-Type": content, "Authorization": "Bearer " + ADMIN,
               "Connection": "keep-alive" if connection == "reuse" else "close"}
    client = http.client.HTTPConnection("127.0.0.1", post.port, timeout=60)
    try:
        barrier.wait()
        for data, n in batches:
            start = perf_counter()
            for attempt in range(25):
                client.request("POST", ROUTE+"append", data, headers)
                response = client.getresponse()
                reply = json.loads(response.read())
                if response.status == 200:
                    if reply.get("accepted") != n or bool(reply.get("durable")) != durable:
                        raise ValueError("incorrect count or durability acknowledgement")
                    break
                if response.status != 429 or attempt == 24:
                    raise RuntimeError(response.status, reply)
                retries += 1
                sleep(.001 * 2**min(4, attempt))
            latencies.append((perf_counter()-start)*1000)
    finally:
        client.close()
    return latencies, retries


def send(pool, clients, post, batches, connection, content, durable):
    barrier = Barrier(clients, timeout=15)
    jobs = [pool.submit(write, post, batches[i::clients], connection, content, durable, barrier)
            for i in range(clients)]
    return [job.result() for job in jobs]


def wal_files(post, root):
    if hasattr(post, "container"):
        return len(subprocess.check_output(
            ["docker", "exec", post.container, "find", "/data/.datasets", "-name",
             "write-*.wal", "-printf", "."], timeout=30))
    return len(list(Path(root, ".datasets").rglob("write-*.wal")))


def trial(args, rows, batch, writers, wire, mode, connection, encoder):
    start = rows[0][0]//STEP * STEP
    span = (rows[-1][0]//STEP + 1)*STEP - start
    end = start + span*args.copies
    durable = mode != "buffered"
    tagged = not args.legacy_schema
    config = profile(tagged)
    config["settings"]["durable_writes"] = durable
    content = "application/json" if wire == "json" else "application/octet-stream"

    def shifted(index):
        return rows if not index else [[t+index*span, *rest] for t, *rest in rows]

    # Populate older calendar partitions outside the timer. Reuse a short
    # prefix, anchored in the middle of each month to avoid boundary splits.
    history = []
    months = getattr(args, "history_months", 0)
    if months:
        dt = datetime.fromtimestamp(start // 1_000_000, timezone.utc)
        for offset in range(months, 0, -1):
            year, month = divmod(dt.year * 12 + dt.month - 1 - offset, 12)
            base = int(datetime(year, month + 1, 15, tzinfo=timezone.utc).timestamp()) * 1_000_000
            history.extend([base + tick - rows[0][0], *rest] for tick, *rest in rows[:1024])
        if history[0][0] < 0 or history[-1][0] >= start:
            raise ValueError("history seed is outside the available time range")

    def verify(post):
        if history:
            exact(history, read_rows(post, history[0][0], start))
        for i in range(args.copies):
            lo = start + span*i
            exact(shifted(i), read_rows(post, lo, lo+span))

    # Prepare the exact same stream for each sender count, including batches
    # crossing a replay boundary. Keep the final partial batch.
    data = [row for i in range(args.copies) for row in shifted(i)]
    n = len(data)
    begin = perf_counter()
    batches = [(frame(data[i:i+batch], wire, encoder), min(n-i, batch)) for i in range(0, n, batch)]
    encode_s = perf_counter()-begin
    del data
    clients = min(writers, len(batches))
    burst = min(clients, len(rows)) if durable else 0
    burst_size = min(batch, 4096, len(rows)//burst) if burst else 0
    tail = shifted(args.copies)[:burst*burst_size] if durable else []

    with docker_volume() if args.runtime == "docker" else tempfile.TemporaryDirectory() as root:
        with server(args, root, mode, True) as post:
            post(ROUTE+"create", config)
            if history:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    seed = [(frame(history[i:i+4096], wire, encoder), len(history[i:i+4096]))
                            for i in range(0, len(history), 4096)]
                    send(pool, 1, post, seed, connection, content, durable)
                post(ROUTE+"flush")
                initial_size = stored_bytes(post, ".datasets", root=root)
                generations = post(ROUTE+"status")["generations"]
            with ThreadPoolExecutor(max_workers=clients) as pool:
                initial = snapshot(post)
                cpu = process_time()
                before = perf_counter()
                parts = send(pool, clients, post, batches, connection, content, durable)
                ack = perf_counter()
                post(ROUTE+"flush")
                flushed = perf_counter()
                client_s = process_time() - cpu
                counters = delta(initial, snapshot(post))
            latencies = sorted(x for times, _ in parts for x in times)
            record = dict(runtime=args.runtime, build=args.build, mode=mode, wire=wire, tagged=tagged,
                          batch=batch, batches=len(batches), connection=connection, encoder=encoder,
                          writers=writers, active_writers=clients, rows=n, copies=args.copies,
                          retries=sum(retries for _, retries in parts), wire_bytes=sum(len(b) for b, _ in batches),
                          encode_ms=round(encode_s*1000, 3), client_send_cpu_ms=round(client_s*1000, 3),
                          ack_rows_per_s=round(n/(ack-before)), rows_per_s=round(n/(flushed-before)),
                          encode_and_send_rows_per_s=round(n/(encode_s+flushed-before)),
                          median_ack_ms=round(median(latencies), 3),
                          p95_ack_ms=round(latencies[math.ceil(.95*len(latencies))-1], 3),
                          flush_ms=round((flushed-ack)*1000, 3),
                          store_bytes=stored_bytes(post, ".datasets", root=root), **counters)
            verify(post)
            record["publications"] = post(ROUTE+"status")["generations"]
            if getattr(args, "synthetic_series", None):
                record["synthetic_series"] = args.synthetic_series
            if history:
                record.update(history_months=months, history_rows=len(history),
                              initial_store_bytes=initial_size)
                record["publications"] -= generations
            if mode.startswith("direct"):
                for flag in DIRECT_FLAGS:
                    if getattr(args, flag, None) is not None:
                        record[flag] = int(getattr(args, flag))
            record.update(grouped(post, rows, start, start+span, tagged, args.reads, track_fallback=True))
            if durable:
                extra = [(frame(tail[i:i+burst_size], wire, encoder), burst_size)
                         for i in range(0, len(tail), burst_size)]
                with ThreadPoolExecutor(max_workers=burst) as pool:
                    send(pool, burst, post, extra, connection, content, True)
            pending = post(ROUTE+"status")["pending_rows"]
            if pending != (len(tail) if mode in ("wal", "grouped") else 0):
                raise ValueError(f"{mode} has unexpected pending count {pending}")
            record.update(pending_at_crash=pending, crash_writes=burst,
                          wal_files_at_crash=wal_files(post, root))
        restart = perf_counter()
        with server(args, root, mode, False) as post:
            post(ROUTE+"status")
            record["restart_open_ms"] = round(1000*(perf_counter()-restart), 3)
            verify(post)
            exact(tail, read_rows(post, end, end+span))
            grouped(post, rows, start, start+span, tagged, 0, track_fallback=True)
            record["recovered_rows"] = n + len(tail) + len(history)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", nargs="?", help="anonymized export, omit with --synthetic-series")
    parser.add_argument("--synthetic-series", type=int, help="generate 65,536 rows across 1–65,536 series")
    parser.add_argument("server", help="native binary or local Docker image")
    parser.add_argument("--runtime", choices=["native", "docker"], default="native")
    parser.add_argument("--build", default="candidate")
    parser.add_argument("--previous-direct", help="pair serial direct trials with this older binary or image")
    parser.add_argument("--current-direct", metavar="PATH_OR_IMAGE",
                        help="include the current direct build with delta catalogs and consolidated rollups")
    parser.add_argument("--accumulate", choices=["0", "1"], help="override ingestion-time rollup accumulation on the candidate")
    parser.add_argument("--delta", choices=["0", "1"], help="override incremental direct catalogs on the candidate")
    parser.add_argument("--rollups", choices=["0", "1"], help="override direct rollup consolidation on the candidate")
    parser.add_argument("--history-months", type=int, default=0,
                        help="seed 0-48 previous calendar months with up to 1024 rows each")
    parser.add_argument("--legacy-schema", action="store_true")
    parser.add_argument("--limit", type=int, help="first N rows, for smoke tests")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--reads", type=int, default=3)
    parser.add_argument("--copies", type=int, default=1)
    parser.add_argument("--batches", nargs="+", type=int, default=[4096, 16384, 50000])
    parser.add_argument("--writers", nargs="+", type=int, default=[1, 4])
    parser.add_argument("--modes", nargs="+", choices=["buffered", "wal", "grouped", "direct", "direct-serial"], default=["wal", "direct"])
    parser.add_argument("--formats", nargs="+", choices=["json", "plain", "zstd"], default=["zstd"])
    parser.add_argument("--connections", nargs="+", choices=["reuse", "close"], default=["reuse"])
    parser.add_argument("--encoders", nargs="+", choices=["bulk", "reference"], default=["bulk"])
    args = parser.parse_args()
    if not 0 <= args.history_months <= 48:
        parser.error("--history-months must be between 0 and 48")
    if min(args.rounds, args.reads, args.copies, *args.batches, *args.writers) <= 0 \
            or max(args.batches) > 65536 or (args.limit is not None and args.limit < 1):
        parser.error("positive counts and batch <= 65536 required")
    if args.synthetic_series is not None:
        if args.csv or args.limit or not 1 <= args.synthetic_series <= 65_536:
            parser.error("--synthetic-series requires 1–65,536, without CSV or --limit")
        rows = synthetic_rows(args.synthetic_series)
    elif args.csv:
        rows = sorted(load(args.csv)[:args.limit], key=lambda r: r[0])
    else:
        parser.error("provide a CSV or --synthetic-series")
    if len(rows) > 100000 or not any(r[4] is not None for r in rows):
        parser.error("need 1–100000 rows with at least one PoE reading")
    if "bulk" in args.encoders and packed(rows) != columns(rows):
        raise ValueError("bulk encoder disagrees with reference")
    cases = list(product(args.batches, args.writers, args.formats, args.modes,
                         args.connections, args.encoders))
    paired = []
    for case in cases:
        if case[3] == "direct-serial" and args.previous_direct:
            previous = argparse.Namespace(**vars(args))
            previous.server, previous.build = args.previous_direct, "previous"
            previous.delta = previous.rollups = previous.accumulate = "0"
            paired.append((previous, case))
        if case[3].startswith("direct") and args.current_direct:
            current = argparse.Namespace(**vars(args))
            current.server, current.build = args.current_direct, "current"
            current.delta, current.rollups, current.accumulate = "1", "1", "0"
            paired.append((current, case))
        paired.append((args, case))
    cases = paired
    for i in range(args.rounds):
        for run, case in cases:
            print(json.dumps(dict(round=i+1, **trial(run, rows, *case))), flush=True)
        # Reverse alternate rounds to avoid always giving one binary a warm host.
        cases.reverse()


if __name__ == "__main__":
    main()
