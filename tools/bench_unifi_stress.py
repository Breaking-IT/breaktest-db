"""Replay anonymized UniFi observations with concurrent queries and crash recovery.

Only the loopback child launched in a new temporary directory receives writes,
deletions or signals. Input layout matches bench_dataset_tags.py. Requires a
tagged server with continuous calendar storage and durable append support.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import statistics
import subprocess
import tempfile
from time import perf_counter

from bench_dataset_tags import STEP, TABLE, ROUTE, check, load, profile
from roundtrip import serve

BATCH = 4096


def batches(rows, offset):
    for i in range(0, len(rows), BATCH):
        yield json.dumps({"table": TABLE, "rows": [[r[0] + offset, *r[1:]]
                          for r in rows[i:i+BATCH]]}, separators=(",", ":")).encode()


def rss_kib(post):
    return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(post.pid)]))


def count(post, start, end, expected, raw=False):
    data = post(ROUTE + "aggregate", dict(table=TABLE, start=start, end=end,
                aggregates=[["count", "*"]], use_rollups=not raw, interval=end-start))
    actual = sum(row[-1] for row in data["rows"])
    if actual != expected:
        raise ValueError(f"expected {expected} rows, found {actual}")


def dashboard(start, end, device, tagged):
    prefix = "tag." if tagged else ""
    return dict(table=TABLE, start=start, end=end, interval=STEP, group_by=[prefix + "port_idx"],
                filters=[[prefix + "device_name", "eq", device]],
                aggregates=[["count", "*"], ["avg", "poe_power"],
                            ["sum", "rx_bytes"], ["sum", "tx_bytes"]])


def replay(binary, rows, repeats, readers, payloads, tagged=True):
    start = min(r[0] for r in rows) // STEP * STEP
    span = (max(r[0] for r in rows) // STEP + 1) * STEP - start
    end = start + span * repeats
    device = min(r[1] for r in rows if r[4] is not None)
    config = profile(tagged)
    config["settings"]["durable_writes"] = True
    latencies = []
    sizes = []
    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root, crash=True) as post:
            post(ROUTE + "create", config)
            for data in payloads[0]:
                post(ROUTE + "append", data)
            post(ROUTE + "flush")
            sizes.append(rss_kib(post))

            def read(index):
                # Query the preceding complete window while the writer appends
                # the next one. Check each group independently outside its timer.
                offset = index * span
                query = dashboard(start + offset, start + offset + span, device, tagged)
                before = perf_counter()
                result = post(ROUTE + "aggregate", query)
                elapsed = 1000 * (perf_counter() - before)
                shifted = [[t - offset, *values] for t, *values in result["rows"]]
                check(rows, shifted, device)
                return elapsed

            before = perf_counter()
            write_s = 0
            with ThreadPoolExecutor(max_workers=readers) as pool:
                for index in range(1, repeats):
                    reads = [pool.submit(read, index-1) for _ in range(readers)]
                    begin = perf_counter()
                    for data in payloads[index]:
                        post(ROUTE + "append", data)
                    # Leave the last window in the WAL at process death.
                    if index != repeats - 1:
                        post(ROUTE + "flush")
                    write_s += perf_counter() - begin
                    latencies.extend(f.result() for f in reads)
                    sizes.append(rss_kib(post))
            wall_s = perf_counter() - before
            count(post, start, end, repeats * len(rows))
        store_bytes = sum(f.stat().st_size for f in Path(root, ".datasets").rglob("*") if f.is_file())

        before = perf_counter()
        with serve(binary, root) as post:
            count(post, start, end, repeats * len(rows), raw=True)
            restart_ms = 1000 * (perf_counter() - before)
            # Retire the oldest copy while another writer posts a new one.
            request = dict(tables=[TABLE], end=start+span, dry_run=True, include_rollups=True)
            preview = post(ROUTE + "delete", request)
            if preview["total"] != len(rows):
                raise ValueError("unexpected retention scope")
            execute = dict(dry_run=False, confirmation=preview["confirmation"])
            with ThreadPoolExecutor(max_workers=1) as pool:
                deletion = pool.submit(post, ROUTE + "delete", execute)
                for data in payloads[-1]:
                    post(ROUTE + "append", data)
                if deletion.result()["total"] != len(rows):
                    raise ValueError("retention accounting mismatch")
            post(ROUTE + "flush")
            count(post, start, start + span, 0)
            count(post, start, end + span, repeats * len(rows))

        with serve(binary, root) as post:
            if post(ROUTE + "delete", execute)["total"] != len(rows):
                raise ValueError("retention retry mismatch")
            for raw in (False, True):
                count(post, start, start + span, 0, raw)
                count(post, start, end + span, repeats * len(rows), raw)
                for index in (repeats-1, repeats):
                    offset = index * span
                    query = dashboard(start+offset, start+offset+span, device, tagged)
                    result = post(ROUTE + "aggregate", dict(query, use_rollups=not raw))
                    check(rows, [[t-offset, *v] for t, *v in result["rows"]], device)

    timed = (repeats - 1) * len(rows)
    return dict(timed_rows=timed, rows_per_s=round(timed/write_s), wall_rows_per_s=round(timed/wall_s),
                queries=len(latencies), median_read_ms=round(statistics.median(latencies), 3),
                max_read_ms=round(max(latencies), 3), initial_rss_kib=sizes[0], peak_rss_kib=max(sizes),
                crash_store_bytes=store_bytes, restart_and_count_ms=round(restart_ms, 3),
                recovered_rows=repeats*len(rows), retired_rows=len(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv")
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--copies", type=int, default=14)
    parser.add_argument("--readers", type=int, default=2)
    parser.add_argument("--legacy-schema", action="store_true",
                        help="Omit tag aliases on both servers for v0.4.0 comparisons")
    args = parser.parse_args()
    if args.rounds < 1 or args.copies < 2 or args.readers < 1:
        parser.error("need at least one round, two copies and a reader")
    rows = load(args.csv)
    span = (max(r[0] for r in rows) // STEP + 1 - min(r[0] for r in rows) // STEP) * STEP
    payloads = [list(batches(rows, span * i)) for i in range(args.copies+1)]
    builds = [("baseline", args.baseline), ("candidate", args.candidate)]
    for i in range(args.rounds):
        for name, binary in builds:
            result = replay(binary, rows, args.copies, args.readers, payloads, not args.legacy_schema)
            print(json.dumps(dict(build=name, round=i+1, tagged=not args.legacy_schema, **result)), flush=True)
        builds.reverse()


if __name__ == "__main__":
    main()
