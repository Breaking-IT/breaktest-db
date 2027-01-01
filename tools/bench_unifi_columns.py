"""Compare v0.4.0 with current JSON and schema-directed UniFi append paths.

Replay an anonymized 24-hour CSV from bench_dataset_tags.py. Only disposable
loopback servers receive requests. Inputs are pre-encoded. The HTTP timer
includes the final explicit flush. Each case then checks recovery on restart.
Compressed BTC uses Python 3.14+ compression.zstd or the zstandard package.

Example: python3 tools/bench_unifi_columns.py ports.csv v040 candidate \
  --modes buffered wal direct --formats json plain zstd --rounds 5 --reads 5
"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
from statistics import median
import struct
import tempfile
from time import perf_counter
from unittest.mock import patch

from bench_dataset_tags import ROUTE, STEP, TABLE, check, load, profile
from roundtrip import serve

SCHEMA = profile(False)["tables"][TABLE]
PACK = {"int32": ">i", "int64": ">q", "float64": ">d"}


def columns(rows):
    """Single-table binary column payload without magic or compression."""
    name = TABLE.encode()
    body = bytearray(bytes([len(name)]) + name + struct.pack("<I", len(rows)))
    previous = 0
    for row in rows:
        body.extend(struct.pack("<q", row[0] - previous))
        previous = row[0]
    for i, (_, kind, nullable) in enumerate(SCHEMA[1:], 1):
        values = bytearray()
        for row in rows:
            value = row[i]
            if value is None:
                if not nullable:
                    raise ValueError(f"missing required column {i}")
                body.extend(struct.pack("<I", 0xffffffff))
                continue
            cell = value.encode() if kind == "text" else struct.pack(PACK[kind], value)
            if nullable or kind == "text":
                body.extend(struct.pack("<I", len(cell)))
            values.extend(cell)
        body.extend(values)
    return bytes(body)


def encode(rows, wire, encoder=columns):
    if wire == "json":
        return json.dumps(dict(table=TABLE, rows=rows), separators=(",", ":")).encode()
    data = encoder(rows)
    if wire == "plain":
        return b"BTC\x01" + data
    try:
        from compression import zstd
    except ImportError:
        import zstandard
        compressed = zstandard.ZstdCompressor(level=1).compress(data)
    else:
        compressed = zstd.compress(data, level=1)
    return b"BTC\x02" + compressed


def read_rows(post, start, end):
    return post(ROUTE + "query", dict(table=TABLE, start=start, end=end,
                                     columns=[c[0] for c in SCHEMA]))["rows"]


def exact(rows, recovered):
    if Counter(map(tuple, rows)) != Counter(map(tuple, recovered)):
        raise ValueError(f"raw row mismatch, expected {len(rows)}, got {len(recovered)}")


def grouped(post, rows, start, end, tagged, reads, *, track_fallback=False):
    device = min(r[1] for r in rows if r[4] is not None)
    prefix = "tag." if tagged else ""
    result = {}
    for raw, name in [(True, "raw_ms"), (False, "rollup_ms")]:
        query = dict(table=TABLE, start=start, end=end, interval=STEP, use_rollups=not raw,
                     group_by=[prefix+"port_idx"], filters=[[prefix+"device_name", "eq", device]],
                     aggregates=[["count", "*"], ["avg", "poe_power"],
                                 ["sum", "rx_bytes"], ["sum", "tx_bytes"]])
        reply = post(ROUTE+"aggregate", dict(query, explain=True))
        plan = reply["plan"]
        # Overlapping grouped fragments may require exact floating-point
        # replay over more than 64 ranges. Keep checking all returned values.
        fallback = (not raw and track_fallback and plan.get("full_raw_fallback")
                    and plan.get("replayed_buckets", 0) > 0 and plan["interval"] is None
                    and plan["summary_blocks"] > 0 and plan["raw_blocks"] > 0)
        if track_fallback and not raw:
            result.update(full_raw_fallback=bool(fallback),
                          replayed_buckets=plan["replayed_buckets"],
                          raw_blocks=plan["raw_blocks"], summary_blocks=plan["summary_blocks"])
        if not fallback and plan["interval"] != (None if raw else STEP):
            raise ValueError("unexpected rollup selection")
        check(rows, reply["rows"], device)
        result["groups"] = len(reply["rows"])
        times = []
        for _ in range(reads):
            before = perf_counter()
            answer = post(ROUTE+"aggregate", query)
            times.append((perf_counter()-before)*1000)
            if answer["rows"] != reply["rows"]:
                raise ValueError("inconsistent grouped read")
        if times:
            result[name] = round(median(times), 3)
    return result


def replay(binary, build, tagged, wire, mode, rows, payloads, size, reads):
    start = rows[0][0] // STEP * STEP
    end = (rows[-1][0] // STEP + 1) * STEP
    span = end - start
    durable = mode != "buffered"
    config = profile(tagged)
    config["settings"]["durable_writes"] = durable
    content = "application/json" if wire == "json" else "application/octet-stream"

    def append(data, n):
        ack = post(ROUTE+"append", data, **{"Content-Type": content})
        if ack["accepted"] != n or bool(ack.get("durable")) != durable:
            raise ValueError("unexpected acknowledgement")

    record = dict(build=build, tagged=tagged, wire=wire, mode=mode, rows=len(rows),
                  batches=len(payloads), wire_bytes=sum(map(len, payloads)))
    direct = mode == "direct"
    with patch.dict(os.environ, {"BREAKTEST_DB_DIRECT_COMMIT": "1" if direct else "0"}), \
            tempfile.TemporaryDirectory() as root:
        with serve(binary, root, crash=True) as post:
            post(ROUTE+"create", config)
            before = perf_counter()
            for i, data in enumerate(payloads):
                append(data, min(size, len(rows)-i*size))
            written = perf_counter()
            post(ROUTE+"flush")
            finished = perf_counter()
            files = [p for p in Path(root, ".datasets").rglob("*") if p.is_file()]
            record.update(rows_per_s=round(len(rows)/(finished-before)),
                          ack_rows_per_s=round(len(rows)/(written-before)),
                          flush_ms=round((finished-written)*1000, 3),
                          store_bytes=sum(p.stat().st_size for p in files))
            exact(rows, read_rows(post, start, end))
            record.update(grouped(post, rows, start, end, tagged, reads))
            # The extra batch is outside the throughput, storage and query
            # measurements. A buffered acknowledgement alone is not durable.
            tail = []
            if durable:
                tail = [[t+span, *rest] for t, *rest in rows[:size]]
                append(encode(tail, wire), len(tail))
            pending = post(ROUTE+"status")["pending_rows"]
            if pending != (len(tail) if mode == "wal" else 0):
                raise ValueError(f"unexpected pending count in {mode} mode: {pending}")
            record["pending_at_crash"] = pending
        before = perf_counter()
        with serve(binary, root) as post:
            # Opening the dataset replays any pending durable batch.
            post(ROUTE+"status")
            record["restart_open_ms"] = round((perf_counter()-before)*1000, 3)
            exact(rows, read_rows(post, start, end))
            exact(tail, read_rows(post, end, end+span))
            grouped(post, rows, start, end, tagged, 0)
            record["recovered_rows"] = len(rows)+len(tail)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv")
    parser.add_argument("baseline", help="v0.4.0 release binary")
    parser.add_argument("candidate")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--reads", type=int, default=5)
    parser.add_argument("--batch", type=int, default=4096)
    parser.add_argument("--limit", type=int, help="first N rows, for smoke tests")
    parser.add_argument("--modes", nargs="+", choices=["buffered", "wal", "direct"],
                        default=["buffered", "wal"])
    parser.add_argument("--formats", nargs="+", choices=["json", "plain", "zstd"],
                        default=["json", "zstd"])
    args = parser.parse_args()
    if not 1 <= args.batch <= 65536 or min(args.reads, args.rounds) < 1 or args.limit is not None and args.limit < 1:
        parser.error("use positive counts and a batch of at most 65536")
    rows = load(args.csv)[:args.limit]
    if not 1 <= len(rows) <= 100000 or not any(r[4] is not None for r in rows):
        parser.error("need 1–100000 rows with at least one PoE reading")
    rows.sort(key=lambda r: r[0])
    payloads = {wire: [encode(rows[i:i+args.batch], wire) for i in range(0, len(rows), args.batch)]
                for wire in args.formats}
    cases = []
    for mode in args.modes:
        if "json" in args.formats:
            if mode != "direct":
                cases.append((args.baseline, "v040", False, "json", mode))
            cases.append((args.candidate, "candidate", False, "json", mode))
        cases.extend((args.candidate, "candidate", True, wire, mode) for wire in args.formats)
    for i in range(args.rounds):
        for binary, build, tagged, wire, mode in cases:
            result = replay(binary, build, tagged, wire, mode, rows, payloads[wire], args.batch, args.reads)
            print(json.dumps(dict(round=i+1, **result)), flush=True)
        cases = cases[1:] + cases[:1]


if __name__ == "__main__":
    main()
