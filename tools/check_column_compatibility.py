"""Cross-version JSON and BTC crash, replay and clean rollback check.

Usage: python3 tools/check_column_compatibility.py /path/to/v040 /path/to/new

Both binaries run only in fresh temporary stores. Never point an older
reader at a store with pending binary WAL. Recover and flush on the new
writer first. The legacy profile has no explicit tag declaration.
Use Python 3.14+ or install the zstandard module for BTC2 compression.
"""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import struct
import tempfile
from unittest.mock import patch

from bench_unifi_columns import ROUTE, STEP, encode, exact, grouped, profile, read_rows
from roundtrip import serve

START = STEP * 5_600_000
COUNT = 1024


def samples(window):
    """Cover null and empty text, UTF-8, int32, float64 and >53-bit counters."""
    return [[START + window*STEP + i*100_000, ["switch", "étage"][i % 2],
             [1, 2, 3, 2147483647][i % 4], ["", "auto", None, "A\nB"][i % 4],
             None if i % 5 == 0 else (i-50) / 8,
             None if i % 7 == 0 else (1 << 53) + i,
             None if i % 3 == 0 else (1 << 46) - i] for i in range(COUNT)]


@contextmanager
def writer(binary, root, direct=False, crash=True):
    with patch.dict(os.environ, {"BREAKTEST_DB_DIRECT_COMMIT": "1" if direct else "0",
                                 "BREAKTEST_DB_WAL_GROUP": "0"}):
        with serve(binary, root, crash=crash) as post:
            yield post


def append(post, rows, wire):
    body = encode(rows, wire)
    content = "application/json" if wire == "json" else "application/octet-stream"
    ack = post(ROUTE+"append", body, **{"Content-Type": content})
    if ack.get("accepted") != len(rows) or ack.get("durable") is not True:
        raise ValueError(f"{wire} append was not acknowledged as durable")


def verify(post, rows, pending):
    status = post(ROUTE+"status")
    if status["pending_rows"] != pending or status.get("error"):
        raise ValueError(f"expected {pending} pending rows, got {status['pending_rows']}")
    end = START + 4*STEP
    exact(rows, read_rows(post, START, end))
    if not pending:
        grouped(post, rows, START, end, False, 0)


def logs(root, magic=None):
    files = list(Path(root, ".datasets").rglob("write-*.wal"))
    expected = 0 if magic is None else 1
    if len(files) != expected:
        raise ValueError(f"expected {expected} WAL files, got {len(files)}")
    if magic and not files[0].read_bytes()[32:].startswith(magic):
        raise ValueError(f"expected WAL type {magic!r} after checksum")


def scenario(old, new, direct):
    config = profile(False)
    config["settings"]["durable_writes"] = True
    rows = samples(0)
    with tempfile.TemporaryDirectory() as root:
        # Legacy acknowledged JSON remains pending when the child is killed.
        with writer(old, root) as post:
            post(ROUTE+"create", config)
            append(post, rows, "json")
            verify(post, rows, COUNT)
        logs(root, b"{")

        # A direct writer checkpoints inherited WAL before accepting new data.
        with writer(new, root, direct) as post:
            verify(post, rows, 0 if direct else COUNT)
            if direct:
                logs(root)
                append(post, samples(1), "plain")
                rows += samples(1)
                verify(post, rows, 0)
            post(ROUTE+"flush")
            verify(post, rows, 0)
        logs(root)

        # Switch back to WAL and kill with an unflushed BTC2 acknowledgement.
        with writer(new, root) as post:
            verify(post, rows, 0)
            append(post, samples(2), "zstd")
            rows += samples(2)
            verify(post, rows, COUNT)
        logs(root, b"BTW\x02")

        with writer(new, root, direct, crash=False) as post:
            verify(post, rows, 0 if direct else COUNT)
            if direct:
                logs(root)
                append(post, samples(3), "zstd")
                rows += samples(3)
                verify(post, rows, 0)
            post(ROUTE+"flush")
            verify(post, rows, 0)
            logs(root)

        # Rollback follows a successful flush and clean writer shutdown.
        with writer(old, root, crash=False) as post:
            verify(post, rows, 0)
        return dict(restart="direct" if direct else "wal", recovered_rows=len(rows),
                    old_json_replay=True, btc2_replay=True, clean_rollback=True)


def group_rollback(old, new):
    """Independently exercise the grouped file spec without timing assumptions."""
    config = profile(False)
    config["settings"]["durable_writes"] = True
    rows = samples(0) + samples(1)
    with tempfile.TemporaryDirectory() as root:
        with writer(new, root) as post:
            post(ROUTE+"create", config)
            append(post, samples(0), "plain")
            append(post, samples(1), "zstd")
            verify(post, rows, 2*COUNT)

        # Build a deterministic two-entry fixture in this stopped test store.
        # The Rust tests cover production grouping with racing writers.
        first, last = sorted(Path(root, ".datasets").rglob("write-*.wal"))
        a, b = first.read_bytes(), last.read_bytes()
        header = b"BTG\x01\x02" + struct.pack("<II", len(a), len(b))
        digest = hashlib.sha256(a[:32] + b[:32] + header).digest()
        last.write_bytes(digest + header + a + b)
        first.unlink()
        logs(root, b"BTG\x01")

        # A writer with grouping disabled must replay, flush and fully retire it.
        with writer(new, root, crash=False) as post:
            verify(post, rows, 2*COUNT)
            post(ROUTE+"flush")
            verify(post, rows, 0)
        logs(root)
        with writer(old, root, crash=False) as post:
            verify(post, rows, 0)
    return dict(restart="grouped-to-wal", recovered_rows=len(rows),
                grouped_replay=True, clean_rollback=True)


def direct_catalog_rollback(old, new, delta):
    """Check that pre-delta writers refuse a pending catalog without touching it."""
    config = profile(False)
    config["settings"]["durable_writes"] = True
    rows = samples(0) + samples(1)
    magic = b"BTCONT04" if delta else b"BTCONT05"
    with tempfile.TemporaryDirectory() as root:
        with patch.dict(os.environ, {"BREAKTEST_DB_DIRECT_DELTA": "1" if delta else "0",
                                     "BREAKTEST_DB_DIRECT_ROLLUPS": "1"}):
            with writer(new, root, direct=True) as post:
                post(ROUTE+"create", config)
                append(post, samples(0), "plain")
                append(post, samples(1), "zstd")
        catalog, = Path(root, ".datasets").rglob("catalog.bt")
        before = catalog.read_bytes()
        if not before.startswith(magic):
            raise ValueError(f"expected {magic!r}")
        with writer(old, root) as post:
            try:
                post(ROUTE+"status")
            except RuntimeError as err:
                if err.args[0][1] != 503:
                    raise
            else:
                raise ValueError("older build accepted a pending catalog")
        if catalog.read_bytes() != before:
            raise ValueError("older build replaced a pending catalog")
        with writer(new, root, crash=False) as post:
            verify(post, rows, 0)
            post(ROUTE+"flush")
        if not catalog.read_bytes().startswith(b"BTCONT01"):
            raise ValueError("full checkpoint missing after drain")
        with writer(old, root, crash=False) as post:
            verify(post, rows, 0)
    return dict(catalog=magic.decode(), recovered_rows=len(rows), clean_rollback=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("v040")
    parser.add_argument("candidate")
    parser.add_argument("--direct-catalogs", action="store_true",
                        help="also check that the old build rejects uncheckpointed direct catalogs")
    parser.add_argument("--catalogs-only", action="store_true",
                        help="use a pre-delta baseline that already writes binary WAL")
    args = parser.parse_args()
    if args.catalogs_only:
        for delta in (False, True):
            print(json.dumps(direct_catalog_rollback(args.v040, args.candidate, delta)), flush=True)
        return
    for direct in (False, True):
        print(json.dumps(scenario(args.v040, args.candidate, direct)), flush=True)
    print(json.dumps(group_rollback(args.v040, args.candidate)), flush=True)
    if args.direct_catalogs:
        for delta in (False, True):
            print(json.dumps(direct_catalog_rollback(args.v040, args.candidate, delta)), flush=True)


if __name__ == "__main__":
    main()
