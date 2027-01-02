"""Exercise native v1 crash recovery, sealed rollback and v1 dataset backups.

Runs only against local child processes in temporary directories. Requires POSIX,
zstd, and the same Python version as tools/restore.py.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import tempfile

from migrate_run_columns import migrate
from restore import verify_bundle
from roundtrip import PRODUCER, RUN, batch, restore, serve


def backup(binary, root, target):
    with tempfile.TemporaryFile() as archive:
        subprocess.run(
            [binary, "backup", root, "--offline-include-host-metrics"],
            stdout=archive,
            check=True,
        )
        archive.seek(0)
        restore(archive, target)


def send(post, incarnation, sequence, body):
    return post(
        RUN + "/ingest/batch",
        body,
        PRODUCER,
        **{
            "X-Incarnation": incarnation,
            "X-Sequence": str(sequence),
            "Content-Type": "multipart/mixed; boundary=b",
            "X-Watermark-Us": str(sequence * 1_000_000),
        },
    )


def read_v1_bundle(marker, previous, candidate, expected=()):
    """Open only disposable copies of a trusted sealed run, before and after backup."""
    original = marker.read_bytes()
    bundle = json.loads(original)
    if (
        marker.name != "bundle.json"
        or bundle["format"] != "breaktest-run-bundle-v1"
        or bundle.get("storage_format_version", 1) != 1
    ):
        raise ValueError("expected a sealed version 1 bundle.json")
    run = bundle["run_id"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", run):
        raise ValueError("invalid run ID")
    verify_bundle(marker)
    start, end = bundle["origin_us"], bundle["frontier_us"]
    if end <= start:
        raise ValueError("select a historical run with a positive time range")
    checks = [
        dict(table="requests_raw", start_us=start, end_us=end, limit=200),
        dict(
            table="requests_aggregated_1s",
            start_us=start,
            end_us=min(end, start + 60_000_000),
        ),
        dict(
            table="requests_aggregated_1s",
            start_us=start,
            end_us=end,
            collapse_time=True,
            histograms=True,
            final_statistics=True,
        ),
        dict(
            table="transactions_run_aggregated",
            start_us=start,
            end_us=end,
            final_statistics=True,
        ),
        dict(table="pooled_timings"),
    ]
    with tempfile.TemporaryDirectory() as work:
        root = Path(work) / "data"
        dest = root / run
        dest.mkdir(parents=True)
        (dest / marker.name).write_bytes(original)
        for entry in bundle["files"]:
            name = entry["name"]
            path = marker.parent / name
            if (
                name != path.name
                or name in ("", "..", marker.name)
                or path.is_symlink()
            ):
                raise ValueError("expected regular files in the inventory")
            shutil.copyfile(path, dest / name)
        verify_bundle(dest / marker.name)
        baseline = None
        restored = Path(work) / "restored"
        for directory, binaries in [
            (root, [previous, candidate]),
            (restored, [candidate, previous]),
        ]:
            if directory == restored:
                backup(candidate, root, restored)
            for binary in dict.fromkeys(binaries):
                with serve(binary, directory) as post:
                    prefix = "/runs/" + run
                    assert post(prefix + "/snapshot")["sealed"]
                    for query, rows in expected:
                        assert post(prefix + "/query", query)["rows"] == rows
                    results = [post(prefix + "/query", query) for query in checks]
                    if not results[0]["rows"]:
                        raise ValueError("select a v1 run with raw request samples")
                    digest = hashlib.sha256(
                        json.dumps(results, sort_keys=True, allow_nan=False).encode()
                    ).digest()
                    if baseline is None:
                        baseline = digest
                    assert digest == baseline, "v1 query results changed"
                copied = directory / run / marker.name
                assert copied.read_bytes() == original
                verify_bundle(copied)


def check_v1(source, writer, reader, queries):
    """Recreate both v1 marker forms in disposable directories, without cached summaries."""
    for numbered in (False, True):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work) / "data"
            dest = root / "demo"
            shutil.copytree(source, dest)
            marker = dest / "bundle.json"
            bundle = json.loads(marker.read_bytes())
            packed = dest / "sealed-manifest.bin"
            data = packed.read_bytes()
            magic, count = struct.unpack_from(">8sQ", data)
            assert magic == b"BTMETA02" and count == bundle["generation"] > 0
            summary = dest / "summary-v1.json.zstd"
            summary.unlink(missing_ok=True)
            packed.unlink()
            files = [
                f
                for f in bundle["files"]
                if f["name"] not in (packed.name, summary.name)
            ]
            # V2 concatenates the compressed v1 deltas. Only split the container.
            end = 16 + 16 * count
            for i in range(count):
                offset, size = struct.unpack_from(">QQ", data, 16 + 16 * i)
                assert offset == end and size > 0
                end += size
                delta = data[offset:end]
                name = f"delta-{i:012d}.json.zstd"
                (dest / name).write_bytes(delta)
                files.append(
                    dict(
                        name=name,
                        bytes=size,
                        metadata=True,
                        sha256=hashlib.sha256(delta).hexdigest(),
                    )
                )
            assert end == len(data)
            bundle.update(format="breaktest-run-bundle-v1", files=files)
            if numbered:
                bundle["storage_format_version"] = 1
            else:
                del bundle["storage_format_version"]
            marker.write_bytes(json.dumps(bundle).encode())
            read_v1_bundle(marker, writer, reader, queries)


def check_compact_trim(root, reader, previous, query, expected):
    if previous:
        with serve(previous, root) as post:
            try:
                post(RUN + "/query", query)
            except RuntimeError as err:
                assert err.args[0][1] == 409
            else:
                raise AssertionError("legacy reader accepted a mixed v4 bundle")
    with serve(reader, root) as post:
        result = post(RUN + "/trim", dict(start_us=0, end_us=2_000_000))
        assert result["bundle"]["storage_format_version"] == 2
    with serve(previous or reader, root) as post:
        assert post(RUN + "/query", query)["rows"] == expected


def interrupted(writer, reader, profile, *, rollback=False, compact_writer=False, previous=None):
    batches = [batch(i) for i in range(2)]
    query = dict(table="requests_raw", start_us=0, end_us=2_000_000, limit=500)
    with tempfile.TemporaryDirectory() as work:
        root = Path(work) / "data"
        root.mkdir()
        config = root / "demo/config.json"
        with serve(writer, root, crash=True) as post:
            params = dict(run_id="demo", source_tokens=[PRODUCER], origin_us=0)
            if rollback:
                params["compact_request_columns"] = False
            if profile:
                created = post("/profiles/create", dict(params, profile=profile))
            else:
                created = post("/runs/create", params)
            before = config.read_bytes()
            stored = json.loads(before)
            assert stored["storage_format_version"] == (2 if compact_writer else 1)
            if compact_writer:
                assert stored["compact_request_columns"] is True
            old = created["incarnation"]
            assert send(post, old, 1, batches[0])["accepted"] == 1
            assert post(RUN + "/checkpoint", {"compact": True})["checkpoint_seq"] == [1]
            first = post(RUN + "/query", query)["rows"]
            assert len(first) == 100
            assert send(post, old, 2, batches[1])["accepted"] == 2
            expected = post(RUN + "/query", query)["rows"]
            assert len(expected) == 200 and expected[:100] == first
            assert post(RUN + "/snapshot")["checkpoint_seq"] == [1]
            # SIGKILL here, leaving one acknowledged batch beyond the checkpoint.

        with serve(reader, root) as post:
            snapshot = post(RUN + "/snapshot")
            assert snapshot["recovered"] and snapshot["checkpoint_seq"] == [1]
            assert snapshot["gaps"][0]["kind"] == "restart_unknown_tail"
            assert post(RUN + "/query", query)["rows"] == first
            hello = post(
                RUN + "/hello",
                dict(
                    clock_contract="sample-end-monotonic-v1", source_clock_us=2_000_000
                ),
                PRODUCER,
            )
            inc = hello["incarnation"]
            assert inc != old and hello["accepted_sequence"] == 1
            try:
                send(post, old, 2, batches[1])
            except RuntimeError as err:
                assert err.args[0][1] == 409
            else:
                raise AssertionError("accepted stale incarnation")
            assert send(post, inc, 2, batches[1])["duplicate"] is False
            assert send(post, inc, 2, batches[1])["duplicate"] is True
            assert post(RUN + "/query", query)["rows"] == expected
            post(
                RUN + "/finish",
                b"",
                PRODUCER,
                **{"X-Incarnation": inc, "X-Sequence": "2"},
            )
            sealed = post(RUN + "/finalize")
            assert sealed["sealed"] and not sealed["run_complete"]
            assert sealed["gaps"][0]["max_second"] == 2
            assert config.read_bytes() == before
            marker = json.loads((root / "demo/data/bundle.json").read_bytes())
            version = 4 if compact_writer else 2
            assert marker["storage_format_version"] == version
            assert marker["format"] == f"breaktest-run-bundle-v{version}"
            verified = post(RUN + "/verify")
            chart = dict(table="requests_aggregated_1s", start_us=0, end_us=2_000_000)
            series = post(RUN + "/query", chart)["rows"]
            assert sum(row[3] for row in series) == len(expected)
        restored = Path(work) / "restored"
        backup(reader, root, restored)
        for binary in dict.fromkeys([writer, reader]):
            with serve(binary, restored) as post:
                assert post(RUN + "/query", query)["rows"] == expected
                assert post(RUN + "/verify") == verified
                view = post(RUN + "/snapshot")
                assert not view["run_complete"] and view["gaps"] == sealed["gaps"]
                if compact_writer:
                    # Each server must be able to replay the mixed bundle to v2.
                    migrate(post, "demo", "old_copy" if binary == writer else "new_copy")
        if compact_writer:
            check_compact_trim(restored, reader, previous, query, expected)
            print(f"{writer} -> {reader} passed compact recovery, v4 restore, v2 migration and trim")
            return
        check_v1(
            root / "demo/data", writer, reader, [(query, expected), (chart, series)]
        )
        print(
            f"{writer} -> {reader} passed recovery, replay, coverage, v2 and reconstructed v1 restore"
        )


def generation_dataset(previous, candidate, *, legacy=False):
    """Use a historical continuous writer or an explicitly versioned bounded dataset."""
    prefix = "/datasets/fixture/"
    profile = dict(
        version=1,
        lifecycle="continuous" if legacy else "bounded",
        settings=dict(flush_ms=60000, flush_rows=500, flush_bytes=65536),
        tables=dict(meter=[["time", "timestamp_us", False], ["watts", "int32", True]]),
    )
    query = dict(table="meter", start_us=0, end_us=100)
    chart = dict(query, interval_us=100, aggregates=[["count", "*"], ["sum", "watts"]])
    with tempfile.TemporaryDirectory() as work:
        root = Path(work) / "data"
        root.mkdir()
        rows = [[1, 0], [2, None], [3, 42]]
        with serve(previous, root) as post:
            post(prefix + "create", profile)
            post(prefix + "append", dict(table="meter", rows=rows))
            post(prefix + "flush")
        (path,) = root.rglob("profile.json")
        original = path.read_bytes()
        stored = json.loads(original)
        assert not stored["settings"].get("partition")
        assert stored.get("storage_format_version", 1 if legacy else None) == 1
        for binary, more in [(candidate, [[4, -2]]), (previous, [[5, 1]])]:
            with serve(binary, root) as post:
                assert post(prefix + "query", query)["rows"] == rows
                post(prefix + "append", dict(table="meter", rows=more))
                post(prefix + "flush")
                rows.extend(more)
                assert post(prefix + "query", query)["rows"] == rows
                if binary == candidate:
                    total = sum(v for _, v in rows if v is not None)
                    assert post(prefix + "aggregate", chart)["rows"] == [
                        [0, len(rows), total]
                    ]
            assert (
                path.read_bytes() == original
                and not path.with_name("catalog.bt").exists()
            )
        restored = Path(work) / "restored"
        backup(candidate, root, restored)
        assert (restored / path.relative_to(root)).read_bytes() == original
        for binary in dict.fromkeys([previous, candidate]):
            with serve(binary, restored) as post:
                assert post(prefix + "query", query)["rows"] == rows
                if binary == candidate:
                    assert post(prefix + "aggregate", chart)["rows"] == [[0, 5, 41]]
        print(
            f"{profile['lifecycle']} generation dataset passed append, rollback and restore"
        )


def wal_dataset(writer, reader, mode):
    """Kill a durable writer before flush. Verify all cells in the other build."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from unittest.mock import patch

    prefix = "/datasets/fixture/"
    profile = dict(
        version=1,
        lifecycle="continuous",
        settings=dict(flush_ms=600000, flush_rows=1000000, flush_bytes=64 << 20,
                      durable_writes=True, partition="year"),
        tables=dict(meter=[["time", "timestamp_us", False], ["tag", "text", False],
                           ["watts", "int64", False]]),
    )
    senders, batches, size = 6, 8, 512
    # Uneven but strictly increasing gaps exercise both timestamp codecs
    # when each build flushes the other's recovered WAL.
    expected = [[i * 1000 + (i * 107) % 991, f"meter{i%37}", i * 31 - 17]
                for i in range(senders * batches * size)]
    query = dict(table="meter", start_us=0, end_us=expected[-1][0] + 1)
    with tempfile.TemporaryDirectory() as work, patch.dict(os.environ):
        root = Path(work)
        os.environ["BREAKTEST_DB_DIRECT_COMMIT"] = "0"
        if mode is None:
            os.environ.pop("BREAKTEST_DB_WAL_GROUP", None)
        else:
            os.environ["BREAKTEST_DB_WAL_GROUP"] = mode
        with serve(writer, root, crash=True) as post:
            post(prefix + "create", profile)
            barrier = Barrier(senders, timeout=30)

            def write(producer):
                for batch in range(batches):
                    start = (batch * senders + producer) * size
                    data = dict(table="meter", rows=expected[start : start + size])
                    barrier.wait()
                    result = post(prefix + "append", data)
                    assert result["durable"] and result["accepted"] == size

            with ThreadPoolExecutor(senders) as pool:
                list(pool.map(write, range(senders)))
            assert post(prefix + "status")["pending_rows"] == len(expected)
        logs = list(root.rglob("write-*.wal"))
        groups = sum(path.read_bytes()[32:36] == b"BTG\x01" for path in logs)
        assert logs and (mode != "0" or not groups)
        os.environ["BREAKTEST_DB_WAL_GROUP"] = "0"
        with serve(reader, root) as post:
            assert post(prefix + "status")["pending_rows"] == len(expected)
            assert sorted(post(prefix + "query", query)["rows"]) == expected
            post(prefix + "flush")
        assert not list(root.rglob("write-*.wal"))
        with serve(writer, root) as post:
            assert sorted(post(prefix + "query", query)["rows"]) == expected
        print(f"{writer} -> {reader} passed crash replay and reverse reopen "
              f"({len(logs)} files, {groups} grouped, {len(expected)} rows)")


def wal_in_flight(writer, reader):
    """Crash during publication. Each admitted request is all or nothing."""
    from collections import Counter
    from concurrent.futures import ThreadPoolExecutor
    from http.client import IncompleteRead
    from threading import Barrier, Condition
    from unittest.mock import patch

    path = "/datasets/pressure/"
    senders, batches, size = 6, 30, 512
    start = Barrier(senders, timeout=30)
    progress = Condition()
    acknowledged = set()
    attempted = set()
    crashing = False

    def row(t):
        return [t, f"s{t % 23}", 1000 - t]

    def write(producer):
        start.wait()
        for batch in range(producer, senders * batches, senders):
            with progress:
                if crashing:
                    return
                attempted.add(batch)
            rows = [row(t) for t in range(batch * size, (batch + 1) * size)]
            try:
                result = post(path + "append", dict(table="m", rows=rows))
            except (ConnectionError, IncompleteRead):
                if not crashing:
                    raise
                return
            assert result["durable"] and result["accepted"] == size
            with progress:
                acknowledged.add(batch)
                progress.notify_all()

    with tempfile.TemporaryDirectory() as work, patch.dict(os.environ):
        os.environ.pop("BREAKTEST_DB_WAL_GROUP", None)
        os.environ["BREAKTEST_DB_DIRECT_COMMIT"] = "0"
        root = Path(work)
        # Exit the crash context while the worker pool can still have
        # requests waiting for publication or a response on the socket.
        with ThreadPoolExecutor(senders) as pool:
            with serve(writer, root, crash=True) as post:
                post(path + "create", dict(
                    version=1, lifecycle="continuous",
                    settings=dict(flush_ms=600000, flush_rows=1000000,
                                  flush_bytes=64 << 20, durable_writes=True),
                    tables=dict(m=[["time", "timestamp_us", False], ["tag", "text", False],
                                   ["v", "int32", False]])))
                workers = [pool.submit(write, i) for i in range(senders)]
                with progress:
                    assert progress.wait_for(lambda: len(acknowledged) >= 12, 30)
                post(path + "flush")
                with progress:
                    threshold = len(acknowledged) + 10
                    assert progress.wait_for(lambda: len(acknowledged) >= threshold, 30)
                    crashing = True
            for worker in workers:
                worker.result()
        query = dict(table="m", start_us=0, end_us=senders * batches * size)
        with serve(reader, root) as post:
            recovered = sorted(post(path + "query", query)["rows"])
            counts = Counter(t // size for t, _, _ in recovered)
            assert acknowledged <= counts.keys() <= attempted
            assert all(count == size for count in counts.values())
            expected = [row(t) for i in sorted(counts) for t in range(i * size, (i + 1) * size)]
            assert recovered == expected
            post(path + "flush")
        with serve(writer, root) as post:
            assert sorted(post(path + "query", query)["rows"]) == expected
        print(f"In-flight WAL crash passed: {len(acknowledged)} acknowledged, "
              f"{len(counts)} complete batches recovered, no duplicates")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--previous", type=Path, help="earlier native v1 application pin"
    )
    parser.add_argument(
        "--legacy", type=Path, help="historical continuous generation writer"
    )
    parser.add_argument("--compact-writer", type=Path, help="v0.5.0 compact writer")
    parser.add_argument("--profile", type=Path, help="application run profile")
    parser.add_argument(
        "--v1-bundle",
        action="append",
        type=Path,
        default=[],
        help="trusted historical sealed v1 bundle.json with raw requests (repeatable)",
    )
    parser.add_argument("--dataset-wal", action="store_true",
                        help="also test mixed durable WAL replay with a group-aware pin (v0.6.0+)")
    args = parser.parse_args()
    if not __debug__ or os.name != "posix":
        parser.error("requires POSIX and enabled assertions")
    profile = json.loads(args.profile.read_bytes()) if args.profile else None
    pin = args.previous or args.binary
    for marker in args.v1_bundle:
        read_v1_bundle(marker, pin, args.binary)
        print("Historical v1 bundle passed query comparison and restore")
    if args.compact_writer:
        interrupted(
            args.compact_writer, args.binary, profile,
            compact_writer=True, previous=args.previous,
        )
    interrupted(pin, args.binary, profile)
    if pin != args.binary:
        interrupted(args.binary, pin, profile, rollback=True)
    generation_dataset(pin, args.binary)
    if args.dataset_wal:
        wal_dataset(pin, args.binary, "1")
        wal_dataset(args.binary, pin, None)
        wal_dataset(args.binary, pin, "0")
        wal_in_flight(args.binary, pin)
    if args.legacy:
        generation_dataset(args.legacy, args.binary, legacy=True)
