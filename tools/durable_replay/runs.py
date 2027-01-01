"""Alternate the same generated run across the embedded and HTTP release builds."""

import argparse
import fcntl
import json
import os
import re
import resource
import subprocess
import tempfile
from pathlib import Path

from run_profile_bench import managed


def trial(root, version, fixture, cycles):
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    with tempfile.TemporaryDirectory(dir=root, prefix="fixture-run-") as work:
        if fixture is None:
            output = subprocess.check_output(
                [root / ("emb_" + version)],
                env=dict(os.environ, TMPDIR=work),
                timeout=60,
                stderr=subprocess.PIPE,
            )
            row = json.loads(output)
        else:
            row = managed(
                root / ("http_" + version),
                fixture,
                Path(work),
                None,
                3,
                sealed_cycles=cycles,
            )
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    row["cpu_ms"] = 1000 * (
        after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
    )
    return row


def compare(root, versions, fixture, pairs, cycles=1):
    prefix = "http_" if fixture else ""
    if cycles > 1:
        prefix += f"tail{cycles}_"
    for mode in ("sql",) if cycles > 1 else ("standard", "sql"):
        names = [v for v in versions if mode == "standard" or v != "tag"]
        if mode == "sql":
            os.environ["BT_BENCH_LIVE_SQL"] = "1"
        else:
            os.environ.pop("BT_BENCH_LIVE_SQL", None)
        data = {n: [] for n in names}
        for i in range(1 + pairs):
            for name in names[:: (-1) ** i]:
                row = trial(root, name, fixture, cycles)
                if i:
                    data[name].append(row)
        name = f"bench-{prefix}{versions[-1]}_{mode}.json"
        with (root / name).open("x") as out:
            json.dump(data, out)
        for key in data[names[0]][0]:
            if key.endswith("sha256"):
                assert len({r[key] for v in data.values() for r in v}) == 1, (name, key)
        print(name, pairs, "verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate")
    parser.add_argument("--pairs", type=int, default=21)
    parser.add_argument(
        "--http-tail",
        type=int,
        default=1,
        help="Above 1, run just the HTTP SQL workload with this many passes of 40 sealed reads",
    )
    args = parser.parse_args()
    root = Path.cwd()
    if (
        not __debug__
        or not root.name.startswith("btdb-perfrun.")
        or root.stat().st_uid != os.getuid()
        or root.stat().st_mode & 0o077
    ):
        parser.error(
            "run with assertions enabled in a private btdb-perfrun.* scratch directory"
        )
    if (
        args.http_tail < 1
        or args.pairs < 1
        or not re.fullmatch("[a-z0-9_]+", args.candidate)
    ):
        parser.error("invalid candidate name or number of pairs")
    versions = ["tag", "previous", "initial", args.candidate]
    with (root / "bench.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        os.environ.update(
            BT_BENCH_AGGREGATES="1", BT_BENCH_GROUPED="1", TMPDIR=str(root)
        )
        os.environ.pop("BT_STORAGE_PROFILE", None)
        if args.http_tail == 1:
            compare(root, versions, None, args.pairs)
        with tempfile.TemporaryDirectory(dir=root, prefix="fixture-http-") as work:
            os.environ["BT_STORAGE_PROFILE"] = "1"
            subprocess.run(
                [root / "emb_initial"],
                env=dict(os.environ, BT_EXPORT_FIXTURE=work),
                check=True,
                timeout=60,
            )
            compare(root, versions, Path(work), args.pairs, args.http_tail)


if __name__ == "__main__":
    main()
