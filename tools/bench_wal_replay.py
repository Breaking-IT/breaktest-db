"""Run one 100M Zstd test using the archived transport-100m driver.

See docs/durable-performance.md for the pinned package, fixture and Docker
setup. Only use a trusted local copy of the archived Python driver. It creates
its own server and volume. The archive is deliberately kept separate.
"""

import argparse
import os
from pathlib import Path
import runpy
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("image")
    parser.add_argument(
        "mode", choices=["buffered", "wal", "grouped", "direct", "direct-serial"]
    )
    parser.add_argument(
        "--full-reads", action="store_true", help="Also run the post-load scan suite"
    )
    args = parser.parse_args()
    package = args.package.resolve(strict=True)
    os.environ.update(
        FIXTURE_LIB=str(args.fixture.resolve(strict=True)),
        BT_BENCH_IMAGE=args.image,
        REPLAY_MEMORY_MIB="4096",
        BT_DATASET_BATCH="50000",
    )
    os.chdir(package)
    sys.path.insert(0, str(package))
    import scale_request_stores as replay

    replay.stores["bt"][3].extend(
        [
            "BREAKTEST_DB_DIRECT_COMMIT=" + str(int(args.mode.startswith("direct"))),
            "BREAKTEST_DB_DIRECT_SYNC="
            + ("serial" if args.mode == "direct-serial" else "parallel"),
            "BREAKTEST_DB_WAL_GROUP=" + str(int(args.mode == "grouped")),
        ]
    )
    if not args.full_reads:
        # Keep the timed live reads, raw and summary phases, sync and storage.
        replay.Server.reads = lambda self: None
    original = replay.Server.emit
    invalid = []

    def emit(server, phase, **values):
        if phase == "samples":
            live = values["live"]
            if not live or any(not row[-1] for row in live):
                invalid.append(phase)
        original(server, phase, **values)

    replay.Server.emit = emit
    sys.argv = ["bench.py", "zstd", "off" if args.mode == "buffered" else "on"]
    runpy.run_path("bench.py", run_name="__main__")
    if invalid:
        raise ValueError("Missing or incorrect live dashboard results")


if __name__ == "__main__":
    main()
