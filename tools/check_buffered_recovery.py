"""Reconcile generated telemetry after killing a disposable buffered writer.

Run with a local server binary or a local image and --runtime docker.
This fixture retains the full source and has unique time/device/port keys.
"""

import argparse
import json
import tempfile

from bench_unifi_clients import (
    ROUTE, STEP, docker_volume, exact, frame, grouped, profile, read_rows,
    server, synthetic_rows,
)


def send(post, data):
    ack = post(ROUTE + "append", frame(data, "zstd", "bulk"),
               **{"Content-Type": "application/octet-stream"})
    if ack.get("durable") or ack["accepted"] != len(data):
        raise ValueError("unexpected buffered acknowledgement")


def check(args, root):
    rows = synthetic_rows(64)[:16384]
    start = rows[0][0]
    end = start + STEP
    with server(args, root, "buffered", True) as post:
        config = profile(True)
        config["settings"].update(durable_writes=False, flush_ms=5000,
                                  flush_rows=100000, flush_bytes=32 << 20)
        post(ROUTE + "create", config)
        send(post, rows[:12288])
        post(ROUTE + "flush")
        send(post, rows[12288:])
        if post(ROUTE + "status")["pending_rows"] != 4096:
            raise ValueError("tail flushed before crash injection")

    with server(args, root, "buffered", False) as post:
        recovered = read_rows(post, start, end)
        exact(rows[:12288], recovered)
        keys = {tuple(row[:3]) for row in recovered}
        if len(keys) != len(recovered):
            raise ValueError("non-unique fixture identity")
        missing = [row for row in rows if tuple(row[:3]) not in keys]
        send(post, missing)
        post(ROUTE + "flush")

    with server(args, root, "buffered", False) as post:
        exact(rows, read_rows(post, start, end))
        result = grouped(post, rows, start, end, True, 0, track_fallback=True)
        return dict(runtime=args.runtime, survived=len(recovered), replayed=len(missing),
                    verified=len(rows), **result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", help="native binary or local Docker image")
    parser.add_argument("--runtime", choices=["native", "docker"], default="native")
    args = parser.parse_args()
    with docker_volume() if args.runtime == "docker" else tempfile.TemporaryDirectory() as root:
        print(json.dumps(check(args, root)))
