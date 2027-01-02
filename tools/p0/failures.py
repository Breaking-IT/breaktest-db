"""Inject failures only in explicitly created disposable Docker stores."""

import concurrent.futures as futures
import http.client
import random
import subprocess
import sys
import threading
import time

from check import verify
from lab import B, Lab, T, batch, docker, emit, keyed


def counts(db, n):
    return db.post(
        "aggregate",
        dict(
            table="samples",
            start=T,
            end=T + n * B,
            interval=B,
            use_rollups=False,
            use_block_stats=False,
            aggregates=[
                ["count", "*"],
                ["sum", "failed"],
                ["sum", "response_time"],
                ["sum", "response_size"],
            ],
        ),
    )["rows"]


def validate(db, n, ack, attempt):
    rows = counts(db, n)
    ids = {(row[0] - T) // B for row in rows}
    assert ack <= ids <= attempt, (ack - ids, ids - attempt)
    truth = [[T + i * B, 10000] + batch(i)[1][:3] for i in sorted(ids)]
    verify(rows, truth, "recovered")
    return ids


def crashes(db, rounds, retry=False):
    db.create()
    rng = random.Random(8082)
    known = set()
    for r in range(rounds):
        gate = threading.Event()
        ready = threading.Event()
        lock = threading.Lock()
        ack = set()
        attempt = set()
        target = rng.randrange(16, 54)

        def write(worker):
            for j in range(worker, 128, 4):
                i = r * 128 + j
                data, _ = (keyed if retry else batch)(i)
                with lock:
                    if gate.is_set():
                        return
                    attempt.add(i)
                try:
                    response = db.post("append", data)
                except (OSError, http.client.HTTPException):
                    if gate.is_set():
                        return
                    raise
                assert response["durable"]
                with lock:
                    ack.add(i)
                    if len(ack) >= target:
                        ready.set()

        with futures.ThreadPoolExecutor(5) as pool:
            jobs = [pool.submit(write, i) for i in range(4)]
            assert ready.wait(30)
            if r % 2 == 1:

                def flush():
                    try:
                        db.post("flush", {})
                    except (OSError, http.client.HTTPException):
                        if not gate.is_set():
                            raise

                jobs.append(pool.submit(flush))
            time.sleep(rng.random() * 0.008)
            gate.set()
            db.kill()
            for j in jobs:
                j.result()
        assert len(ack) >= target and len(attempt) < 128
        db.start()
        previous = known
        known = validate(db, (r + 1) * 128, previous | ack, previous | attempt)
        recovered = len(known - previous)
        if retry:
            # Retry every attempt, including writes for which the client
            # never saw a reply. All fit inside the 128-key horizon.
            for i in sorted(attempt):
                reply = db.post("append", keyed(i)[0])
                assert reply["durable"] and reply.get("duplicate", False) == (
                    i in known
                )
            known = validate(db, (r + 1) * 128, previous | attempt, previous | attempt)
        emit(
            "crash",
            round=r,
            ack=len(ack),
            attempts=len(attempt),
            recovered=recovered,
            total=len(known),
            flush_race=r % 2 == 1,
            stats=db.stats(),
        )
    db.post("flush", {})
    db.kill()
    db.start()
    validate(db, 128 * rounds, known, known)
    emit("crash_verified", rounds=rounds, rows=len(known) * 10000)


def full(db):
    db.create()
    for i in range(5):
        assert db.post("append", batch(i)[0])["durable"]
    db.post("flush", {})
    assert db.post("append", batch(5)[0])["durable"]
    # Keep all pressure on the size-limited private tmpfs. No host fs is filled.
    assert docker(
        "inspect", "-f", '{{index .HostConfig.Tmpfs "/bench"}}', db.cid
    ).startswith("rw,size=80m,")
    p = subprocess.run(
        [
            "docker",
            "exec",
            db.cid,
            "dd",
            "if=/dev/zero",
            "of=/bench/filler",
            "bs=65536",
            "count=1300",
        ],
        capture_output=True,
        text=True,
    )
    assert p.returncode and "No space left" in p.stderr, p
    try:
        for path, data in [("append", batch(6)[0]), ("flush", {})]:
            code, body = db.request(path, data)
            emit("no_space", operation=path, status=code, body=body)
            assert code >= 400 and "space" in str(body).lower(), (code, body)
        validate(db, 7, set(range(6)), set(range(6)))
    finally:
        docker("exec", db.cid, "truncate", "-s", "0", "/bench/filler")
    db.post("flush", {})
    assert db.post("append", batch(6)[0])["durable"]
    db.post("flush", {})
    validate(db, 7, set(range(7)), set(range(7)))
    emit("space_verified", rows=70000, stats=db.stats())


if __name__ == "__main__":
    mode, key = sys.argv[1:3]
    assert mode in ("crash", "full", "retry")
    db = Lab(key, True, mode == "full")
    if mode != "full":
        crashes(db, int(sys.argv[3]), mode == "retry")
    else:
        full(db)
    db.remove()
