import json
import random
import shutil
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from lab import B, Lab, T, batch, emit, keyed, root

N = int(sys.argv[1])
db = Lab(sys.argv[2], True)
db.create()
emit("start", batches=N, stats=db.stats())
ref = [None] * N
rng = random.Random(286)
stop = threading.Event()


def write(i):
    data, expect = (keyed if sys.argv[3:] == ["--ids"] else batch)(i)
    while not stop.is_set():
        code, r = db.request("append", data)
        if code == 429:
            time.sleep(0.01)
            continue
        if code != 200 or not r.get("durable"):
            raise RuntimeError((i, code, r))
        ref[i] = expect
        return


pool = ThreadPoolExecutor(4)
start = time.monotonic()
cpu = db.stats()["cpu"]
last = 0
peak = 0
live = 0
try:
    for j in range(0, N, 100):
        assert shutil.disk_usage(root).free > 18 * 2**30
        jobs = [pool.submit(write, i) for i in range(j, min(j + 100, N))]
        while True:
            stats = db.stats()
            peak = max(peak, stats["anon"])
            if all(t.done() for t in jobs):
                break
            if j and time.monotonic() - last > 0.75:
                last = time.monotonic()
                i = rng.randrange(j) if live % 3 else j - 1
                a, b = T + i * B, T + (i + 1) * B
                if live % 2:
                    q = dict(
                        sql=f"SELECT count(*),sum(failed),sum(response_time),sum(response_size) FROM samples WHERE time >= {a} AND time < {b}"
                    )
                    rows = db.post("sql", q)["rows"]
                else:
                    rows = db.post(
                        "aggregate",
                        dict(
                            table="samples",
                            start=a,
                            end=b,
                            interval=10**15,
                            aggregates=[
                                ["count", "*"],
                                ["sum", "failed"],
                                ["sum", "response_time"],
                                ["sum", "response_size"],
                            ],
                            use_rollups=False,
                        ),
                    )["rows"]
                assert len(rows) == 1 and rows[0][-4:] == [10000] + ref[i][:3], (
                    i,
                    rows,
                    ref[i],
                )
                emit(
                    "live", i=i, sql=bool(live % 2), ms=(time.monotonic() - last) * 1000
                )
                live += 1
            time.sleep(0.05)
        for t in jobs:
            t.result()
        if j % 1000 == 0 or j + 100 >= N:
            emit(
                "progress",
                rows=min(j + 100, N) * 10000,
                seconds=time.monotonic() - start,
                peak_anon=peak,
                stats=stats,
                live=live,
            )
finally:
    stop.set()
    pool.shutdown()
assert all(ref)
emit(
    "acked",
    rows=N * 10000,
    seconds=time.monotonic() - start,
    server_cpu=db.stats()["cpu"] - cpu,
    client_cpu=time.process_time(),
    peak_anon=peak,
    stats=db.stats(),
    live=live,
    totals=[sum(x) for x in zip(*ref)],
)
with open(db.key + ".ref", "x") as f:
    json.dump(ref, f)
db.kill()
db.start()
emit("reopened", stats=db.stats())
db.post("flush", {})
emit("flushed", stats=db.stats())
