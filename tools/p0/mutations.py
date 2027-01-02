"""Read warm groups across atomic mutation boundaries. SQLite supplies old and new states."""

import json
import random
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from check import source, verify
from lab import B, Lab, T, batch, emit


def exercise(db, cycles):
    n = 50
    rng = random.Random(243)
    db.create()
    for i in range(n):
        assert db.post("append", batch(i)[0])["durable"]
    db.post("flush", {})
    sql = "SELECT sampler_name,count(*),sum(response_time),sum(response_size) FROM samples GROUP BY sampler_name"
    native = dict(
        table="samples",
        start=T,
        end=T + n * B,
        interval=10**15,
        group_by=["sampler_name"],
        aggregates=[["count", "*"], ["sum", "response_time"], ["sum", "response_size"]],
        use_rollups=False,
    )
    con = source(0, n)

    def truth():
        return sorted(list(x) for x in con.execute(sql))

    def read(mode):
        if mode == 0:
            return sorted(db.post("sql", dict(sql=sql))["rows"])
        return sorted(
            row[1:]
            for row in db.post("aggregate", dict(native, use_block_stats=mode == 1))[
                "rows"
            ]
        )

    checked = 0

    def stable(expected):
        nonlocal checked
        for mode in [1, 0, 2, 1]:
            verify(read(mode), expected, mode)
            checked += 1

    def overlap(before, after, operation):
        nonlocal checked
        barrier = threading.Barrier(4)

        def reader(mode):
            barrier.wait(timeout=10)
            return [read(mode) for _ in range(3)]

        jobs = [pool.submit(reader, i) for i in range(3)]
        barrier.wait(timeout=10)
        result = operation()
        for job in jobs:
            for snapshot in job.result():
                assert snapshot == before or snapshot == after, (
                    snapshot,
                    before,
                    after,
                )
                checked += 1
        stable(after)
        return result

    with ThreadPoolExecutor(3) as pool:
        state = truth()
        stable(state)
        for step in range(cycles):
            i = rng.randrange(0, n - 10)
            lo, hi = T + i * B + 431, T + (i + 10) * B - 2999
            label = "api%02d" % rng.randrange(20)
            con.execute(
                "DELETE FROM samples WHERE time>=? AND time<? AND sampler_name=?",
                (lo, hi, label),
            )
            removed = con.execute("SELECT changes()").fetchone()[0]
            preview = db.post(
                "delete",
                dict(
                    tables=["samples"],
                    filters=[["sampler_name", "eq", label]],
                    start=lo,
                    end=hi,
                    dry_run=True,
                ),
            )
            assert preview["total"] == removed and removed > 0, (removed, preview)
            confirm = dict(dry_run=False, confirmation=preview["confirmation"])
            target = truth()
            overlap(state, target, lambda: db.post("delete", confirm))
            state = target
            rows = json.loads(batch(i)[0])["rows"][:4096]
            for row in rows:
                row[4] = label
                row[0] += 1
                row[-1] += step + 1
            rng.shuffle(rows)
            con.executemany("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", rows)
            target = truth()
            result = overlap(
                state,
                target,
                lambda: db.post("append", dict(table="samples", rows=rows)),
            )
            assert result["durable"]
            state = target
            if step % 2 == 0:
                db.post("flush", {})
            else:
                db.kill()
                db.start()
            stable(state)
            db.post("delete", confirm)
            stable(state)
            db.post("flush", {})
            emit(
                "mutation",
                step=step,
                deleted=removed,
                rows=sum(r[1] for r in state),
                checked=checked,
                stats=db.stats(),
            )
    db.kill()
    db.start()
    stable(state)
    con.close()
    emit("mutations_verified", steps=cycles, checked=checked)


if __name__ == "__main__":
    db = Lab(sys.argv[1], True)
    exercise(db, int(sys.argv[2]))
    db.remove()
