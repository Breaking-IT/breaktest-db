"""Simulate a truncated WAL only on a brand new disposable store."""

import sys

from failures import validate
from lab import Lab, batch, emit, root

db = Lab(sys.argv[1], True)
db.create()
for i in range(3):
    assert db.post("append", batch(i)[0])["durable"]
db.kill()
mount = root / db.key
logs = sorted(mount.rglob("write-*.wal"))
assert len(logs) == 3
wal = logs[-1]
assert not wal.is_symlink() and wal.resolve().is_relative_to(mount)
backup = root / (db.key + ".intact")
wal.rename(backup)
try:
    with wal.open("xb") as f:
        f.write(backup.read_bytes()[:-19])
    db.start()
    for path, payload in [
        ("status", {}),
        ("sql", dict(sql="SELECT count(*) FROM samples")),
        ("append", batch(3)[0]),
    ]:
        status, body = db.request(path, payload)
        emit("torn", path=path, status=status, error=str(body.get("error"))[:120])
        if path != "status":
            assert status >= 400, body
    db.kill()
    assert wal.read_bytes() == backup.read_bytes()[:-19]
    backup.replace(wal)
    db.start()
    validate(db, 4, set(range(3)), set(range(3)))
    emit("restored", rows=30000)
finally:
    db.remove()
