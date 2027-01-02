"""Reopen the generated load in the corrected build. Keep only one writer."""

import os
import shutil
import sys

from lab import Lab, docker, emit, root

previous = Lab(sys.argv[1])
key = sys.argv[2]
assert key.isalnum() and key.isascii() and not (root / (key + ".cfg")).exists()
assert (root / "fixed-db").is_file()
for suffix in (".ref", ".oracle"):
    src = root / (previous.key + suffix)
    assert src.stat().st_size > 0
    with src.open("rb") as r, (root / (key + suffix)).open("xb") as w:
        shutil.copyfileobj(r, w)
if docker("inspect", "-f", "{{.State.Running}}", previous.cid) == "true":
    docker("stop", "-t", "60", previous.cid)
assert docker("inspect", "-f", "{{.State.ExitCode}}", previous.cid) == "0"
# Avoid a warm host cache from the old cgroup masking actual disk reads.
# Only files belonging to this freshly generated store are eligible.
mount = root / previous.key
assert mount.is_dir() and mount.resolve() == mount
size = 0
for path in mount.rglob("*"):
    if path.is_file() and not path.is_symlink():
        with path.open("rb") as stream:
            os.fsync(stream.fileno())
            os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            size += os.fstat(stream.fileno()).st_blocks * 512
db = Lab(key, True, prior=previous)
emit("switch", disk=size, stats=db.stats())
previous.remove()
