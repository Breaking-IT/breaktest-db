"""Restore a trusted BreakTest DB tar backup to a new directory. Python 3.12+."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import tarfile


def verify_bundle(marker):
    bundle = json.loads(marker.read_bytes())
    if bundle.get("sealed") is not True or bundle.get("format") not in {
        "breaktest-run-bundle-v1", "breaktest-run-bundle-v2", "breaktest-run-bundle-v3",
        "breaktest-run-bundle-v4", "breaktest-run-bundle-v5"
    }:
        raise ValueError(f"Unknown or unsealed bundle: {marker}")
    version = bundle.get("storage_format_version", 1)
    if type(version) is not int or bundle["format"] != f"breaktest-run-bundle-v{version}":
        raise ValueError(f"Bundle format mismatch: {marker}")
    names = set()
    for entry in bundle["files"]:
        name = entry["name"]
        if not name or Path(name).name != name or name in names or name in ("..", marker.name):
            raise ValueError(f"Invalid inventory in {marker}")
        names.add(name)
        path = marker.parent / name
        if not path.is_file() or path.stat().st_size != entry["bytes"]:
            raise ValueError(f"Missing or incomplete file: {path}")
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != entry["sha256"]:
                raise ValueError(f"Checksum mismatch: {path}")
    if "manifest.json" not in names:
        raise ValueError(f"Missing manifest in {marker}")


def restore(archive, dest):
    # Never merge into an existing store. On failure retain the isolated copy for inspection.
    dest.mkdir(mode=0o700)
    with tarfile.open(fileobj=archive) as tar:
        seen = set()
        for member in tar:
            name = member.name
            if (not (member.isfile() or member.isdir()) or name in seen
                    or Path(name).is_absolute() or ".." in Path(name).parts
                    or Path(name).as_posix() != name or name == "."):
                raise ValueError(f"Unexpected member: {name}")
            seen.add(name)
            tar.extract(member, dest, filter="data")
    for marker in dest.rglob("bundle.json"):
        verify_bundle(marker)
    for tenant in (dest / ".monitoring").glob("*"):
        if not re.fullmatch("[a-fA-F0-9]{24}", tenant.name):
            raise ValueError(f"Unexpected monitoring directory: {tenant}")
        catalog = json.loads((tenant / "native.json").read_bytes())
        if catalog["customer_id"] != tenant.name or catalog["version"] != 2:
            raise ValueError(f"Invalid monitoring catalog: {tenant}")
        # These advisory locks are process state and are omitted from online backups.
        for lock in (".sweep.lock", ".migration.lock"):
            (tenant / lock).touch(mode=0o600, exist_ok=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backup", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    with args.backup.open("rb") as stream:
        restore(stream, args.destination)
    print(f"Restored to {args.destination}. Check queries before promoting this copy.")
