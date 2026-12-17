"""Validate the two application profiles against a candidate service, without production data."""
import argparse
import json
from pathlib import Path
import tempfile

from roundtrip import PRODUCER, serve


def check(binary, engine, enterprise):
    profiles = [json.loads(p.read_bytes()) for p in (engine, enterprise)]
    if profiles[0]["tables"] != profiles[1]["tables"]:
        raise ValueError("Engine and Enterprise declare different input layouts")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with serve(binary, root) as post:
            for product, profile in zip(("engine", "enterprise"), profiles):
                request = dict(run_id=product, origin_us=0, source_tokens=[PRODUCER])
                post("/profiles/create", dict(request, profile=profile))
                for field in ("raw_days", "errors_days", "tests_days", "retention_excluded"):
                    bad = dict(profile, settings=dict(profile["settings"], **{field: 1}))
                    try:
                        post("/profiles/create", dict(request, run_id="invalid", profile=bad))
                    except RuntimeError as err:
                        if err.args[0][1] != 400:
                            raise
                    else:
                        raise ValueError(f"{field} was accepted")
                if (root/"invalid").exists():
                    raise ValueError("Rejected request published data")
                config = json.loads((root/product/"config.json").read_bytes())
                for key, value in profile["settings"].items():
                    if config.get(key) != value:
                        raise ValueError(f"{product} lost setting {key}")
                if any(k in config for k in ("tables", "profile", "source_tokens", "retention")):
                    raise ValueError("Unexpected metadata in run configuration")
                print(f"{product} accepted, {len(profile['tables'])} tables, external retention")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("engine", type=Path)
    parser.add_argument("enterprise", type=Path)
    args = parser.parse_args()
    check(args.binary, args.engine, args.enterprise)
