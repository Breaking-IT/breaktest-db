"""Generate a benchmark profile from the public native wire contract.

The production profile is supplied by each application. Pass that profile
directly to the benchmark tools when testing a product build.
"""

import json
from pathlib import Path


def benchmark_profile():
    root = Path(__file__).resolve().parents[1]
    wire = json.loads((root / "src/engine/live/wire-schema.json").read_bytes())
    return {
        "version": 1,
        "lifecycle": "bounded",
        "adapter": "breaktest-db-v1",
        "settings": {
            "block_seconds": 10,
            "checkpoint_ms": 10000,
            "checkpoint_exposure_bytes": 536870912,
            "block_buffer_bytes": 536870912,
            "grace_ms": 2000,
        },
        "tables": {
            name: [
                [c["column_name"], c["data_type"], c["is_nullable"] == "YES"]
                for c in table["columns"]
            ]
            for name, table in wire["fixture_manifest"]["tables"].items()
        },
    }


if __name__ == "__main__":
    print(json.dumps(benchmark_profile(), indent=2))
