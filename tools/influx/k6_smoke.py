"""Run k6's built-in InfluxDB output against a disposable local server."""

import os
import subprocess
import tempfile
from pathlib import Path
from .test_compat import server, query, layout, WRITE


def main():
    with tempfile.TemporaryDirectory() as root:
        script = Path(root) / "local.js"
        script.write_text(
            'import { Trend } from "k6/metrics"; const t = new Trend("sample_latency"); export default function () { t.add(42, {region:"west"}); }'
        )
        with server(os.environ["BTDB"], root, layout("metrics")) as db:
            subprocess.run(
                [
                    "k6",
                    "run",
                    "--no-usage-report",
                    "--quiet",
                    "--iterations",
                    "5",
                    "--out",
                    "influxdb=" + db.base + "/metrics",
                    str(script),
                ],
                env=dict(
                    PATH=os.environ["PATH"],
                    HOME=root,
                    K6_INFLUXDB_USERNAME="k6",
                    K6_INFLUXDB_PASSWORD=WRITE,
                ),
                check=True,
                timeout=30,
            )
            rows = query(
                db, "SELECT mean(value) FROM sample_latency WHERE region='west'"
            )
            if not rows or rows[0]["values"][0][1] != 42:
                raise ValueError(f"k6 output failed: {rows}")
            print("k6 readback passed")


if __name__ == "__main__":
    main()
