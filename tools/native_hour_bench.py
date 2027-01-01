"""Replay Cloud storage requests on a sealed, disposable one-hour RS fixture.

The fixture directory must contain the run ID in a file named id, and hold
the 200k-user Invite7 workload. Measurements include local HTTP and encoding.
Use fresh processes to avoid measuring the sealed response cache.
"""

import argparse
import contextlib
import hashlib
import http.client
import json
import time
from pathlib import Path

from roundtrip import ADMIN, serve


def cloud(binary, root):
    run = "/runs/" + (root / "id").read_text().strip()
    with serve(binary, root) as post:
        origin = post(run + "/bundle")["origin_us"]

        def query(label, table, a=0, b=3600, **options):
            body = dict(
                table=table,
                start_us=origin + a * 1000000,
                end_us=origin + b * 1000000,
                **options,
            )
            with contextlib.closing(
                http.client.HTTPConnection("127.0.0.1", post.port, timeout=120)
            ) as conn:
                start = time.perf_counter()
                conn.request(
                    "POST",
                    run + "/query",
                    json.dumps(body),
                    {
                        "Authorization": "Bearer " + ADMIN,
                        "Content-Type": "application/json",
                    },
                )
                reply = conn.getresponse()
                data = reply.read()
                ms = (time.perf_counter() - start) * 1000
                if reply.status != 200:
                    raise RuntimeError(label, reply.status, data[:160])
                rows = json.loads(data)["rows"]
                if not rows:
                    raise ValueError(f"{label} returned no data")
                if label == "users" and (
                    len(rows) != 3600 or any(r[1] != 200000 for r in rows)
                ):
                    raise ValueError("Expected 3600 samples at 200000 active users")
                if label.endswith("_stats"):
                    expected = 20_000_000 if label == "requests_stats" else 2_000_000
                    if (
                        sum(r[2] for r in rows) != expected
                        or sum(r[3] for r in rows) != 200000
                    ):
                        raise ValueError(f"Unexpected sample counts for {label}")
                print(
                    json.dumps(
                        dict(
                            query=label,
                            ms=ms,
                            size=len(data),
                            rows=len(rows),
                            hash=hashlib.sha256(data).hexdigest(),
                        )
                    ),
                    flush=True,
                )

        query("users", "virtual_users_totals", bucket_us=1000000)
        query("transactions", "transaction_live", bucket_us=1000000)
        query("chart", "requests_aggregated_1s", bucket_us=1000000, histograms=False)
        query(
            "overview",
            "requests_aggregated_1s",
            metrics_bucket_us=5000000,
            histograms=False,
            correct_connect=True,
        )
        query("error_chart", "error_groups", group_by="type", bucket_us=1000000)
        query(
            "errors",
            "requests_error",
            9,
            16,
            latest=True,
            limit=100,
            columns=["time", "sampler_name", "response_code", "response_time"],
        )
        query(
            "scatter",
            "requests_raw",
            1700,
            1760,
            filters=dict(sampler_name=["Invite7"]),
            columns=["time", "response_time", "success", "response_code"],
        )
        query(
            "zoom",
            "requests_reduced",
            1800,
            1802,
            metrics_bucket_us=50000,
            bucket_us=50000,
        )
        query(
            "detail",
            "requests_reduced",
            1700,
            1900,
            metrics_bucket_us=100000,
            bucket_us=100000,
            filters=dict(sampler_name=["Invite7"]),
        )
        for source in ("requests", "transactions"):
            query(source + "_stats", "window_statistics", 1700, 1900, source=source)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("root", type=Path)
    p.add_argument("--repeats", type=int, default=1)
    args = p.parse_args()
    for _ in range(args.repeats):
        cloud(args.binary.resolve(), args.root.resolve())
