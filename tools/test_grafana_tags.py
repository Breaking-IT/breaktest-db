"""Run from the repository root with a matching release build and Go installed."""
import os
import secrets
import subprocess
import tempfile

from bench_dataset_tags import profile
from bench_run_tags import fixture, payload
from roundtrip import PRODUCER, RUN, serve


def main():
    os.environ.update(BREAKTEST_DB_INFLUX_BUCKET="ports",
                      BREAKTEST_DB_INFLUX_TOKEN=secrets.token_hex(24),
                      BREAKTEST_DB_DATASET_READ_TOKEN=secrets.token_hex(24),
                      BREAKTEST_DB_RUN_TAGS_READ_IDS="demo",
                      BREAKTEST_DB_RUN_TAGS_READ_TOKEN=secrets.token_hex(24))
    with tempfile.TemporaryDirectory() as root, serve("target/release/breaktest-db", root) as post:
        post("/datasets/ports/create", profile(True))
        post("/datasets/ports/append", {"table": "usw_ports",
                                        "rows": [[0, "device1", 1, None, 1.0, 1, 2]]})
        post("/runs/create", {"run_id": "demo", "source_tokens": [PRODUCER], "origin_us": 0,
                              "tag_rollups": True})
        # The Grafana credential is scoped to the named run's tag queries.
        reader = os.environ["BREAKTEST_DB_RUN_TAGS_READ_TOKEN"]
        for path, body in [(RUN + "/query", {"table": "request_metadata"}),
                           (RUN + "/query", {"table": "requests_raw"}),
                           (RUN + "/verify", {"table": "tags"}),
                           ("/runs/other/query", {"table": "tags"}),
                           ("/datasets/ports/tags", {})]:
            try:
                post(path, body, reader)
            except RuntimeError as err:
                assert err.args[0][1] == 403, err
            else:
                raise AssertionError(f"reader gained access to {path} {body}")
        hello = post(RUN + "/hello", {}, PRODUCER)
        headers = {"X-Incarnation": hello["incarnation"], "X-Sequence": "1"}
        plain, starts, _ = fixture("static", 555)
        post(RUN + "/ingest/batch", payload(plain, starts, 0), PRODUCER, **headers,
             **{"Content-Type": "application/x-breaktest-binary-v2", "X-Watermark-Us": "1000000"})
        for sealed in [False, True]:
            if sealed:
                post(RUN + "/finish", b"", PRODUCER, **headers)
                post(RUN + "/prepare-finalize")
                post(RUN + "/finalize")
            subprocess.run(["go", "test", "-count=1", "-run", "^TestLocalTagServer$"],
                           env=dict(os.environ, BT_TAG_TEST_PORT=str(post.port)),
                           cwd="grafana/breaktest-datasource", check=True)


if __name__ == "__main__":
    main()
