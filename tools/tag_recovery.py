"""Crash a disposable server after an uncheckpointed dictionary expansion."""

import argparse
import json
from pathlib import Path
import tempfile
import time
from bench_run_tags import fixture, payload, SIZE
from migrate_run_columns import migrate
from recovery_compat import backup
from roundtrip import PRODUCER, RUN, serve


def check(binary, previous):
    frames = [payload(*fixture("dynamic", 555 + i, bank=i)[:2], i) for i in range(3)]
    with tempfile.TemporaryDirectory() as work:
        root = Path(work) / "data"
        root.mkdir()
        q = dict(
            table="requests_by_tag", start_us=0, end_us=2_000_000, group_by=["cohort"]
        )

        def write(post, inc, seq):
            return post(
                RUN + "/ingest/batch",
                frames[seq - 1],
                PRODUCER,
                **{
                    "Content-Type": "application/x-breaktest-binary-v2",
                    "X-Incarnation": inc,
                    "X-Sequence": str(seq),
                    "X-Watermark-Us": str(seq * 1_000_000),
                },
            )

        with serve(binary, root, crash=True) as post:
            created = post(
                "/runs/create",
                dict(
                    run_id="demo",
                    source_tokens=[PRODUCER],
                    origin_us=0,
                    tag_rollups=True,
                    tag_rollup_by=["cohort"],
                    max_tag_sets=2000,
                ),
            )
            inc = created["incarnation"]
            write(post, inc, 1)
            assert post(RUN + "/checkpoint", {"compact": True})["checkpoint_seq"] == [1]
            write(post, inc, 2)
            expected = post(RUN + "/query", q)["rows"]
            assert len(expected) == 20 and sum(r[2] for r in expected) == SIZE * 2
            assert post(RUN + "/snapshot")["checkpoint_seq"] == [1]
        then = time.perf_counter()
        with serve(binary, root) as post:
            state = post(RUN + "/snapshot")
            recovery_ms = 1000 * (time.perf_counter() - then)
            assert (
                state["recovered"] and state["checkpoint_seq"] == [1] and state["gaps"]
            )
            assert post(RUN + "/query", {"table": "tags"})["tag_sets"] == 1000
            inc = post(
                RUN + "/hello",
                dict(
                    clock_contract="sample-end-monotonic-v1", source_clock_us=2_000_000
                ),
                PRODUCER,
            )["incarnation"]
            assert not write(post, inc, 2)["duplicate"]
            assert write(post, inc, 2)["duplicate"]
            for _ in range(2):
                try:
                    write(post, inc, 3)
                except RuntimeError as err:
                    assert err.args[0][1] == 413
                else:
                    raise AssertionError("exceeded catalog budget")
            assert post(RUN + "/query", q)["rows"] == expected
            assert post(RUN + "/query", {"table": "tags"})["tag_sets"] == 2000
            post(
                RUN + "/finish",
                b"",
                PRODUCER,
                **{"X-Incarnation": inc, "X-Sequence": "2"},
            )
            assert post(RUN + "/finalize")["gaps"]
            migrate(post, "demo", "legacy", False)
            migrate(post, "legacy", "upgraded")
        restored = Path(work) / "restored"
        backup(binary, root, restored)
        with serve(binary, restored) as post:
            for name in ["demo", "legacy", "upgraded"]:
                assert post(f"/runs/{name}/query", q)["rows"] == expected
                assert post(f"/runs/{name}/snapshot")["gaps"]
        if previous:
            with serve(previous, restored) as post:
                assert post("/runs/legacy/query", q)["rows"] == expected
                try:
                    post(RUN + "/query", q)
                except RuntimeError as err:
                    assert err.args[0][1] == 409
                else:
                    raise AssertionError("old server accepted the new format")
        print(
            json.dumps(
                dict(
                    rows=SIZE * 2,
                    sets=2000,
                    recovery_including_start_ms=round(recovery_ms, 2),
                    verified_copies=3,
                )
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    check(args.binary, args.previous)
