"""Verify retained Enterprise history and explicit upgrades in throwaway storage roots."""

import argparse
import hashlib
import hmac
import json
from pathlib import Path
import tempfile
import time
import uuid

from roundtrip import ADMIN, MONITOR, serve, write_dataset


def history(binary):
    # One request per month. Leave the existing Enterprise lifecycle in charge
    # of raw and error retention while exercising 60 closed UTC partitions.
    months = [
        f"{year}-{month:02}-01T00:00:00Z"
        for year in range(2020, 2025)
        for month in range(1, 13)
    ]
    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root) as post:
            post(MONITOR + "/initialize")
            run = str(uuid.uuid4())
            scope = f"smdb.{MONITOR.split('/')[-1]}.{run}"
            token = (
                scope
                + "."
                + hmac.new(ADMIN.encode(), scope.encode(), hashlib.sha256).hexdigest()
            )
            post(
                MONITOR + "/start",
                {
                    "scenario_id": "probe",
                    "scenario_name": "Probe",
                    "node": "local",
                    "run": run,
                    "token": token,
                    "expires": int(time.time()) + 600,
                },
            )
            records = "".join(
                f"{date},Probe,local,local,Flow,,GET /,true,0,2,200,,0,{i+1},{run}\n"
                for i, date in enumerate(months)
            )
            sample = (
                "--p\r\nX-Table: requests_raw_sm\r\nX-Format: csv\r\n\r\n"
                + records
                + "\r\n--p--\r\n"
            )
            post(
                "/ingest/batch",
                sample.encode(),
                token,
                **{"Content-Type": "multipart/mixed; boundary=p"},
            )
            post(MONITOR + "/complete", {"scenario_id": "probe", "run": run})
            post(MONITOR + "/retention", {"raw_days": 0, "errors_days": 0})
        with serve(binary, root) as post:
            query = {
                "stream": "requests_raw_sm",
                "columns": ["response_time"],
                "limit": 100,
            }
            before = post(MONITOR + "/records", query)
            assert sorted(r["response_time"] for r in before["rows"]) == list(
                range(1, 61)
            )
            # Only the temporary tenant receives the explicit expiry request.
            post(MONITOR + "/retention", {"raw_days": 1, "errors_days": 0})
            assert post(MONITOR + "/records", query)["total"] == 0
            assert post(
                MONITOR + "/records",
                {"stream": "sm_runs", "columns": ["request_count"], "limit": 1},
            )["rows"] == [{"request_count": 60}]
            state = json.loads(next(Path(root).rglob("native.json")).read_text())
            assert len(state["parts"]["hours_requests_raw_sm"]) == 60
            assert state["version"] == 2 and "breaktest_db_version" not in state
            seal = json.loads(next(Path(root).rglob("seal.json")).read_text())
            assert seal["format"] == "breaktest-monitor-segment-v1"
            assert "breaktest_db_version" not in seal
        print(
            "Synthetic history passed across 60 monthly periods and explicit raw expiry"
        )


def upgrade(previous, binary):
    with tempfile.TemporaryDirectory() as root:
        with serve(previous, root) as post:
            write_dataset(post)
        prefix = "/datasets/plant/"
        query = {"table": "events", "start_us": 0, "end_us": 3}
        chart = dict(
            query,
            interval_us=3,
            aggregates=[["count", "*"], ["first", "active"], ["last", "active"]],
        )
        with serve(binary, root) as post:
            assert post(prefix + "query", query)["rows"] == [[1, True]]
            assert post(prefix + "aggregate", chart)["rows"] == [[0, 1, True, True]]
            assert post(prefix + "upgrade") == {"upgraded": True}
            post(prefix + "append", {"table": "events", "rows": [[2, False]]})
        with serve(binary, root) as post:
            assert post(prefix + "query", query)["rows"] == [[1, True], [2, False]]
            assert post(prefix + "aggregate", chart)["rows"] == [[0, 2, True, False]]
        with serve(previous, root) as post:
            try:
                post(prefix + "query", query)
            except RuntimeError as err:
                assert err.args[0][1] in (400, 503)
            else:
                raise AssertionError(
                    "legacy reader opened a partially readable history"
                )
        print(
            "Legacy generations, explicit upgrade, reopen and downgrade refusal passed"
        )


def reopen_calendar(previous, binary):
    # The catalog and period headers bind the exact historical profile.
    with tempfile.TemporaryDirectory() as root:
        with serve(previous, root) as post:
            write_dataset(post)
        profile = next(Path(root).rglob("profile.json"))
        assert profile.with_name("catalog.bt").is_file()
        original = profile.read_bytes()
        prefix = "/datasets/plant/"
        query = {"table": "events", "start_us": 0, "end_us": 3}
        chart = dict(
            query,
            interval_us=3,
            aggregates=[["count", "*"], ["first", "active"], ["last", "active"]],
        )
        with serve(binary, root) as post:
            assert post(prefix + "query", query)["rows"] == [[1, True]]
            assert post(prefix + "aggregate", chart)["rows"] == [[0, 1, True, True]]
            assert "breaktest_db_version" not in post(prefix + "status")["profile"]
            assert post(prefix + "upgrade") == {"upgraded": False}
            post(prefix + "append", {"table": "events", "rows": [[2, False]]})
        with serve(binary, root) as post:
            assert post(prefix + "query", query)["rows"] == [[1, True], [2, False]]
            assert post(prefix + "aggregate", chart)["rows"] == [[0, 2, True, False]]
        assert profile.read_bytes() == original
        print("Previous calendar profile preserved across reopen, append and restart")


def materialized_calendar(binary, previous):
    """Check that adding streams never makes a downgrade look successful."""
    prefix = "/datasets/power/"
    profile = dict(
        version=1,
        lifecycle="continuous",
        settings=dict(flush_ms=60000, flush_rows=1000, flush_bytes=65536),
        tables=dict(meter=[
            ["time", "timestamp_ms", False],
            ["watts", "int64", False],
            ["volts", "float64", True],
        ]),
        aggregate_rollups=dict(meter=dict(
            fields=["watts", "volts"], intervals_us=[1000000, 10000000]
        )),
    )
    query = dict(
        table="meter", start=0, end=20000, interval=10000, explain=True,
        aggregates=[["sum", "watts"], ["avg", "volts"], ["count", "*"]],
    )
    with tempfile.TemporaryDirectory() as root:
        with serve(binary, root) as post:
            post(prefix + "create", profile)
            assert post(prefix + "status")["profile"]["storage_format_version"] == 3
            for rows in ([[0, 1, 1e16]], [[1, 2, -1e16], [2, 3, 1.0], [10000, 4, None]]):
                post(prefix + "append", dict(table="meter", rows=rows))
                post(prefix + "flush")
        if previous:
            with serve(previous, root) as post:
                try:
                    post(prefix + "status")
                except RuntimeError as err:
                    assert err.args[0][1] in (400, 409, 503)
                else:
                    raise AssertionError("format 2 reader accepted format 3")
        with serve(binary, root) as post:
            planned = post(prefix + "aggregate", query)
            raw = post(prefix + "aggregate", dict(query, use_rollups=False))
            assert planned["rows"] == raw["rows"] == [[0, 6, 1 / 3, 3], [10000, 4, None, 1]]
            assert planned["plan"]["interval"] == 10000
            assert planned["plan"]["raw_blocks"] == 0
            assert raw["plan"]["interval"] is None
        print("Multi-field calendar rollups matched forced raw after restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--previous", type=Path, help="a build supporting legacy generic generations"
    )
    parser.add_argument("--calendar-previous", type=Path, help="an earlier calendar writer")
    args = parser.parse_args()
    if args.calendar_previous:
        reopen_calendar(args.calendar_previous, args.binary)
    if args.previous:
        upgrade(args.previous, args.binary)
    materialized_calendar(args.binary, args.calendar_previous)
    history(args.binary)
