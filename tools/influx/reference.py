"""Use only the disposable loopback reference instances from ha_influx/test.sh."""

import os
import tempfile
import subprocess
import sys
import socket
import time
from pathlib import Path
from urllib.parse import urlsplit
from influxdb import InfluxDBClient as V1
from influxdb_client import InfluxDBClient as V2
from influxdb_client.client.write_api import SYNCHRONOUS
from .test_compat import READ, server, query
from .__main__ import discover
from .store import layout
from .migrate import migrate, v1, v2
from .timestamps import SECOND, stamp

START = 1750000000 * SECOND
END = START + 10 * SECOND


def main():
    one, two, token = (os.environ[k] for k in ("REF1", "REF2", "REF_TOKEN"))
    if any(urlsplit(url).hostname != "127.0.0.1" for url in (one, two)):
        raise ValueError("use loopback fixtures")
    lines = [
        f"cpu,host=edge,region=west usage={n}.5,count={n}i,enabled=true {START+n*SECOND+1}"
        for n in range(10)
    ]
    lines.append(f'points,host=router state=1i,value="online" {START+42}')
    with (
        V1("127.0.0.1", urlsplit(one).port, database="ha") as a,
        V2(url=two, token=token, org="home") as b,
    ):
        a.write_points(lines, protocol="line")
        b.write_api(write_options=SYNCHRONOUS).write("ha", record=lines)
        for url, options in [(one, []), (two, ["--org", "home"])]:
            with tempfile.TemporaryDirectory() as tmp:
                folder = Path(tmp) / "new"
                env = dict(
                    os.environ,
                    BREAKTEST_DB_ADMIN_TOKEN="a" * 48,
                    BT_INFLUX_READ_TOKEN=READ,
                    BT_INFLUX_WRITE_TOKEN="w" * 48,
                    BTDB=os.environ.get("BTDB", "target/release/btdb"),
                    INFLUX_TOKEN=token,
                )
                subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "tools.influx",
                        "--dataset",
                        "metrics",
                        "copy",
                        "--source",
                        url,
                        "--database",
                        "ha",
                        "--start-ns",
                        str(START),
                        "--end-ns",
                        str(END),
                        "--directory",
                        str(folder),
                        *options,
                    ],
                    env=env,
                    check=True,
                )
                assert (folder / "plan.json").exists()
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                with subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "tools.influx",
                        "--dataset",
                        "metrics",
                        "serve",
                        "--directory",
                        str(folder),
                        "--listen",
                        f"127.0.0.1:{port}",
                    ],
                    env=env,
                ) as proc:
                    try:
                        for _ in range(200):
                            if proc.poll() is not None:
                                raise RuntimeError("copied server failed to start")
                            with socket.socket() as probe:
                                if probe.connect_ex(("127.0.0.1", port)) == 0:
                                    break
                            time.sleep(0.05)
                        else:
                            raise TimeoutError("copied server")
                        with V1("127.0.0.1", port, "user", READ, "metrics") as client:
                            assert (
                                list(
                                    client.query(
                                        "SELECT last(usage) FROM cpu"
                                    ).get_points()
                                )[0]["last"]
                                == 9.5
                            )
                    finally:
                        proc.terminate()
        for fetch in [v1(one, "ha"), v2(two, "ha", "home", token)]:
            inventory, tags = discover(fetch, START, END, 5)
            assert set(inventory) == {"cpu", "points"}
            with (
                tempfile.TemporaryDirectory() as root,
                server(
                    os.environ.get("BTDB", "target/release/btdb"),
                    root,
                    layout("metrics", tags, ["usage"]),
                ) as db,
            ):
                assert migrate(db, fetch, START, END, 5) == (11, 11)
                assert migrate(db, fetch, START, END, 5, True) == (11, 0)
                assert migrate(db, fetch, START, END, 5) == (11, 0)
                for projection in [
                    "host, usage, count",
                    "*",
                    "median(usage)",
                    "percentile(usage,95)",
                    "last(usage)",
                    "sum(count)",
                    "mean(usage)",
                ]:
                    q = f"SELECT {projection} FROM cpu WHERE host='edge' AND time >= {START} AND time < {END}"
                    expected = list(a.query(q, epoch="ns").get_points())
                    result = query(db, q)[0]
                    got = [
                        dict(zip(result["columns"], row, strict=True))
                        for row in result["values"]
                    ]
                    assert expected and got == expected, (q, expected, got)
                assert query(db, 'SHOW TAG VALUES FROM cpu WITH KEY = "host"')[0][
                    "values"
                ] == [["host", "edge"]]
                with V2(url=db.base, token=READ, org="home") as client:
                    q = f'from(bucket:"metrics") |> range(start:{stamp(START)},stop:{stamp(END)}) |> filter(fn:(r)=>r._measurement=="cpu" and r._field=="usage") |> aggregateWindow(every:5s,fn:mean,createEmpty:false) |> yield(name:"avg")'

                    def results(c, sql):
                        return [
                            (r.get_time(), r.get_value(), r.values["result"])
                            for table in c.query_api().query(sql)
                            for r in table.records
                        ]

                    got = results(client, q)
                    expected = results(b, q.replace('"metrics"', '"ha"'))
                    assert got == expected and len(got) == 2, (got, expected)
    print("Both InfluxDB migrations, window verification and query comparisons passed")


if __name__ == "__main__":
    main()
