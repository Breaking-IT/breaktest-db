"""End-to-end InfluxDB 1.8 copy test using two temporary loopback servers."""

from pathlib import Path
import json
import os
import subprocess
import sys
import tempfile

from compare import ADMIN, reference, serve


def check(db, client, influx):
    with tempfile.TemporaryDirectory() as tmp, reference(influx, Path(tmp)) as ref, \
            serve(db, str(Path(tmp) / "bt")) as post:
        ref('CREATE RETENTION POLICY "archive" ON "demo" DURATION INF REPLICATION 1')
        ref('CREATE CONTINUOUS QUERY "hourly" ON demo BEGIN SELECT mean(v) AS v '
            'INTO archive.cpu FROM cpu GROUP BY time(1h) END')
        ref(points='cpu,host=a,other=y host=1i,v=2 100\ncpu,host=a v=1 101\ncpu,host=b v=2 101')
        ref(points='cpu v=1.5 0', rp='archive')
        stamp = 1793664000000000000
        ref(points='\n'.join(f'load,host=a tx-bytes={2**53+i}i {stamp+i}' for i in range(2601)))
        out = Path(tmp) / "copy"
        cmd = [client, "copy", "-from", ref.url, "-db", "demo", "-to", "copied",
               "-url", f"http://127.0.0.1:{post.port}", "-out", out]
        env = dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=ADMIN, INFLUX_USERNAME="", INFLUX_PASSWORD="")
        preview = subprocess.check_output([*cmd, "-dry-run"], env=env)
        assert not out.exists() and "hourly" in json.loads(preview)["ContinuousQueries"]
        subprocess.run(cmd, check=True, env=env)
        report = json.loads((out / 'report.json').read_text())
        assert report["Complete"] and report["Rows"] == 2605 and report["Precision"] == "ns"
        schema = json.loads((out / 'schema.json').read_text())
        assert schema["load"]["fields"]["tx-bytes"] == "tx_bytes"

        def rows(sql):
            return post('/sql', dict(database='copied', sql=sql))["rows"]

        assert rows('SELECT count(*) FROM load') == [[2601]]
        assert rows('SELECT time,tx_bytes FROM load ORDER BY time DESC LIMIT 1') == [[stamp+2600, 2**53+2600]]
        assert rows('SELECT time,v FROM archive__cpu') == [[0, 1.5]]
        assert rows('SELECT * FROM cpu ORDER BY time') == [
            [100, "a", "y", 1, 2.0], [101, "a", None, None, 1.0], [101, "b", None, None, 2.0]]
        collision = subprocess.run([*cmd[:-1], Path(tmp) / "retry"], env=env, capture_output=True)
        assert collision.returncode and b"database exists" in collision.stderr
        assert rows('SELECT count(*) FROM load') == [[2601]]
        # Exercise both sides of an exact millisecond boundary at a
        # timestamp that cannot be represented precisely as a float.
        ref(points=f'edge v=1i {stamp+999999}\nedge v=2i {stamp+1000000}')
        ms_out = Path(tmp) / "ms"
        ms_cmd = [client, "copy", "-from", ref.url, "-db", "demo", "-to", "coarse",
                  "-url", f"http://127.0.0.1:{post.port}", "-out", ms_out, "-precision", "ms"]
        preview = subprocess.check_output([*ms_cmd, "-dry-run"], env=env)
        assert not ms_out.exists() and json.loads(preview)["Precision"] == "ms"
        subprocess.run(ms_cmd, check=True, env=env)
        ms_report = json.loads((ms_out / "report.json").read_text())
        assert ms_report["Precision"] == "ms" and ms_report["Rows"] == 2607

        def coarse(sql):
            return post('/sql', dict(database='coarse', sql=sql))["rows"]

        assert coarse('DESCRIBE load')[0][:2] == ["time", "timestamp_ms"]
        assert coarse('DESCRIBE archive__cpu')[0][:2] == ["time", "timestamp_ms"]
        ms = stamp // 1_000_000
        assert coarse('SELECT time,v FROM edge ORDER BY time') == [[ms, 1], [ms+1, 2]]
        assert coarse('SELECT count(*) FROM load') == [[2601]]
        assert coarse(f'SELECT count(*) FROM load WHERE time = {ms}') == [[2601]]
        assert rows('SELECT count(*) FROM load') == [[2601]]
        print("Copy, metadata, rollups, precision and destination protection passed")


if __name__ == "__main__":
    check(*(Path(p).resolve() for p in sys.argv[1:]))
