"""Compare emitted series against a disposable InfluxDB 1.8.10 instance."""

import contextlib
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from roundtrip import ADMIN, serve


@contextlib.contextmanager
def reference(binary, root):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = root / "influx.conf"
    config.write_text(f'''reporting-disabled = true
bind-address = "127.0.0.1:0"
[meta]
dir = "{root}/meta"
[data]
dir = "{root}/data"
wal-dir = "{root}/wal"
[monitor]
store-enabled = false
[http]
bind-address = "127.0.0.1:{port}"
log-enabled = false
''')

    def request(q=None, points=None, rp="autogen"):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            if points:
                conn.request("POST", "/write?" + urlencode({"db": "demo", "rp": rp}), points)
            else:
                conn.request("POST", "/query?" + urlencode({"db": "demo", "q": q}))
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status >= 300:
                raise RuntimeError(raw)
            if raw:
                result = json.loads(raw)["results"][0]
                if "error" in result:
                    raise RuntimeError((q, result))
                return result.get("series")
        finally:
            conn.close()

    with subprocess.Popen([binary, "-config", config], cwd=root,
                          env={"HOME": str(root)}, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL) as process:
        try:
            for _ in range(150):
                if process.poll() is not None:
                    raise RuntimeError("InfluxDB exited")
                try:
                    request("CREATE DATABASE demo")
                    break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("InfluxDB startup")
            request.url = f"http://127.0.0.1:{port}"
            yield request
        finally:
            if process.poll() is None:
                process.terminate()


def queries():
    yield from ("SHOW MEASUREMENTS", "SHOW SERIES", "SHOW TAG KEYS FROM cpu",
                "SHOW FIELD KEYS FROM cpu", "SHOW TAG VALUES FROM cpu WITH KEY = host")
    for expr in ("*", "mean(v)", "sum(v)", "min(v)", "max(v)", "count(n)",
                 "mean(v),sum(n)", "first(v)", "last(v),host", "count(distinct(n))",
                 "median(v)", "percentile(v,80)", "mode(n)", "spread(n)", "stddev(v)",
                 "top(v,2)", "bottom(v,2)", "integral(v,1s)", "cumulative_sum(n)",
                 "difference(n)", "non_negative_difference(n)", "derivative(v,1s)",
                 "non_negative_derivative(n,1s)", "elapsed(v,1ms)", "moving_average(v,2)",
                 "exponential_moving_average(v,2)", "sqrt(v)+pow(v,2)", "abs(v-3)",
                 "count(*)", "mean(*)", "distinct(n)", "first(*)", "last(*)",
                 "double_exponential_moving_average(v,2)",
                 "triple_exponential_moving_average(v,2)",
                 "relative_strength_index(v,2)", "triple_exponential_derivative(v,2)",
                 "kaufmans_efficiency_ratio(v,2)", "kaufmans_adaptive_moving_average(v,2)",
                 "chande_momentum_oscillator(v,2)", "sin(v),cos(v),tan(v)",
                 "floor(v),ceil(v),round(v)", "log(v,2),log2(v),ln(v),log10(v)",
                 "sum(v)/count(v)", "min(v),max(v),first(v),last(v)"):
        yield f"SELECT {expr} FROM cpu"
    yield from (
        "SELECT v FROM cpu WHERE ok=true AND n>=8 ORDER BY time DESC LIMIT 1",
        "SELECT mean(v) FROM cpu WHERE host='a'",
        "SELECT v FROM cpu WHERE host =~ /a/ GROUP BY host",
        "SELECT last(v) FROM /cp.*/ GROUP BY host",
        "SELECT v FROM cpu GROUP BY host LIMIT 1 OFFSET 1 SLIMIT 1 SOFFSET 1",
        "SELECT mean(v),sum(n) FROM cpu GROUP BY host",
        "SELECT derivative(v,1s) FROM cpu GROUP BY host",
        "SELECT v FROM cpu ORDER BY time DESC LIMIT 2 OFFSET 1",
        "SELECT v FROM cpu ORDER BY time DESC LIMIT 1 tz('Europe/Amsterdam')",
    )
    yield from (
        "SELECT v FROM cpu WHERE time > 1000000000 AND time <= 3000000000",
        "SELECT count(n) FROM cpu WHERE host='absent'",
        "SELECT mean(v) FROM cpu WHERE time>=1000000000 AND time<3000000000",
        "SELECT v FROM cpu WHERE n>5 AND (host='b' OR v<6)",
        "SELECT v FROM cpu WHERE host !~ /b/",
        "SELECT v FROM cpu WHERE host='a' ORDER BY time DESC LIMIT 1",
        "SELECT count(v) FROM cpu GROUP BY * SLIMIT 1 SOFFSET 1",
        "SELECT v,n FROM cpu LIMIT 2 OFFSET 1",
        "SELECT mean(v) FROM cpu GROUP BY host ORDER BY time DESC",
        "SELECT mean(v) FROM cpu GROUP BY host ORDER BY time DESC SLIMIT 1",
        "SELECT v FROM cpu GROUP BY host ORDER BY time DESC LIMIT 1 SLIMIT 1 SOFFSET 1",
        "SELECT max(v) FROM cpu GROUP BY host ORDER BY time DESC",
        "SELECT v FROM cpu GROUP BY host ORDER BY time DESC",
        "SELECT top(v,host,2) FROM cpu",
        "SHOW TAG VALUES FROM cpu WITH KEY =~ /ho/ WHERE host='a'",
    )
    yield from (
        "SELECT * FROM sparse",
        "SELECT n FROM sparse ORDER BY time DESC LIMIT 2",
        "SELECT v,n FROM sparse WHERE n>1",
        "SELECT difference(v) FROM sparse",
        "SELECT mean(v),count(n) FROM sparse GROUP BY host",
        "SELECT sum(v),sum(n),count(v),mean(n) FROM sparse GROUP BY host",
        "SELECT sum(v),sum(n) FROM sparse WHERE time>=0 AND time<4000000 AND host='a' GROUP BY time(1ms),host fill(none)",
        "SELECT count(v),mean(n) FROM sparse WHERE time>=0 AND time<4000000 GROUP BY time(1ms),host fill(none)",
        "SELECT mean(v) AS x,sum(n) AS y FROM sparse WHERE time>=0 AND time<4000000 GROUP BY time(2ms) fill(none)",
        "SELECT sum(v),sum(n) FROM sparse WHERE time>=0 AND time<4000000 GROUP BY time(1ms),host fill(none) ORDER BY time DESC LIMIT 1",
        "SELECT sum(v),sum(n) FROM sparse WHERE time>=0 AND time<4000000 GROUP BY time(1ms),host fill(none)",
        "SELECT v,n FROM sparse WHERE host='a'",
        "SELECT v FROM cpu,sparse GROUP BY host LIMIT 2",
        "SELECT sum(v) FROM /^(cpu|sparse)$/",
        "SELECT v FROM sparse WHERE time>=1 AND time<=999999",
        "SELECT v FROM sparse WHERE time>=1 AND time<=1000001",
    )
    yield from (
        "SELECT count(v) FROM sparse",
        "SELECT last(v),last(n) FROM sparse GROUP BY host",
        "SELECT first(n),last(v) FROM sparse",
        "SELECT last(n) FROM sparse GROUP BY host ORDER BY time DESC",
        "SELECT v FROM absent",
        "SHOW TAG VALUES FROM cpu WITH KEY = host WHERE host =~ /^a$/",
        "SELECT mean(v) FROM sparse WHERE time>=1 AND time<=2999999",
        "SELECT v FROM sparse WHERE n!=2",
        "SELECT v FROM sparse WHERE n=2",
        "SELECT first(v),n FROM sparse GROUP BY host",
        "SELECT v FROM cpu WHERE host='a' OR host='b' ORDER BY time DESC",
        "SELECT /v|n/ FROM cpu WHERE time<2000000000",
        "SELECT sum(v) FROM cpu WHERE time<0",
        "SELECT count(v) FROM cpu WHERE time<0",
        "SELECT sum(v) FROM cpu WHERE n>1 GROUP BY host",
        "SELECT mean(v) FROM cpu WHERE host='a' GROUP BY host",
        "SHOW TAG VALUES FROM cpu WITH KEY IN (host)",
        "SHOW MEASUREMENTS WITH MEASUREMENT =~ /cp/",
        "SHOW SERIES FROM cpu WHERE host='a'",
        "SELECT v FROM demo.autogen.cpu ORDER BY time DESC LIMIT 1",
    )
    bounds = "FROM cpu WHERE time >= 0 AND time < 4000000000"
    for fill in ("linear", "previous", "null", "none", "42"):
        yield f"SELECT mean(v) {bounds} GROUP BY time(1s),host fill({fill})"
    yield f"SELECT mean(v) {bounds} GROUP BY time(2s,1s)"
    yield f"SELECT derivative(mean(v),1s) {bounds} GROUP BY time(1s)"
    yield f"SELECT max(m) FROM (SELECT mean(v) AS m {bounds} GROUP BY time(1s))"
    yield f"SELECT mean(v) {bounds} GROUP BY time(2s) ORDER BY time DESC"
    yield f"SELECT mean(v) {bounds} GROUP BY time(2s),host ORDER BY time DESC LIMIT 1"
    yield f"SELECT count(v) {bounds} GROUP BY time(1s),host"
    yield f"SELECT holt_winters_with_fit(mean(v),2,0) {bounds} GROUP BY time(1s)"
    yield f"SELECT holt_winters(mean(v),2,0) {bounds} GROUP BY time(1s)"


@contextlib.contextmanager
def gateway(client, env, local=None):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with subprocess.Popen([client, "-db", "demo", "-tags", "host", "-listen",
                           f"127.0.0.1:{port}", *(["-local", local] if local else [])], env=env) as process:
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError("InfluxQL gateway exited")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except ConnectionRefusedError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("InfluxQL gateway startup")
            yield port
        finally:
            if process.poll() is None:
                process.terminate()


def http_query(port, q):
    with contextlib.closing(http.client.HTTPConnection("127.0.0.1", port, timeout=15)) as conn:
        conn.request("GET", "/query?" + urlencode({"db": "demo", "q": q}))
        data = json.loads(conn.getresponse().read())["results"][0]
        if "error" in data:
            raise RuntimeError((q, data["error"]))
        return data.get("series")


def compare(db, client, influx):
    with tempfile.TemporaryDirectory() as tmp, reference(influx, Path(tmp)) as ref, \
            serve(db, str(Path(tmp) / "bt")) as post:
        post("/sql", {"sql": "CREATE DATABASE demo"})
        for sql in ["CREATE TABLE cpu(time timestamp_ms,host text,v float,n int64,ok boolean)",
                    "INSERT INTO cpu VALUES (0,'a',1,5,true),(1000,'b',10,6,false),"
                    "(2000,'a',5,9,true),(3000,'b',20,8,true)"]:
            post("/sql", {"database": "demo", "sql": sql})
        ref(points="cpu,host=a v=1,n=5i,ok=true 0\ncpu,host=b v=10,n=6i,ok=false 1000000000\n"
                   "cpu,host=a v=5,n=9i,ok=true 2000000000\ncpu,host=b v=20,n=8i,ok=true 3000000000")
        post("/sql", {"database": "demo", "sql": "CREATE TABLE sparse(time timestamp_ms,host text,v float,n int64)"})
        post("/sql", {"database": "demo", "sql": "INSERT INTO sparse VALUES (0,'a',1,null),(1,'b',null,2),(2,'a',4,3),(3,'a',10,null)"})
        post("/datasets/demo/tables/sparse/flush", {})
        ref(points="sparse,host=a v=1 0\nsparse,host=b n=2i 1000000\n"
                   "sparse,host=a v=4,n=3i 2000000\nsparse,host=a v=10 3000000")
        env = dict(os.environ, BT_DB_URL=f"http://127.0.0.1:{post.port}",
                   BREAKTEST_DB_ADMIN_TOKEN=ADMIN, BREAKTEST_DB_DATASET_READ_TOKEN="")
        failed = 0
        local = None
        if os.environ.get("BT_TEST_NATIVE") == "1":
            post("/datasets/demo/tables/cpu/flush", {})
            local = Path(tmp) / "bt"
        with gateway(client, env, local) as port:
            for count, q in enumerate(queries(), 1):
                want = ref(q)
                p = subprocess.run([client, "-db", "demo", "-tags", "host", q],
                                   capture_output=True, text=True, timeout=15, env=env)
                got = p.stderr if p.returncode else json.loads(p.stdout)["results"][0].get("series")
                over_http = http_query(port, q)
                if got != want or over_http != want:
                    print(q, "\n expected", want, "\n CLI", got, "\n HTTP", over_http)
                    failed += 1
        print(f"{count-failed}/{count} matching queries")
        if failed:
            raise SystemExit(1)


if __name__ == "__main__":
    compare(*(Path(p).resolve() for p in sys.argv[1:]))
