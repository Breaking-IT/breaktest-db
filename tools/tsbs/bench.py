"""Run a release server against a fresh store, then remove only that store."""
from pathlib import Path
import os, secrets, socket, subprocess, sys, tempfile, time, json

here = Path(__file__).resolve().parent
server = here.parents[1] / "target/release/breaktest-db"
env = dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=secrets.token_hex(32),
           BREAKTEST_DB_INFLUX_TOKEN=secrets.token_hex(32), BREAKTEST_DB_INFLUX_BUCKET="tsbs")
env.pop("BREAKTEST_DB_ROLE", None)
env.pop("BREAKTEST_DB_INFLUX_QUERY_DATASET", None)
env.update(BREAKTEST_DB_DATASET_READ_TOKEN=secrets.token_hex(32),
           BREAKTEST_DB_INFLUX_QUERY_BUCKETS="tsbs")
with tempfile.TemporaryDirectory(prefix="bt-tsbs-") as tmp:
    binary = Path(tmp) / "adapter"
    subprocess.run(["go", "build", "-o", binary, "."], cwd=here, check=True)
    routes = Path(tmp) / "routes.json"
    routes.write_bytes(subprocess.check_output([binary, "-routes"]))
    env["BREAKTEST_DB_INFLUX_ROUTES"] = str(routes)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        addr = sock.getsockname()
    host = "%s:%d" % addr
    root = Path(tmp) / "store"
    db = subprocess.Popen([server, "serve", root, host], env=env, stdout=sys.stderr)
    try:
        for _ in range(500):
            if db.poll() is not None:
                raise RuntimeError("server exited")
            try:
                with socket.create_connection(addr, timeout=1):
                    break
            except OSError:
                time.sleep(.02)
        else:
            raise TimeoutError("server startup")
        subprocess.run([binary, *sys.argv[1:], "-url", "http://" + host], env=env, check=True)
    finally:
        db.terminate()
        db.wait(timeout=60)
    print(json.dumps({"store_bytes": sum(p.stat().st_size for p in root.rglob("*") if p.is_file())}))
