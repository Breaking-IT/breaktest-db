"""Provision a standalone data directory with no credentials stored in its plan."""

import json
import os
from pathlib import Path
import socket
import subprocess
import time
from urllib.error import HTTPError

from .store import Store, layout, secret
from .migrate import migrate


def settings(root, dataset):
    env = os.environ.copy()
    for key in (
        "INFLUX_USERNAME",
        "INFLUX_PASSWORD",
        "INFLUX_TOKEN",
        "BREAKTEST_DB_INFLUX_QUERY_DATASET",
        "BREAKTEST_DB_INFLUX_TOKEN",
        "BREAKTEST_DB_ROLE",
    ):
        env.pop(key, None)
    tokens = [
        secret(key)
        for key in (
            "BREAKTEST_DB_ADMIN_TOKEN",
            "BT_INFLUX_WRITE_TOKEN",
            "BT_INFLUX_READ_TOKEN",
        )
    ]
    if len(set(tokens)) != len(tokens):
        raise ValueError("use distinct admin, read and write secrets")
    env.update(
        BREAKTEST_DB_INFLUX_BUCKET=dataset,
        BREAKTEST_DB_INFLUX_QUERY_BUCKETS=dataset,
        BREAKTEST_DB_DATASET_READ_TOKEN=tokens[-1],
        BREAKTEST_DB_INFLUX_ROUTES=str(root / "routes.json"),
    )
    return env


def local(args, fetch=None):
    root = Path(args.directory).resolve()
    env = settings(root, args.dataset)
    config_path = root / "plan.json"
    commands = [args.binary, "serve", str(root / "data")]
    if fetch is None:
        plan = json.loads(config_path.read_text())
        if list(plan["routes"]) != [args.dataset] or plan["routes"] != json.loads(
            (root / "routes.json").read_text()
        ):
            raise ValueError("directory, dataset or routes do not match")
        os.execvpe(args.binary, commands + [args.listen], env)
    plan = layout(args.dataset, args.tag, args.float)
    # Never overwrite an existing data directory. The regular migrate command
    # resumes interrupted windows on an already provisioned destination.
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    config_path.write_text(json.dumps(plan, indent=2))
    (root / "routes.json").write_text(json.dumps(plan["routes"], indent=2))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        addr = "127.0.0.1:" + str(sock.getsockname()[1])
    db = Store("http://" + addr, args.dataset, plan)
    with subprocess.Popen(commands + [addr], env=env) as proc:
        try:
            auth = "Bearer " + env["BREAKTEST_DB_ADMIN_TOKEN"]
            for _ in range(200):
                if proc.poll() is not None:
                    raise ValueError("local server exited before startup")
                try:
                    db.post("/ready", b"{}", auth)
                    break
                except HTTPError:
                    raise
                except OSError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("local server did not start")
            db.post(
                "/datasets/" + args.dataset + "/create",
                json.dumps(db.profile).encode(),
                auth,
            )
            db.check_queries()
            migrate(db, fetch, args.start_ns, args.end_ns, args.window_seconds)
            db.check_queries()
        finally:
            proc.terminate()
    if proc.returncode:
        raise ValueError("local server shutdown failed")
    print(
        json.dumps(
            {"directory": str(root), "dataset": args.dataset, "status": "verified"}
        )
    )
