"""Plan, copy and verify an InfluxDB database or bucket."""

import argparse
import json
import os
from pathlib import Path
from urllib.error import HTTPError

from . import migrate
from .local import local
from .store import MAX_TIME, Store, checked_url, layout, secret
from .timestamps import SECOND


def discover(fetch, start, end, seconds):
    if not 0 <= start < end <= MAX_TIME or seconds <= 0:
        raise ValueError("invalid interval")
    measurements = {}
    tags = set()
    for lo in range(start, end, seconds * SECOND):
        for (_, measurement, series), fields in fetch(
            lo, min(end, lo + seconds * SECOND)
        ).items():
            item = measurements.setdefault(measurement, {"tags": set(), "fields": {}})
            for key, _ in series:
                tags.add(key)
                item["tags"].add(key)
            for name, value in fields.items():
                item["fields"].setdefault(name, set()).add(type(value).__name__)
    if not measurements:
        raise ValueError("empty source interval")
    return {
        name: {
            "tags": sorted(item["tags"]),
            "fields": {k: sorted(v) for k, v in item["fields"].items()},
        }
        for name, item in measurements.items()
    }, sorted(tags)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8099")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--plan", type=Path, help="saved output from plan")
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser(
        "plan", help="emit profile, writer route and optional source inventory"
    )
    plan.add_argument("--tag", action="append", default=[])
    plan.add_argument(
        "--float",
        action="append",
        default=[],
        help="promote a consistently floating-point field",
    )
    for cmd in ("routes", "create", "check"):
        commands.add_parser(cmd)
    copy = commands.add_parser("migrate")
    copy.add_argument("--verify-only", action="store_true")
    provision = commands.add_parser(
        "copy", help="create a fresh local store and verify the imported interval"
    )
    provision.add_argument("--tag", action="append", default=[])
    provision.add_argument("--float", action="append", default=[])
    serve = commands.add_parser("serve", help="open a store created by copy")
    serve.add_argument("--listen", default="127.0.0.1:8099")
    for cmd in (provision, serve):
        cmd.add_argument("--directory", required=True)
        cmd.add_argument("--binary", default=os.getenv("BTDB", "btdb"))
    for cmd in (plan, copy, provision):
        for name in ("source", "database", "start-ns", "end-ns"):
            cmd.add_argument(
                "--" + name,
                required=cmd is not plan,
                type=int if name.endswith("-ns") else str,
            )
        cmd.add_argument("--org", help="Flux organization for v2")
        cmd.add_argument("--window-seconds", type=int, default=300)
    args = parser.parse_args()
    inventory = {}
    if getattr(args, "source", None):
        if not args.database or args.start_ns is None or args.end_ns is None:
            parser.error("provide --database, --start-ns and --end-ns with --source")
        url = checked_url(args.source)
        fetch = (
            migrate.v2(url, args.database, args.org, os.getenv("INFLUX_TOKEN"))
            if args.org
            else migrate.v1(url, args.database)
        )
    if args.command == "copy":
        return local(args, fetch)
    if args.command == "serve":
        return local(args)
    if args.command == "plan":
        tags = args.tag
        if args.source:
            inventory, found = discover(
                fetch, args.start_ns, args.end_ns, args.window_seconds
            )
            tags = tags or found[:8]
        print(
            json.dumps(
                dict(layout(args.dataset, tags, args.float), measurements=inventory),
                indent=2,
            )
        )
        return
    config = json.loads(args.plan.read_text()) if args.plan else layout(args.dataset)
    if list(config["routes"]) != [args.dataset]:
        parser.error("plan destination mismatch")
    if args.command == "routes":
        print(json.dumps(config["routes"], indent=2))
        return
    store = Store(args.url, args.dataset, config)
    if args.command == "create":
        store.post(
            "/datasets/" + args.dataset + "/create",
            json.dumps(store.profile).encode(),
            "Bearer " + secret("BREAKTEST_DB_ADMIN_TOKEN"),
        )
    elif args.command == "migrate":
        migrate.migrate(
            store,
            fetch,
            args.start_ns,
            args.end_ns,
            args.window_seconds,
            args.verify_only,
        )
    else:
        store.write(b"")
        store.check_queries()
        print(
            json.dumps({"dataset": store.dataset, "measurements": store.measurements()})
        )


if __name__ == "__main__":
    try:
        main()
    except HTTPError as exc:
        raise SystemExit(f"HTTP {exc.code} from {exc.url.split('?')[0]}") from None
    except (ValueError, OSError) as exc:
        raise SystemExit(f"influx: {exc}") from None
