"""Run from the checkout with python3 -m tools.ha_influx."""

import argparse
import os
from urllib.error import HTTPError
import json
from .store import Store, PROFILE, route, secret, checked_url
from .server import Gateway
from . import migrate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url", default="http://127.0.0.1:8086", help="Breaktest DB base URL"
    )
    parser.add_argument("--dataset", default="ha")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("routes")
    commands.add_parser("create")
    commands.add_parser("check")
    server = commands.add_parser("serve")
    server.add_argument("--port", default=8087, type=int)
    copy = commands.add_parser("migrate")
    copy.add_argument("--source", required=True)
    copy.add_argument("--database", required=True, help="source database or bucket")
    copy.add_argument("--org", help="use Flux (v2) with this organization")
    copy.add_argument("--start-ns", type=int, required=True)
    copy.add_argument("--end-ns", type=int, required=True)
    copy.add_argument("--window-seconds", type=int, default=300)
    copy.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    if args.command == "routes":
        print(json.dumps(route(args.dataset), indent=2))
        return
    store = Store(args.url, args.dataset)
    if args.command == "create":
        store.post(
            f"/datasets/{args.dataset}/create",
            json.dumps(PROFILE).encode(),
            "Bearer " + secret("BREAKTEST_DB_ADMIN_TOKEN"),
        )
    elif args.command == "migrate":
        url = checked_url(args.source)
        fetch = (
            migrate.v2(url, args.database, args.org, os.getenv("INFLUX_TOKEN"))
            if args.org
            else migrate.v1(url, args.database)
        )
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
        store.points(0, 1)
        if args.command == "check":
            print(
                json.dumps(
                    {"dataset": store.dataset, "measurements": store.measurements()}
                )
            )
        else:
            with Gateway(args.port, store) as gateway:
                gateway.serve_forever()


if __name__ == "__main__":
    try:
        main()
    except HTTPError as exc:
        raise SystemExit(
            f"HTTP {exc.code} from {exc.url.split('?')[0]}. Check credentials, database and window size."
        ) from None
    except (ValueError, OSError) as exc:
        raise SystemExit(f"ha_influx: {exc}") from None
