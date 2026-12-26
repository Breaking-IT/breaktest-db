"""Copy a sealed run to a canonical v2 bundle on a local BreakTest DB server."""

import argparse
import http.client
import json
import os
import re


def migrate(post, source, target):
    if source == target or not all(
        re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name) for name in (source, target)
    ):
        raise ValueError("use distinct, valid source and target run IDs")
    # Require a server that can read compact sources before starting a copy.
    if 4 not in post("/health", {}).get("readable_bundle_versions", []):
        raise ValueError("upgrade the server before migrating")
    old, new = (f"/runs/{name}" for name in (source, target))

    def inventory(prefix):
        # The target run ID changes, so whole-row byte digests will differ.
        counts = {k: v["rows"] for k, v in post(prefix + "/verify", {}).items()}
        tags = post(prefix + "/query", dict(table="tags"))["tags"]
        tags.pop("run_id", None)
        return counts, tags

    expected = inventory(old)
    copy = post(
        old + "/trim",
        dict(
            target_run_id=target,
            start_us=0,
            end_us=2**63 - 1,
            # v0.5.0 otherwise inherits the source's compact encoding.
            compact_request_columns=False,
        ),
    )
    if (
        copy["bundle"]["storage_format_version"] != 2
        or inventory(new) != expected
    ):
        raise RuntimeError(
            "copy failed verification, keep the source and inspect the new run"
        )
    return dict(source=source, target=target, rows=expected[0], compact=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("target")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--legacy", action="store_true", help="deprecated, all copies use v2")
    args = parser.parse_args()
    token = os.environ["BREAKTEST_DB_ADMIN_TOKEN"]

    def post(path, body):
        conn = http.client.HTTPConnection("127.0.0.1", args.port, timeout=3600)
        try:
            conn.request(
                "POST",
                path,
                json.dumps(body),
                {
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + token,
                },
            )
            response = conn.getresponse()
            data = json.loads(response.read())
            if response.status != 200:
                raise RuntimeError((path, response.status, data))
            return data
        finally:
            conn.close()

    print(json.dumps(migrate(post, args.source, args.target)))


if __name__ == "__main__":
    main()
