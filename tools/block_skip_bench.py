"""Compare two builds on identical long sealed runs. See docs/benchmarks/block-skipping.md."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
from time import perf_counter

from roundtrip import PRODUCER, serve


def create(server, root, profile, fixture, seconds, *, check_live=None):
    root.mkdir()
    with serve(server, root) as post:
        config = json.loads(profile.read_text())
        config["settings"]["block_seconds"] = 10
        result = post("/profiles/create", dict(run_id="example", source_tokens=[PRODUCER],
                                              origin_us=0, profile=config))
        for i in range(seconds):
            headers = {"X-Incarnation": result["incarnation"], "X-Sequence": str(i + 1)}
            post("/runs/example/ingest/batch", (fixture / str(i)).read_bytes(), PRODUCER,
                 **headers, **{"Content-Type": "multipart/mixed; boundary=b",
                               "X-Watermark-Us": str((i + 1) * 1000000)})
        if check_live:
            check_live(post)
        post("/runs/example/finish", b"", PRODUCER, **headers)
        post("/runs/example/finalize")
        assert post("/runs/example/query", {"table": "summary_bounds"})["total_requests"] == seconds * 1500


def measure(call, seconds, repeats, expected, controls):
    results = {}
    for name, filters in [
        ("sampler", dict(sampler_name="request-389")),
        ("transaction", dict(transaction_name="visit-97")),
        ("in", dict(sampler_name=["request-5", "request-389", "request-481"])),
        ("combined", dict(transaction_name="visit-97", sampler_name="request-389", success=False)),
        ("limited", dict(sampler_name="request-389")),
        # Every series has this location. A sample predicate keeps the
        # response small while forcing all request blocks to be decoded.
        ("all_blocks", dict(location="here", response_size=197)),
        ("unfiltered", {}),
    ]:
        if controls and name not in ("limited", "unfiltered"):
            continue
        body = dict(table="requests_raw", start_us=0, end_us=seconds * 1000000,
                    columns=["time", "sampler_name", "transaction_name", "response_time"],
                    filters=filters)
        if name in ("limited", "unfiltered"):
            body["limit"] = 100
        times, rss = [], []
        samples = repeats * 10 if name == "unfiltered" else repeats
        for i in range(samples + 1):
            response = call(body)
            rows = response["rows"]
            digest = hashlib.sha256(json.dumps([response["columns"], rows]).encode()).hexdigest()
            assert rows and digest == expected.setdefault(name, digest), name
            if i:
                times.append(response["ms"])
                rss.append(response["rss"])
        results[name] = dict(ms=statistics.median(times), rows=len(rows), sha256=digest, rss=max(rss))
    return results


def run(build, channel, root, *args):
    path = "/runs/example/query"
    if channel == "http":
        with serve(build / "server", root) as post:
            def call(body):
                start = perf_counter()
                response = post(path, body)
                response["ms"] = (perf_counter() - start) * 1000
                response["rss"] = post("/status")["memory"]["rss_bytes"]
                return response
            return measure(call, *args)
    with subprocess.Popen([build / "driver", root], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True) as proc:
        def direct(body):
            print(json.dumps(dict(path=path, body=body)), file=proc.stdin, flush=True)
            return json.loads(proc.stdout.readline())
        results = measure(direct, *args)
        proc.stdin.close()
        if proc.wait():
            raise subprocess.CalledProcessError(proc.returncode, proc.args)
        return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("generator", "before", "after", "platform_profile", "embedded_profile"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--seconds", type=int, default=600)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--controls", action="store_true",
                        help="isolate mixed traffic with a 100-row limit")
    args = parser.parse_args()
    if args.seconds < 160 or min(args.rounds, args.repeats) < 1:
        parser.error("need at least 160 seconds and positive rounds and repeats")
    for layout in (("mixed",) if args.controls else ("clustered", "mixed")):
        with tempfile.TemporaryDirectory() as work:
            fixture = Path(work) / "fixture"
            fixture.mkdir()
            env = dict(os.environ, BT_FIXTURE_SECONDS=str(args.seconds), BT_FIXTURE_LAYOUT=layout,
                       BT_FIXTURE_BATCH_MS="1000", BT_EXPORT_FIXTURE=str(fixture))
            env.pop("BT_FIXTURE_MS", None)
            subprocess.run([args.generator], check=True, env=env)
            expected = {}
            # LIMIT is applied in physical scan order. Even identical input can
            # produce different block boundaries on separate checkpoint runs.
            if json.loads(args.platform_profile.read_text()) != json.loads(args.embedded_profile.read_text()):
                raise ValueError("the shared fixture requires equivalent product profiles")
            root = Path(work) / "store"
            create(args.before / "server", root, args.platform_profile, fixture, args.seconds)
            for channel in ("http", "embedded"):
                builds = [("before", args.before), ("after", args.after)]
                for i in range(args.rounds):
                    for tag, build in builds:
                        result = run(build, channel, root, args.seconds, args.repeats, expected, args.controls)
                        print(json.dumps(dict(layout=layout, channel=channel, build=tag,
                                              round=i, result=result)), flush=True)
                    builds.reverse()


if __name__ == "__main__":
    main()
