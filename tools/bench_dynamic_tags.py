"""Interleave original untagged, previous tagged and optimized tagged servers."""
import argparse
import json
from pathlib import Path

from bench_tag_concurrency import fixture, run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("original", "previous", "candidate"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--seconds", type=int, default=200)
    parser.add_argument("--fresh", action="store_true", help="40 batches, 1,000 new series per batch")
    args = parser.parse_args()
    if args.rounds < 1 or args.seconds < 2:
        parser.error("need at least one round and two seconds")

    if args.fresh:
        # Keep the 40,000 new tag sets within the default run admission limits.
        templates = [fixture("dynamic", 555+i, bank=i+10)[:2] for i in range(40)]
        builds = [("original", "untagged")] + [
            (build, case) for case in ("dynamic", "rollups")
            for build in ("previous", "candidate")
        ]
        plain = [fixture("untagged", 555+i)[:2] for i in range(40)]
        for i in range(args.rounds):
            for build, case in builds:
                tagged = build != "original"
                result = run(getattr(args, build), case,
                             templates if tagged else plain, 40)
                print(json.dumps(dict(round=i+1, build=build, shape="fresh" if tagged else "plain",
                                      compact=False, **result)), flush=True)
            builds = builds[1:] + builds[:1]
        return

    templates = {
        shape: [fixture("untagged" if shape == "plain" else "dynamic", 555+i,
                        rotation=i if shape == "permuted" else 0,
                        bank=i if shape == "churn" else 0)[:2] for i in range(8)]
        for shape in ("plain", "stable", "permuted", "churn")
    }
    # Eight disjoint banks force a dictionary miss every batch while bounding
    # run cardinality. The permuted case changes only the tag-to-ID assignment.
    cases = [("original", "plain", "untagged", False),
             ("candidate", "plain", "untagged", False)]
    for shape in ("stable", "permuted", "churn"):
        for build in ("previous", "candidate"):
            cases.append((build, shape, "dynamic", False))
    for build in ("previous", "candidate"):
        cases.append((build, "permuted", "rollups", False))
    for case in ("dynamic", "rollups"):
        cases.append(("candidate", "permuted", case, True))
    for i in range(args.rounds):
        for build, shape, case, compact in cases:
            result = run(getattr(args, build), case, templates[shape], args.seconds, compact)
            print(json.dumps(dict(round=i+1, build=build, shape=shape, compact=compact,
                                  **result)), flush=True)
        cases = cases[5:] + cases[:5]


if __name__ == "__main__":
    main()
