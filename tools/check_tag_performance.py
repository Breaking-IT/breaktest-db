"""Small same-machine regression gate for PRs. Avoid absolute CPU-speed cutoffs."""

from bench_tag_concurrency import fixture, run
import argparse
import json
from pathlib import Path
import statistics

CASES = ("untagged", "permuted", "churn", "fresh", "rollups")
# These are guardrails against large regressions on shared CI runners.
MINIMUM = dict(permuted=0.75, churn=0.55, fresh=0.35, rollups=0.65)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--rounds", default=3, type=int)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("positive round count required")
    frames = {}
    observed = {case: [] for case in CASES}
    for case in CASES[:-1]:
        frames[case] = [
            fixture(
                "untagged" if case == "untagged" else "dynamic",
                555 + i,
                rotation=i if case == "permuted" else 0,
                bank=i if case in ("fresh", "churn") else 0,
            )[:2]
            for i in range(40 if case == "fresh" else 8)
        ]
    frames["rollups"] = frames["permuted"]
    for i in range(args.rounds):
        offset = (2 * i) % len(CASES)
        for case in CASES[offset:] + CASES[:offset]:
            stats = run(
                args.binary,
                case if case in ("untagged", "rollups") else "dynamic",
                frames[case],
                40 if case == "fresh" else 100,
            )
            observed[case].append(stats["rows_per_s"])
    medians = {k: statistics.median(v) for k, v in observed.items()}
    ratios = {k: medians[k] / medians["untagged"] for k in MINIMUM}
    print(
        json.dumps(
            dict(rows_s=observed, medians=medians, ratios=ratios, minimum=MINIMUM)
        )
    )
    failed = [k for k in MINIMUM if ratios[k] < MINIMUM[k]]
    if failed:
        raise SystemExit("Tag throughput below relative floor for " + ", ".join(failed))


if __name__ == "__main__":
    main()
