"""Publish paired product and concurrent chart results without hiding data errors."""

import argparse
import json
import math
from pathlib import Path
from statistics import median

from check_run_performance import report, sign_probability


def mixed_report(samples):
    base, candidate = samples["baseline"], samples["candidate"]
    if len(base) != len(candidate) or len(base) < 12:
        raise ValueError("expected at least 12 complete mixed pairs")
    for key in ("chart_sha256", "analytical_sha256"):
        if not base[0][key] or len({row[key] for row in base + candidate}) != 1:
            raise ValueError(f"{key} mismatch")
    metrics = ("batch_p95_ms", "live_p95_ms", "saved_p95_ms", "analytical_p95_ms")
    lines = [
        "### Concurrent ingestion, charts and grouped reads",
        "",
        "Positive changes mean slower requests. Review uses a one-sided paired "
        "sign test with a 5% family-wise error rate over four latency measures.",
        "",
        "| p95 (ms) | Baseline | Candidate | Paired change | Slower pairs | Alert |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    failures = []
    for key in metrics:
        a, b = ([row[key] for row in rows] for rows in (base, candidate))
        if not all(math.isfinite(x) and x > 0 for x in a + b):
            raise ValueError(f"invalid {key}")
        changes = [100 * (y / x - 1) for x, y in zip(a, b)]
        alert = sign_probability(changes) <= 0.05 / len(metrics)
        if alert:
            failures.append(key)
        lines.append(
            f"| {key} | {median(a):.3f} | {median(b):.3f} | {median(changes):+.2f}% "
            f"| {sum(x > 0 for x in changes)}/{len(a)} | {'review' if alert else ''} |"
        )
    return "\n".join(lines), failures


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--mixed", action="store_true")
    args = parser.parse_args()
    check = mixed_report if args.mixed else report
    summary, alerts = check(json.loads(args.source.read_bytes())["samples"])
    print(summary)
    if alerts:
        print(f"::warning::{args.source.stem} regression in {', '.join(alerts)}")
