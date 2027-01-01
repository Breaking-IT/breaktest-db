"""Check interleaved release runs and produce a Markdown CI summary.

Use on the JSON from run_profile_bench.py, not a comparison of two medians.
A slowdown is flagged only when a one-sided paired sign test rejects equal
probability of better and worse runs after adjusting for all measurements.
"""

import argparse
import json
import math
from pathlib import Path
from statistics import median

METRICS = (
    "peak_rows_s",
    "rows_per_s",
    "ingest_cpu_ms",
    "cpu_ms",
    "live_rss_mib",
    "peak_mib",
    "live_p95_us",
    "query_p95_us",
    "seal_ms",
    "bundle_bytes",
)
FASTER_WHEN_HIGHER = {"peak_rows_s", "rows_per_s"}
MEMORY_MARGIN_PCT = 5.0
BUNDLE_MARGIN_PCT = 0.1


def sign_probability(changes):
    # Ties count against evidence of regression. Keep the denominator fixed
    # so a metric with only one non-tied observation cannot trigger a failure.
    n = len(changes)
    slower = sum(change > 0 for change in changes)
    return sum(math.comb(n, k) for k in range(slower, n + 1)) / 2**n


def report(samples):
    lines = [
        "## Native release comparison",
        "",
        "Paired median changes are relative to the baseline. Higher throughput is better. "
        "The other metrics favor lower values. An alert requires a one-sided sign test "
        "with family-wise significance 0.05 across both modes (Bonferroni). "
        "Live RSS in either mode and embedded peak memory also require a paired median increase above "
        f"{MEMORY_MARGIN_PCT:g}%. Bundle size has a {BUNDLE_MARGIN_PCT:g}% margin. "
        "A pass does not establish equivalence.",
        "",
        "| Mode | Measure | Baseline | Candidate | Paired change | Slower pairs | Alert |",
        "| --- | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    failures = []
    metrics = METRICS
    for optional in ("aggregate_us", "grouped_us"):
        if any(optional in row for rows in samples.values() for row in rows):
            if any(optional not in row for rows in samples.values() for row in rows):
                raise ValueError(f"{optional} requires matching benchmark drivers")
            metrics += (optional,)
    for mode in ("embedded", "server"):
        base, candidate = [samples[f"{mode}_{name}"] for name in ("base", "profile")]
        if len(base) != len(candidate) or len(base) < 12:
            raise ValueError("use at least 12 complete pairs for each mode")
        for key in ("live_sha256", "results_sha256"):
            if key not in base[0] and mode == "server" and key == "live_sha256":
                continue
            if len({r[key] for r in base + candidate}) != 1:
                raise ValueError(f"{mode} {key} mismatch")
        for key in metrics:
            a, b = ([r[key] for r in rows] for rows in (base, candidate))
            if not all(math.isfinite(x) and x > 0 for x in a + b):
                raise ValueError(f"invalid {mode} {key}")
            changes = [100 * (y / x - 1) for x, y in zip(a, b)]
            adverse = [-v for v in changes] if key in FASTER_WHEN_HIGHER else changes
            alert = sign_probability(adverse) <= 0.05 / (2 * len(metrics))
            status = "review" if alert else ""
            margin = None
            if key == "live_rss_mib" or (mode == "embedded" and key == "peak_mib"):
                margin = MEMORY_MARGIN_PCT
            elif key == "bundle_bytes":
                margin = BUNDLE_MARGIN_PCT
            change = f"{median(changes):+.2f}%"
            if alert and margin is not None:
                # Compare ratios directly to include the exact boundary.
                ratio = median(y / x for x, y in zip(a, b))
                if ratio <= 1 + margin / 100:
                    alert = False
                    status = "within margin"
                elif change == f"{margin:+.2f}%":
                    # Avoid displaying a failed comparison as exactly at the limit.
                    change = f">{margin:g}%"
            if alert:
                failures.append(f"{mode}.{key}")
            lines.append(
                f"| {mode} | {key} | {median(a):,.3f} | {median(b):,.3f} | "
                f"{change} | {sum(x>0 for x in adverse)}/{len(a)} | "
                f"{status} |"
            )
    return "\n".join(lines), failures


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("comparison", type=Path)
    args = parser.parse_args()
    summary, failures = report(json.loads(args.comparison.read_bytes())["samples"])
    print(summary)
    if failures:
        raise SystemExit("Consistent regression in " + ", ".join(failures))
