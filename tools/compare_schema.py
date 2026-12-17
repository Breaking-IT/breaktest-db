"""Compare two release builds of examples/schema_bench.rs on the same host."""
import argparse
import json
from pathlib import Path
import statistics
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--pairs", type=int, default=8)
    args = parser.parse_args()
    if args.pairs < 2:
        parser.error("use at least two pairs")
    binaries = [args.baseline.resolve(), args.candidate.resolve()]
    if binaries[0].samefile(binaries[1]):
        parser.error("save a separate baseline binary first")

    samples = [[], []]
    reference = None
    for i in range(args.pairs):
        for index in ([0, 1] if i % 2 == 0 else [1, 0]):
            result = json.loads(subprocess.check_output([binaries[index]]))
            hashes = result["payload_sha256"], result["results_sha256"]
            if reference is None:
                reference = hashes
            if hashes != reference:
                raise SystemExit(f"payload or query mismatch in {binaries[index]}: {hashes} vs {reference}")
            samples[index].append(result)

    summary = {}
    for key in ("rows_per_s", "seal_ms", "query_p50_us", "query_p95_us", "bundle_bytes"):
        before, after = [[row[key] for row in group] for group in samples]
        median = statistics.median
        summary[key] = dict(baseline=median(before), candidate=median(after),
                            change_pct=round(100 * (median(after) / median(before) - 1), 2))
    print(json.dumps(dict(summary=summary, baseline=samples[0], candidate=samples[1]), indent=2))


if __name__ == "__main__":
    main()
