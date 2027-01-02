"""Verify matching TSBS requests and show changes within each read path."""

import argparse
from pathlib import Path
from statistics import median

from scale_report import read, table


def results(folder, k):
    (source,) = read(folder / f"gen{k}000.jsonl")
    count = k * 8640000
    hashes = {}
    runs = {}
    resources = []
    for build in ["before", "after"]:
        path = folder / f"{build}{k}.jsonl"
        fixture, load, *checks, resource = read(path)
        assert fixture["fixture_sha256"] == source["fixture_sha256"]
        assert load["rows"] == count and load["hosts"] == k * 1000
        assert resource["oom"] == 0 and resource["engine"] == "native"
        assert len(checks) == 30
        for mode in ["native", "influxql"]:
            queries = {c["query"]: c for c in checks if c["mode"] == mode}
            assert len(queries) == 15
            runs[build, mode] = queries
            for key, c in queries.items():
                if not c["verified"]:
                    assert c["error"]
                    continue
                assert (
                    len(c["samples_ms"]) == 3 and median(c["samples_ms"]) == c["p50_ms"]
                )
                assert (
                    hashes.setdefault(key, c["requests_sha256"]) == c["requests_sha256"]
                )
        resources.append(
            [
                build,
                f'{load["rows_s"]:,.0f}',
                f'{load["cpu_delta"]:.1f}',
                f'{resource["working_peak"]/2**20:.1f}',
                f'{resource["peak"]/2**20:.1f}',
                f'{(resource["allocated"]-resource["empty"])/2**20:.2f}',
            ]
        )
    assert len(hashes) == 15 and all(set(q) == set(hashes) for q in runs.values())
    print(f"## {k*1000:,} hosts · {count:,} rows\n")
    table(
        [
            "Build",
            "Rows/s",
            "Load CPU s",
            "Anon + shared MiB",
            "Peak MiB",
            "Disk growth MiB",
        ],
        resources,
    )
    table(
        ["Build", "Path", "Verified", "Read CPU s", "First request ms"],
        [
            [
                b,
                m,
                str(sum(c["verified"] for c in q.values())) + "/15",
                f'{sum(c["cpu_delta"] for c in q.values()):,.2f}',
                f'{q["single-groupby-1-1-1"]["warmup_ms"]:,.2f}',
            ]
            for (b, m), q in runs.items()
        ],
    )

    def pair(mode, key):
        x, y = (runs[b, mode][key].get("p50_ms") for b in ["before", "after"])
        return [f"{v:,.2f}" if v else "—" for v in [x, y]] + [
            f"{x/y:.2f}×" if x and y else "—"
        ]

    table(
        [
            "Family",
            "JSON before",
            "JSON after",
            "Speedup",
            "InfluxQL before",
            "InfluxQL after",
            "Speedup",
        ],
        [[key, *pair("native", key), *pair("influxql", key)] for key in hashes],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    if not __debug__:
        parser.error("checks require assertions")
    args = parser.parse_args()
    for k in (1, 10):
        results(args.folder, k)
