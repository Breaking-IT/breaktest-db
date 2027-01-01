"""Compare complete TSBS jobs only after checking the data, samples and query fingerprints."""

import argparse
import json
import math
from pathlib import Path
from statistics import median

SERVERS = {
    "bt": ("native", "BreakTest DB"),
    "pg": ("timescale", "TimescaleDB"),
    "i": ("influx1", "InfluxDB 1.8"),
    "core": ("influx3", "InfluxDB 3"),
    "ch": ("clickhouse", "ClickHouse"),
    "q": ("questdb", "QuestDB"),
}


def read(path):
    with path.open() as stream:
        return [json.loads(line) for line in stream]


def table(columns, rows):
    print("| " + " | ".join(columns) + " |")
    print("|---|" + "---:|" * (len(columns) - 1))
    for row in rows:
        print("| " + " | ".join(row) + " |")
    print()


def compare(folder, factor):
    count = factor * 8640000
    (source,) = read(folder / f"gen{factor}000.jsonl")
    print(f"## {factor*1000:,} hosts and {count:,} rows\n")
    loads, modes = [], {}
    expected = {}
    for key, (engine, name) in SERVERS.items():
        path = folder / f"{key}{factor}.jsonl"
        fixture, load, *checks, resource = read(path)
        assert fixture["fixture_sha256"] == source["fixture_sha256"], path
        assert resource["engine"] == engine and resource["oom"] == 0, path
        assert load["rows"] == count and math.isclose(
            load["rows_s"], count / load["ack_s"]
        )
        assert resource["allocated"] > resource["empty"] >= 0
        assert math.isclose(
            resource["server_cpu"],
            sum(r["cpu_delta"] for r in [fixture, load, *checks]),
            abs_tol=1,
        )
        loads.append(
            [
                name,
                f'{load["rows_s"]:,.0f}',
                f'{load["ack_s"]:.1f}',
                f'{load["cpu_delta"]:.1f}',
                f'{resource["working_peak"]/2**20:.1f}',
                f'{resource["peak"]/2**20:.1f}',
                f'{(resource["allocated"]-resource["empty"])/2**20:,.1f}',
            ]
        )
        paths = ["native", "influxql"] if key == "bt" else ["native"]
        assert len(checks) == 15 * len(paths)
        for mode in paths:
            label = "BT " + mode if key == "bt" else name
            queries = {r["query"]: r for r in checks if r["mode"] == mode}
            assert len(queries) == 15, path
            modes[label] = queries
            for family, r in queries.items():
                if not r["verified"]:
                    assert r["error"]
                    continue
                assert (
                    len(r["samples_ms"]) == 3 and median(r["samples_ms"]) == r["p50_ms"]
                )
                assert min(r["samples_ms"]) > 0
                assert r["requests_sha256"] == expected.setdefault(
                    family, r["requests_sha256"]
                ), (label, family)
    assert len(expected) == 15
    assert all(set(q) == set(expected) for q in modes.values())
    table(
        [
            "Engine",
            "Rows/s",
            "Ack s",
            "Load CPU s",
            "Anon + shared MiB",
            "Peak MiB",
            "Disk growth MiB",
        ],
        loads,
    )
    table(
        ["Query path", "Verified", "Read CPU s", "Warm median sum ms"],
        [
            [
                name,
                str(sum(r["verified"] for r in queries.values())) + "/15",
                f'{sum(r["cpu_delta"] for r in queries.values()):.1f}',
                f'{sum(r["p50_ms"] for r in queries.values()):,.1f}'
                if all(r["verified"] for r in queries.values())
                else "—",
            ]
            for name, queries in modes.items()
        ],
    )
    table(
        ["Median ms", *modes],
        [
            [
                family,
                *[
                    f'{q[family]["p50_ms"]:,.2f}' if q[family]["verified"] else "—"
                    for q in modes.values()
                ],
            ]
            for family in expected
        ],
    )


def controls(folder):
    rows = []
    hashes = {}
    (source,) = read(folder / "gen1000.jsonl")
    for key, label in [("d", "Original"), ("t", "Adjusted")]:
        fixture, load, *checks, resource = read(folder / f"core1{key}.jsonl")
        assert fixture["fixture_sha256"] == source["fixture_sha256"]
        assert resource["engine"] == "influx3" and resource["oom"] == 0
        assert load["rows"] == 8640000
        assert len(checks) == len({c["query"] for c in checks}) == 3
        for c in checks:
            name = c["query"]
            assert c["verified"] and c["requests_sha256"] == hashes.setdefault(
                name, c["requests_sha256"]
            )
            a, b = c["cast_ms"], c["timestamp_ms"]
            assert len(a) == len(b) == 10 and min(a + b) > 0
            rows.append(
                [
                    label,
                    name,
                    f"{median(a):.2f}",
                    f"{median(b):.2f}",
                    str(sum(y < x for x, y in zip(a, b))) + "/10",
                ]
            )
    assert len(hashes) == 3
    print("## InfluxDB 3 paired control at 1,000 hosts\n")
    table(
        [
            "Settings",
            "Query",
            "Cast column ms",
            "Timestamp bounds ms",
            "Timestamp wins",
        ],
        rows,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    if not __debug__:
        parser.error("checks require assertions")
    args = parser.parse_args()
    for factor in [1, 10]:
        compare(args.folder, factor)
    if (args.folder / "core1d.jsonl").exists():
        controls(args.folder)
