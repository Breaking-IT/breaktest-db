"""Regression tests for the CI comparison itself."""

import unittest
from check_run_performance import METRICS, report


def series():
    return {
        mode + "_" + version: [
            dict.fromkeys(METRICS, 100)
            | {"live_sha256": "abc", "results_sha256": "def"}
            for _ in range(16)
        ]
        for mode in ("embedded", "server")
        for version in ("base", "profile")
    }


class RunPerformance(unittest.TestCase):
    def test_outlier_and_improvements(self):
        samples = series()
        samples["server_profile"][0]["peak_mib"] = 5000
        for row in samples["embedded_profile"]:
            row["rows_per_s"] *= 2
            row["query_p95_us"] /= 2
        self.assertEqual(report(samples)[1], [])

    def test_joint_slowdowns(self):
        samples = series()
        for row in samples["server_profile"]:
            row["peak_rows_s"] -= 1
            row["cpu_ms"] += 1
        self.assertEqual(report(samples)[1], ["server.peak_rows_s", "server.cpu_ms"])

    def test_optional_aggregate_latency(self):
        for metric in ("aggregate_us", "grouped_us"):
            samples = series()
            for key, rows in samples.items():
                for row in rows:
                    row[metric] = 101 if key == "server_profile" else 100
            self.assertEqual(report(samples)[1], [f"server.{metric}"])
            del samples["embedded_base"][0][metric]
            with self.assertRaises(ValueError):
                report(samples)

    def test_bad_samples(self):
        for key, value in [
            ("cpu_ms", 0),
            ("query_p95_us", float("nan")),
            ("results_sha256", "different"),
        ]:
            samples = series()
            samples["server_profile"][0][key] = value
            with self.assertRaises(ValueError):
                report(samples)
        samples = series()
        samples["embedded_base"].pop()
        with self.assertRaises(ValueError):
            report(samples)


if __name__ == "__main__":
    unittest.main()
