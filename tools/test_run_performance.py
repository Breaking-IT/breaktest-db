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
    def test_embedded_peak_margin_is_inclusive_and_specific(self):
        samples = series()
        for mode in ("embedded", "server"):
            for row in samples[f"{mode}_profile"]:
                row["peak_mib"] += 5
        summary, failures = report(samples)
        self.assertIn("+5.00% | 16/16 | within margin", summary)
        self.assertEqual(failures, ["server.peak_mib"])

    def test_live_rss_margin_in_both_modes(self):
        for increase in (4.99, 5, 5.01):
            with self.subTest(increase=increase):
                samples = series()
                for mode in ("embedded", "server"):
                    for row in samples[f"{mode}_profile"]:
                        row["live_rss_mib"] += increase
                summary, failures = report(samples)
                if increase <= 5:
                    self.assertEqual(summary.count("within margin"), 2)
                    self.assertEqual(failures, [])
                else:
                    self.assertEqual(failures, ["embedded.live_rss_mib", "server.live_rss_mib"])

    def test_embedded_peak_uses_median_of_paired_ratios(self):
        samples = series()
        base, candidate = samples["embedded_base"], samples["embedded_profile"]
        # The ratio of medians exceeds 5%, but most pairs increase by 4%.
        for i, (a, b) in enumerate(zip(base, candidate)):
            a["peak_mib"] = 20 + i
            b["peak_mib"] = a["peak_mib"] * (1.2 if i in (7, 8) else 1.04)
        self.assertEqual(report(samples)[1], [])
        for a, b in zip(base, candidate):
            b["peak_mib"] = a["peak_mib"] * 1.0501
        self.assertEqual(report(samples)[1], ["embedded.peak_mib"])

    def test_embedded_peak_scales_with_baseline(self):
        for baseline, expected in [(10, ["embedded.peak_mib"]), (40, [])]:
            with self.subTest(baseline=baseline):
                samples = series()
                for row in samples["embedded_base"]:
                    row["peak_mib"] = baseline
                for row in samples["embedded_profile"]:
                    row["peak_mib"] = baseline + 1
                self.assertEqual(report(samples)[1], expected)

    def test_embedded_peak_still_requires_consistency(self):
        samples = series()
        for row in samples["embedded_profile"][:10]:
            row["peak_mib"] += 10
        self.assertEqual(report(samples)[1], [])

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
