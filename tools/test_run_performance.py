"""Regression tests for the CI comparison itself."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from embedded_memory_bench import snapshot
from sustained_run_bench import linux_memory
from product_comparison import mixed_report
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
    def test_linux_rss_breakdown(self):
        with tempfile.TemporaryDirectory() as root:
            proc = Path(root)
            (proc / "status").write_text(
                "VmRSS: 5120 kB\nVmHWM: 8192 kB\nRssFile: 2048 kB\nRssAnon: 3072 kB\n"
            )
            (proc / "smaps").write_text(
                "1000-2000 r-xp 0 00:01 1 /tmp/app\nRss: 512 kB\nAnonymous: 0 kB\n"
                "2000-3000 rw-p 0 00:01 1 /tmp/app\nRss: 256 kB\nAnonymous: 128 kB\n"
                "3000-4000 r-xp 0 00:01 2 /tmp/other\nRss: 256 kB\nAnonymous: 0 kB\n"
            )
            with patch("embedded_memory_bench.Path", return_value=proc):
                self.assertEqual(snapshot(".", "/tmp/app"), dict(
                    rss=5120, anonymous=3072, file=2048, executable=640
                ))
            with patch("sustained_run_bench.Path", return_value=proc / "status"), patch("sys.platform", "linux"):
                self.assertEqual(linux_memory(1), dict(VmHWM=8, RssAnon=3, RssFile=2))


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

    def test_bundle_margin_does_not_mask_latency_or_throughput(self):
        for delta in (99, 100, 101):
            samples = series()
            for mode in ("embedded", "server"):
                for row in samples[mode + "_base"]:
                    row["bundle_bytes"] = 100_000
                for row in samples[mode + "_profile"]:
                    row["bundle_bytes"] = 100_000 + delta
                    row["rows_per_s"] = 99.99
                    row["query_p95_us"] = 100.01
            failures = set(report(samples)[1])
            expected = {"rows_per_s", "query_p95_us"}
            if delta > 100:
                expected.add("bundle_bytes")
            self.assertEqual(failures, {f"{m}.{k}" for m in ("embedded", "server") for k in expected})

    def test_mixed_alerts_and_integrity(self):
        sample = dict(batch_p95_ms=1, live_p95_ms=1, saved_p95_ms=1, analytical_p95_ms=1,
                      chart_sha256="chart", analytical_sha256="aggregate")
        samples = {k: [sample.copy() for _ in range(16)] for k in ("baseline", "candidate")}
        for row in samples["candidate"]:
            row.update(batch_p95_ms=1.1, live_p95_ms=1.2, analytical_p95_ms=0.3)
        self.assertEqual(mixed_report(samples)[1], ["batch_p95_ms", "live_p95_ms"])
        for key, bad in (("chart_sha256", "bad"), ("analytical_sha256", "bad"),
                         ("batch_p95_ms", float("nan")), ("saved_p95_ms", 0)):
            samples["baseline"][0][key] = bad
            with self.assertRaises(ValueError):
                mixed_report(samples)
            samples["baseline"][0][key] = sample[key]
        samples["candidate"].pop()
        with self.assertRaises(ValueError):
            mixed_report(samples)

    def test_rounded_overage_is_visible(self):
        samples = series()
        for row in samples["embedded_profile"]:
            row["peak_mib"] = 105.001
        summary, failures = report(samples)
        self.assertIn(">5% | 16/16 | review", summary)
        self.assertEqual(failures, ["embedded.peak_mib"])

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
