import datetime as dt
from types import SimpleNamespace
import unittest

from compare_telegraf import check
from migrate_telegraf import NET, batches, bounds, flush_groups, plan, window


class ReplayTests(unittest.TestCase):
    def test_day(self):
        args = SimpleNamespace(day=dt.date(2026, 12, 14))
        start, end = bounds(args)
        self.assertEqual(end - start, 86400000000)
        self.assertIn("time < '2026-12-15 00:00+00'", window(args))

    def test_sparse_network_fields(self):
        cols = dict.fromkeys(NET, "numeric")
        cols.update(time="timestamptz", host="text", interface="text", icmp_msgs="int8")
        fields, expr, names = plan("net", cols)
        self.assertEqual(len(fields), 13)
        self.assertEqual(names["extra_fields"], ["icmp_msgs"])
        self.assertIn('ROW("icmp_msgs") IS NULL', expr[-1])

    def test_label_collision(self):
        cols = {"time": "timestamptz", "app.label": "text"}
        self.assertEqual(plan("cpu", cols)[2]["app_label"], "app.label")
        with self.assertRaises(ValueError):
            plan("cpu", dict(cols, app_label="text"))

    def test_preserve_equal_times(self):
        rows = [b"[1,null]", b"[1,10]"] * 9000
        parts = list(batches(rows))
        self.assertEqual([len(x) for x in parts], [16384, 1616])
        self.assertEqual(parts[0] + parts[1], rows)

    def test_rollup_boundary(self):
        rows = [b"[3599999999,1]", b"[3600000000,2]", b"[3600000000,3]"]
        self.assertEqual([list(g) for g in flush_groups(rows, True)], [rows[:1], rows[1:]])

    def test_bucket_comparison(self):
        row = [0, "host", 20, 1, 2**60, 3.5]
        check([row], [row[:-1] + [3.50000000001]])
        for bad in ([], [row, row], [row[:4] + [2**60 + 1, 3.5]]):
            with self.assertRaises(ValueError):
                check([row], bad)


if __name__ == "__main__":
    unittest.main()
