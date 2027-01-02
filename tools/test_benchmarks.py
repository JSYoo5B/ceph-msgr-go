import unittest
from unittest.mock import patch

import benchmarks


class BenchmarkCoverage(unittest.TestCase):
    def test_new_package_and_test_helper(self):
        with patch("benchmarks.output", return_value="new /repo/new\nhelper /repo/internal/alloctest"), \
             patch("benchmarks.Path.cwd", return_value=benchmarks.Path("/repo")), \
             patch("benchmarks.Path.rglob", return_value=[]):
            product, excluded = benchmarks.inventory()
        self.assertEqual(excluded, {"internal/alloctest": "allocation refusal assertions"})
        rows = benchmarks.results(product, [dict(Package="new", Action="skip")])
        self.assertEqual(rows["new"]["skipped"], [])
        self.assertEqual(rows["new"]["status"], "missing")

    def test_only_go_reports_throughput(self):
        for name in ("BenchmarkMessageFrame/small/crc/write", "BenchmarkLinkOwnership/4MiB/send"):
            line = f"{name} 8 125 ns/op 42 B/op 1 allocs/op"
            self.assertNotIn("MB/s", benchmarks.measurement(line))
            self.assertEqual(benchmarks.measurement(line + " 12.34 MB/s")["MB/s"], 12.34)

    def test_outcomes(self):
        events = [dict(Package="a", Action="output", Test="BenchmarkA", Output="--- SKIP: BenchmarkA"),
                  dict(Package="a", Action="skip", Test="BenchmarkA"),
                  dict(Package="a", Action="pass"),
                  dict(Package="b", Action="fail"),
                  dict(Package="c", Action="output",
                       Output="BenchmarkC/4KiB-2\t"),
                  dict(Package="a", Action="output", Output="PASS\n"),
                  dict(Package="c", Action="output", Output="8 125 ns/op 12 MB/s 42 B/op 1 allocs/op"),
                  dict(Package="c", Action="pass")]
        rows = benchmarks.results({k: k for k in "abc"}, events)
        self.assertEqual([r["status"] for r in rows.values()], ["skipped", "failed", "measured"])
        self.assertEqual(rows["a"]["skipped"], ["BenchmarkA"])
        self.assertEqual(rows["c"]["measurements"][0]["B/op"], 42)


if __name__ == "__main__":
    unittest.main()
