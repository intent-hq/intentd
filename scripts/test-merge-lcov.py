#!/usr/bin/env python3
"""Offline tests for scripts/merge-lcov.py."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/merge-lcov.py"


class MergeLcovTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="merge-lcov-")
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)

    def write(self, name: str, content: str) -> Path:
        path = self.dir / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def run_merge(self, *args):
        return subprocess.run(
            [sys.executable, "-I", "-B", str(SCRIPT), *args],
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_merges_line_function_and_branch_counts_and_passes_floor(self):
        s1 = self.write(
            "s1.info",
            "TN:\nSF:src/a.rs\nFN:1,foo\nFN:10,bar\nFNDA:2,foo\nFNDA:0,bar\n"
            "DA:1,2\nDA:2,2\nDA:10,0\nDA:11,0\nBRDA:2,0,0,1\nBRDA:2,0,1,-\nend_of_record\n",
        )
        s2 = self.write(
            "s2.info",
            "TN:\nSF:src/a.rs\nFN:1,foo\nFN:10,bar\nFNDA:1,foo\nFNDA:3,bar\n"
            "DA:1,1\nDA:2,0\nDA:10,3\nDA:11,0\nBRDA:2,0,0,2\nBRDA:2,0,1,4\nend_of_record\n",
        )
        out = self.dir / "merged.info"
        summary = self.dir / "summary.txt"
        result = self.run_merge(
            "--floor", "75",
            "--expected-shards", "2",
            "--output", str(out),
            "--summary", str(summary),
            str(s1), str(s2),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        merged = out.read_text(encoding="utf-8")
        self.assertIn("DA:1,3\n", merged)
        self.assertIn("DA:2,2\n", merged)
        self.assertIn("DA:10,3\n", merged)
        self.assertIn("DA:11,0\n", merged)
        self.assertIn("LF:4\nLH:3\n", merged)
        self.assertIn("FNDA:3,foo\nFNDA:3,bar\nFNF:2\nFNH:2\n", merged)
        self.assertIn("BRDA:2,0,0,3\nBRDA:2,0,1,4\nBRF:2\nBRH:2\n", merged)
        self.assertIn("75.00%", summary.read_text(encoding="utf-8"))

    def test_fails_when_below_floor(self):
        s1 = self.write("s1.info", "SF:src/a.rs\nDA:1,1\nDA:2,0\nend_of_record\n")
        out = self.dir / "merged.info"
        result = self.run_merge("--floor", "80", "--output", str(out), str(s1))
        self.assertEqual(result.returncode, 1)
        self.assertIn("below the 80% floor", result.stderr)

    def test_fails_with_tooling_error_on_wrong_shard_count_or_empty_shard(self):
        s1 = self.write("s1.info", "SF:src/a.rs\nDA:1,1\nend_of_record\n")
        empty = self.write("empty.info", "")
        out = self.dir / "merged.info"
        wrong_count = self.run_merge("--expected-shards", "3", "--output", str(out), str(s1))
        self.assertEqual(wrong_count.returncode, 3)
        empty_res = self.run_merge("--output", str(out), str(empty))
        self.assertEqual(empty_res.returncode, 3)


if __name__ == "__main__":
    unittest.main()
