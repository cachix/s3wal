"""Checks for the Linux pressure comparison. No network or Rust build needed."""

import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

import compare


def soak_log():
    writers = "".join(
        f"soak_writer={i} completed=1 drained=1 gap_ms={500 + i} retries=0\n" for i in range(32)
    )
    return writers + (
        "soak_pressure readers=2 get_kib=256 reads=400 elapsed_ms=2000\n"
        "soak_writers=32 seconds=1 rtt_ms=5 completed=32 batches=64 keys=130 http=260 drain_ms=1000\n"
        "test result: ok. 1 passed; 0 failed; 146 filtered out\n"
    )


class ComparisonTest(unittest.TestCase):
    def test_allowed_cpus_are_on_different_cores(self):
        cores = {0: "0,2", 1: "1,3", 2: "0,2", 3: "1,3"}
        self.assertEqual(compare.cpu_pair({0, 2, 3}, cores), ([0, 3], [1, 2]))
        with self.assertRaises(ValueError):
            compare.cpu_pair({0, 2}, cores)

    def test_charge_outside_work_and_busy_siblings(self):
        before = {"time": 0, "busy": {0: 0, 1: 0, 2: 0}, "children": 5}
        after = {"time": 10, "busy": {0: 10, 1: 10, 2: 2}, "children": 24}
        stats = compare.accounting(before, after, [0, 1], [2])
        self.assertEqual(stats["child_cpu_s"], 19)
        self.assertEqual(stats["sibling_cpu_s"], 2)
        self.assertAlmostEqual(stats["outside"], 0.15)
        after["children"] = 25.01
        self.assertAlmostEqual(compare.accounting(before, after, [0, 1], [2])["outside"], 0.10)

    def test_audited_measurement(self):
        stats = compare.parse(soak_log(), 5, 1)
        self.assertEqual(stats["gap_ms"], 531)
        self.assertEqual(stats["batches_s"], 32)
        self.assertEqual(stats["read_mib_s"], 50)
        self.assertEqual(stats["http_key"], 2)

    def test_reject_incomplete_or_mismatched_trials(self):
        for text, change in (
            ("test result: ok", "test result: FAILED"),
            ("soak_writer=0 ", "soak_writer=1 "),
            ("completed=32", "completed=31"),
            ("readers=2", "readers=0"),
            ("drain_ms=1000", "drain_ms=700"),
            ("rtt_ms=5", "rtt_ms=30"),
        ):
            with self.subTest(field=text), self.assertRaises(ValueError):
                compare.parse(soak_log().replace(text, change), 5, 1)

    def test_order_and_noisy_trial(self):
        revisions = {"head": "b", "base": "a"}
        rows = []
        for i, (side, ms) in enumerate(compare.ORDER, 1):
            rows.append(dict(compare.parse(soak_log(), 5, 1), run=i, side=side, ms=ms, outside=0))
        for delay in (5, 30):
            self.assertEqual(
                [r["side"] for r in rows if r["ms"] == delay], ["base", "head", "head", "base"]
            )
        rows[0]["gap_ms"] = 700
        report, noisy = compare.summarize(revisions, rows)
        self.assertFalse(noisy)
        self.assertIn("worst gap of 700 ms", report)
        rows[1]["outside"] = 0.2
        report, noisy = compare.summarize(revisions, rows)
        self.assertTrue(noisy)
        self.assertIn("Inconclusive", report)
        self.assertNotIn("averaged", report)

    def test_pressure_command_fails_closed(self):
        error = subprocess.CalledProcessError(1, ["bash"])
        with (
            patch("compare.subprocess.run", side_effect=error),
            self.assertRaises(subprocess.CalledProcessError),
        ):
            compare.measure(Path("."), "binary", Path("/dev/null"), [0, 8], 5, 1)
