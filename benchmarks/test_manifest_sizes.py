"""Check the size model against actual v5 publications and rollover boundaries."""

import csv
import unittest
from pathlib import Path

from manifest_sizes import layout


class ManifestSizesTest(unittest.TestCase):
    def test_rustfs_replays(self):
        with Path(__file__).with_name("manifest-v5.csv").open(newline="") as stream:
            runs = [row for row in csv.DictReader(stream) if row["format"] == "v5"]
        self.assertTrue(runs)
        for row in runs:
            with self.subTest(leaf=row["threshold"], fanout=row["fanout"]):
                result = layout(int(row["n"]), int(row["threshold"]), int(row["fanout"]))
                self.assertEqual(
                    result[:3],
                    tuple(int(row[key]) for key in ("manifest_bytes", "largest", "snapshot_puts")),
                )

    def test_first_parent_waits_for_the_next_append(self):
        self.assertEqual(layout(0, 128, 128), (0, 0, 0, 0))
        before = layout(16385, 128, 128)
        after = layout(16386, 128, 128)
        self.assertEqual(before[2:], (128, 1))
        self.assertEqual(after[2:], (129, 2))
        self.assertEqual(after[0] - before[0], 110 + 49 + 2 * 48)

    def test_pending_parent_delays_a_leaf(self):
        # With one fragment per leaf the fourth append must retain two
        # direct fragments while the two existing leaves become a parent.
        self.assertEqual(layout(4, 1, 2), (158 + 207 + 256 + 255, 256, 3, 2))
