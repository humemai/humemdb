"""Checks that do not require the experimental Rust binding."""

import tempfile
import unittest
from pathlib import Path

from same_writer import compare


class SameWriterTest(unittest.TestCase):
    def test_extend_only_mixed_or_noisy_blocks(self):
        for ratios in ([1, 1, 1], [1.01, 0.99, 1.01], [0.7, 0.8, 0.77]):
            self.assertTrue(compare.extend(ratios))
        for ratios in ([0.85, 0.86, 0.87], [1.12, 1.14, 1.13]):
            self.assertFalse(compare.extend(ratios))

    def test_duplicate_at_the_end_after_two_batches(self):
        import pyarrow.parquet as pq

        for layout in compare.WIDTH:
            with self.subTest(layout=layout), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                receipt = compare.generate(root, layout, True)
                good = pq.read_table(root / "valid.parquet")
                bad = pq.read_table(root / "duplicate.parquet")
                self.assertGreater(receipt["rows"], 4096)
                self.assertEqual(good.num_rows, receipt["rows"])
                self.assertTrue(good["val"].equals(bad["val"]))
                ids = bad["id"].to_pylist()
                self.assertEqual(ids[-1], 0)
                self.assertEqual(len(set(ids)), len(ids))
                self.assertTrue(set(ids[:-1]).isdisjoint(good["id"].to_pylist()))
