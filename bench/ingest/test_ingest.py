import json
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path

import humemdb

import ingest


class IngestTest(unittest.TestCase):
    def test_smoke(self):
        script = Path(__file__).with_name("ingest.py")
        output = subprocess.check_output([sys.executable, "-I", script, "--smoke"])
        manifest, *cases = map(json.loads, output.splitlines())
        self.assertTrue(manifest["smoke"])
        self.assertEqual(manifest["rows"], 7)
        self.assertEqual(manifest["inputs"]["matrix"]["bytes"], 7 * 768 * 4)
        self.assertEqual(set(manifest["inputs"]), set(ingest.FORMATS))
        for source in manifest["inputs"].values():
            self.assertEqual(len(bytes.fromhex(source["sha256"])), 32)
        self.assertCountEqual(
            cases,
            [
                {"format": kind, "mode": mode, "repeat": 1, "verified": True}
                for kind in ingest.FORMATS
                for mode in ingest.MODES
            ],
        )

    def test_reject_wrong_value(self):
        with closing(humemdb.connect(":memory:")) as db:
            db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
            db.execute("INSERT INTO t VALUES (0, ?)", (ingest.vector(1),))
            with self.assertRaisesRegex(ValueError, "value mismatch"):
                ingest.verify(db, 1, True)

    def test_summary(self):
        samples = [{"rows_s": rate} for rate in (8, 2, 5)]
        self.assertEqual(ingest.summarize(samples), {"rows_s": {"median": 5, "min": 2, "max": 8}})
        with self.assertRaises(ValueError):
            ingest.summarize(samples[:2])
        with self.assertRaises(ValueError):
            ingest.summarize([*samples[:2], {}])


if __name__ == "__main__":
    unittest.main()
