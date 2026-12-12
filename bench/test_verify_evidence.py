import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from verify_evidence import check_order, identical


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.items = ["one", "two"]
        for k in self.items:
            (self.root / (k + ".hdr")).write_bytes(b"HDR")
        self.add("one", "2026-12-12T11:24:00.01Z")
        self.add("two", "2026-12-12T11:25:17.003812222Z")

    def add(self, name, stamp):
        doc = {"started_utc": stamp, "duration_ms": 60000, "warmup_ms": 15000}
        (self.root / (name + ".json")).write_text(json.dumps(doc))

    def test_timeline(self):
        check_order(self.root, self.items)
        with self.assertRaisesRegex(ValueError, "overlap"):
            check_order(self.root, list(reversed(self.items)))
        self.add("two", "2026-12-12T11:25:14Z")
        with self.assertRaisesRegex(ValueError, "overlap"):
            check_order(self.root, self.items)

    def test_incomplete_pair(self):
        (self.root / "one.hdr").unlink()
        with self.assertRaisesRegex(ValueError, "inventory"):
            check_order(self.root, self.items)

    def test_reject_unplanned_result(self):
        self.add("extra", "2026-12-12T11:28:00Z")
        with self.assertRaisesRegex(ValueError, "inventory"):
            check_order(self.root, self.items)

    def test_changed_report(self):
        identical(self.root, self.root, ["two.json"])
        (self.root / "new").mkdir()
        (self.root / "new/two.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "two.json"):
            identical(self.root, self.root / "new", ["two.json"])
