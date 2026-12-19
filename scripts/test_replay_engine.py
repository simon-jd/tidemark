import contextlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from replay_engine import summarize


class EngineRecords(unittest.TestCase):
    def test_reject_edited_trial(self):
        root = Path(__file__).resolve().parents[1] / "docs/evidence/engine/replay/picker"
        with tempfile.TemporaryDirectory() as scratch, contextlib.redirect_stdout(io.StringIO()):
            copy = shutil.copytree(root, Path(scratch) / "records")
            arms = ["before", "after"]
            summarize(copy, arms)
            path = copy / "4-after.json"
            original = path.read_text()
            for changes in (
                {"profile": True}, {"gomaxprocs": 1}, {"synced_batches": 10},
                {"write_amplification": 3}, {"reads": 100}, {"revision": "wrong"},
                {"start_utc": "2000-01-01T00:00:00Z"}
            ):
                with self.subTest(changes=changes):
                    path.write_text(json.dumps({**json.loads(original), **changes}))
                    with self.assertRaises(ValueError):
                        summarize(copy, arms)
            row = json.loads(original)
            row["timing"]["full_scan_sha256"] = "f" * 64
            path.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, "state mismatch"):
                summarize(copy, arms)
