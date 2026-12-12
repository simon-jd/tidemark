import json
import unittest
from pathlib import Path

from check_campaigns import verify_trial


class FaultRecords(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parent.parent / 'docs/evidence/chaos/raw'
        self.cut = json.loads((root / 'seed-07006.json').read_text())

    def test_idle_cut_distinct_from_dirty_cut(self):
        verify_trial(self.cut, 7006, dirty=False)
        with self.assertRaisesRegex(ValueError, 'dirty WAL'):
            verify_trial(self.cut, 7006, dirty=True)
        for row in self.cut['faults']:
            row.update(truncated_bytes=13, pending_wal_bytes=13)
        verify_trial(self.cut, 7006, dirty=True)
        self.cut['faults'][7]['truncated_bytes'] = 12
        with self.assertRaisesRegex(ValueError, 'dirty WAL'):
            verify_trial(self.cut, 7006, dirty=True)

    def test_no_credit_for_missing_or_misattributed_activity(self):
        for changes in [
            {'seed': 7001}, {'timeouts': 1}, {'unknown': 1},
            {'same_hash': False}, {'completed': 0}, {'acked_writes': 0},
            {'histories': 0}, {'balances': []}, {'faults': self.cut['faults'][1:]},
        ]:
            with self.subTest(fields=list(changes)), self.assertRaises(ValueError):
                verify_trial({**self.cut, **changes}, 7006, dirty=False)

    def test_record_outside_the_registered_window(self):
        self.cut['faults'][0]['start_ms'] = 14999
        with self.assertRaisesRegex(ValueError, 'quiet'):
            verify_trial(self.cut, 7006, dirty=False)
