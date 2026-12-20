import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from check_campaigns import ROOT, replay, verify_trial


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

    def test_mixed_replay_requires_new_complete_and_ordered_trials(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            for source in sorted((ROOT / 'chaos/raw').glob('seed-1*.json')):
                row = json.loads(source.read_text())
                row['started_utc'] = (datetime.fromisoformat(row['started_utc']) + timedelta(days=1)).isoformat()
                (path / source.name).write_text(json.dumps(row))
            self.assertEqual(replay(path)['faults'], 480)
            first = path / 'seed-10001.json'
            row = json.loads(first.read_text())
            first.unlink()
            with self.assertRaisesRegex(ValueError, 'seed set'):
                replay(path)
            first.write_bytes((ROOT / 'chaos/raw' / first.name).read_bytes())
            with self.assertRaisesRegex(ValueError, 'original trial'):
                replay(path)
            first.write_bytes((path / 'seed-10002.json').read_bytes())
            with self.assertRaisesRegex(ValueError, 'trial identity'):
                replay(path)
            for event in row['faults']:
                if event['kind'] in ('pause', 'kill'):
                    event['kind'] = 'pause' if event['kind'] == 'kill' else 'kill'
            first.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, 'fault order'):
                replay(path)

    def test_trial_rejects_bad_balances_with_correct_sum(self):
        self.cut['balances'][0]['Value'] = -1
        self.cut['balances'][1]['Value'] += 500 - sum(x['Value'] for x in self.cut['balances'])
        with self.assertRaisesRegex(ValueError, 'account'):
            verify_trial(self.cut, 7006, dirty=False)

    def test_effects_cannot_be_replaced_by_fault_names(self):
        for kind, changes in [('split', {'links': [f'1-{i}' for i in range(12)]}),
                              ('kill', {'targets': []}),
                              ('bridge', {'leader': 0}), ('reply-loss', {'dropped_replies': 0})]:
            row = json.loads((ROOT / 'chaos/raw/seed-10001.json').read_text())
            next(e for e in row['faults'] if e['kind'] == kind).update(changes)
            with self.subTest(fault=kind), self.assertRaises(ValueError):
                verify_trial(row, 10001)
