import unittest
import sim_summary as summary

class Runs(unittest.TestCase):
    def test_requires_every_seed_once(self):
        r = {"seed": 1, "events": 3000, "faults": {}, "histories": 2,
             "account_ops": 1, "register_ops": 3, "timeouts": 0}
        with self.assertRaises(ValueError):
            summary.aggregate([r, r], 2, 3000)
        with self.assertRaises(ValueError):
            summary.aggregate([r], 1, 3001)
        self.assertEqual(summary.aggregate([r], 1, 3000)["passes"], 1)
        self.assertEqual(summary.aggregate([dict(r,timeouts=1)], 1, 3000)["passes"], 0)

    def test_count_in_seed_order(self):
        result = summary.aggregate([
           {"seed": 2, "violation": "ReadBarrier", "failure":"stale", "events": 400, "faults": {}},
           {"seed": 1, "violation": "LeaderCompleteness", "failure":"missing", "events": 650, "faults": {}}
        ], 2, 3000)
        self.assertEqual(result["first_failure"]["seed"], 1)
        self.assertEqual(result["passes"], 0)
        self.assertEqual(result["violations"]["ReadBarrier"], 1)
