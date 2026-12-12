import unittest
from score import interval, ratio, chart, validate

class TestReport(unittest.TestCase):
    def test_intervals_use_order_statistics(self):
        self.assertEqual(interval([91, 50, 2], 0), "50 [2–91]")
        self.assertEqual(interval([0.009, 0.001, 0.005], 3), "0.005 [0.001–0.009]")
        self.assertAlmostEqual(ratio([1,7,5],[9,2,5]), 1)
    def test_validation_rejects_empty_table(self):
        with self.assertRaises(ValueError):
            validate([])
