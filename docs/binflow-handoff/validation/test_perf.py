import unittest
from perf_gate import assess
class Perf(unittest.TestCase):
    def test_stable(self):
        self.assertEqual(assess([(10,10)]*14+[(10,999)])['status'],'pass')
    def test_regression(self):
        self.assertEqual(assess([(10,12)]*15)['status'],'review')
    def test_noise(self):
        self.assertEqual(assess([(10,10)]*8+[(10,14)]*7)['status'],'inconclusive')
    def test_bad_data(self):
        for pairs in ([],[(10,10)]*14,[(10,float('nan'))]*15,[(0,10)]*15):
            with self.assertRaises(ValueError):assess(pairs)
