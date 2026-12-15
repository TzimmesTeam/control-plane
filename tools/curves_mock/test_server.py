import math
import unittest

from server import curve_rows


class MarketTest(unittest.TestCase):
    def setUp(self):
        self.data = dict(currency="RUB", tenors=list(range(1, 20)), zcyc_percent=[[2, 6], [4, 8]],
                         stress_pp=dict(parallel=4, short=5, long=3))

    def test_linear_and_scenarios(self):
        rows = list(curve_rows(self.data))
        self.assertEqual(len(rows), 133)
        factors = {(r["bucket_id"], r["scenario_code"]): r["df"] / 100 for r in rows}
        self.assertEqual(len(factors), 133)
        for t in (1, 2, 3, 4, 19):
            self.assertAlmostEqual(factors[t, "base"], math.exp(-(t + 4) * t / 100))
            self.assertAlmostEqual(factors[t, "parallel_up"], math.exp(-(t + 8) * t / 100))
            self.assertLess(factors[t, "short_up"], factors[t, "base"])

    def test_duplicate_quote(self):
        self.data["zcyc_percent"] = [[2, 5], [2, 6]]
        with self.assertRaises(ValueError):
            list(curve_rows(self.data))
