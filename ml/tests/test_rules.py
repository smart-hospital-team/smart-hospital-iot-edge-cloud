"""Couche de règles NEWS2 (ml/rules.py) : bornes des plages, valeurs absentes, déclencheur à 3 points."""
import unittest

import numpy as np
import pandas as pd

from ml.features import build_window_features
from ml.rules import RULE_COLUMNS, apply_rules, points
from ml.spec import MIN_ROWS, MIN_VALID
from ml.tests.support import T0, silver_series


def window(hr=80.0, resp=16.0, spo2=98.0, *, n_rows=30, n_valid=30) -> pd.DataFrame:
    return pd.DataFrame({"n_rows": [n_rows], "hr_mean": [hr], "resp_mean": [resp], "spo2_mean": [spo2],
                         "n_valid_hr": [n_valid], "n_valid_resp": [n_valid], "n_valid_spo2": [n_valid]})


class PointsTest(unittest.TestCase):
    def test_heart_rate_bands(self):
        cases = {30: 3, 40: 3, 40.5: 1, 50: 1, 51: 0, 90: 0, 90.5: 1, 110: 1, 111: 2, 130: 2, 131: 3, 160: 3}
        for value, expected in cases.items():
            self.assertEqual(points("hr", value), expected, value)

    def test_respiration_bands(self):
        cases = {0: 3, 8: 3, 9: 1, 11: 1, 12: 0, 20: 0, 21: 2, 24: 2, 25: 3, 40: 3}
        for value, expected in cases.items():
            self.assertEqual(points("resp", value), expected, value)

    def test_spo2_scale_1_bands(self):
        cases = {80: 3, 91: 3, 92: 2, 93: 2, 94: 1, 95: 1, 96: 0, 100: 0}
        for value, expected in cases.items():
            self.assertEqual(points("spo2", value), expected, value)

    def test_missing_value(self):
        self.assertIsNone(points("hr", None))
        self.assertIsNone(points("hr", float("nan")))


class ApplyRulesTest(unittest.TestCase):
    def test_normal_window(self):
        w = apply_rules(window()).iloc[0]
        self.assertEqual((w["news2_hr"], w["news2_resp"], w["news2_spo2"], w["news2_partial"]), (0, 0, 0, 0))
        self.assertFalse(w["rule_alert"])
        self.assertEqual(w["rule_signals"], "")

    def test_red_score_on_one_parameter(self):
        w = apply_rules(window(spo2=85.0)).iloc[0]
        self.assertTrue(w["rule_alert"])
        self.assertEqual(w["rule_signals"], "spo2")

    def test_several_red_signals_in_fixed_order(self):
        w = apply_rules(window(spo2=85.0, resp=26.0)).iloc[0]
        self.assertEqual(w["rule_signals"], "resp,spo2")

    def test_score_two_alone_does_not_alert(self):
        w = apply_rules(window(hr=125.0, resp=22.0)).iloc[0]
        self.assertEqual(w["news2_partial"], 4)
        self.assertFalse(w["rule_alert"])

    def test_signal_with_too_many_nulls_is_not_scored(self):
        frame = window(spo2=85.0)
        frame["n_valid_spo2"] = MIN_VALID - 1
        w = apply_rules(frame).iloc[0]
        self.assertTrue(pd.isna(w["news2_spo2"]))
        self.assertTrue(pd.isna(w["news2_partial"]))
        self.assertFalse(w["rule_alert"])             # HR et RESP évalués, aucun à 3 points

    def test_incomplete_window_is_not_evaluated(self):
        w = apply_rules(window(spo2=85.0, n_rows=MIN_ROWS - 1)).iloc[0]
        self.assertTrue(w[list(RULE_COLUMNS)].isna().all())

    def test_needs_no_baseline(self):
        """Contrairement au modèle, la règle s'applique dès les 30 premières secondes."""
        features = apply_rules(build_window_features(silver_series([80.0] * 30, spo2=[85.0] * 30)))
        first = features[features["window_start"] == T0].iloc[0]
        self.assertFalse(first["eligible"])
        self.assertTrue(first["rule_alert"])

    def test_original_is_not_modified(self):
        frame = window()
        before = frame.copy()
        apply_rules(frame)
        pd.testing.assert_frame_equal(frame, before)

    def test_output_types(self):
        out = apply_rules(pd.concat([window(), window(spo2=np.nan, n_valid=0)], ignore_index=True))
        self.assertEqual(str(out["news2_hr"].dtype), "Int64")
        self.assertEqual(str(out["rule_alert"].dtype), "boolean")


if __name__ == "__main__":
    unittest.main()
