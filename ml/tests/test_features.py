"""Features pandas : valeurs calculées à la main (docs/ml_features.md, § 3 à § 5)."""
import unittest

import numpy as np
import pandas as pd

from ml.features import CONTEXTS_PER_ROW, assign_windows, build_window_features
from ml.spec import (BASELINE_SECONDS, DEVIATION_COLUMNS, FEATURE_COLUMNS, LEVEL_COLUMNS, MIN_BASE_VALID, MIN_ROWS,
                     MIN_VALID)
from ml.tests.support import T0, mixed_silver, silver_series

# Fenêtre évaluée précédée d'une ligne de base complète.
W = T0 + pd.Timedelta(seconds=BASELINE_SECONDS)


def window_at(features: pd.DataFrame, start: pd.Timestamp) -> pd.Series:
    rows = features[features["window_start"] == start]
    assert len(rows) == 1, f"fenêtre {start} absente ou en double"
    return rows.iloc[0]


def with_baseline(window_hr, base_hr=80.0, **signals) -> pd.DataFrame:
    """BASELINE_SECONDS de base_hr, puis window_hr ; les autres signaux sont constants sauf indication."""
    hr = [base_hr] * BASELINE_SECONDS + list(window_hr)
    return silver_series(hr, **signals)


class WindowingTest(unittest.TestCase):
    def test_each_measure_belongs_to_thirty_contexts_and_three_windows(self):
        exploded = assign_windows(silver_series([80.0] * 5))
        self.assertEqual(CONTEXTS_PER_ROW, 30)
        self.assertEqual(len(exploded), 5 * 30)
        self.assertEqual(int(exploded["in_window"].sum()), 5 * 3)
        recent = exploded[exploded["in_window"]]
        self.assertTrue(((recent["t_rel"] >= 0) & (recent["t_rel"] < 30)).all())
        baseline = exploded[~exploded["in_window"]]
        self.assertTrue(((baseline["t_rel"] < 0) & (baseline["t_rel"] >= -BASELINE_SECONDS)).all())

    def test_bounds_follow_spark_semantics(self):
        # Une mesure exactement sur une borne appartient à la fenêtre qui commence, pas à celle qui finit.
        features = build_window_features(silver_series([80.0]))
        starts = sorted(features["window_start"])
        self.assertEqual(starts, [T0 - pd.Timedelta(seconds=20), T0 - pd.Timedelta(seconds=10), T0])
        self.assertTrue((features["window_end"] - features["window_start"] == pd.Timedelta(seconds=30)).all())

    def test_full_window_has_thirty_rows(self):
        features = build_window_features(silver_series([80.0] * 60))
        self.assertEqual(window_at(features, T0)["n_rows"], 30)
        self.assertEqual(window_at(features, T0 + pd.Timedelta(seconds=30))["n_rows"], 30)

    def test_columns_and_order(self):
        features = build_window_features(silver_series([80.0] * 40))
        self.assertEqual(list(features.columns[-37:-1]), list(FEATURE_COLUMNS))
        self.assertEqual(len(LEVEL_COLUMNS), 20)
        self.assertEqual(len(DEVIATION_COLUMNS), 16)


class AggregateTest(unittest.TestCase):
    def test_linear_series(self):
        hr = [60.0 + 2 * i for i in range(30)]
        w = window_at(build_window_features(silver_series(hr)), T0)
        self.assertAlmostEqual(w["hr_mean"], np.mean(hr))
        self.assertAlmostEqual(w["hr_std"], np.std(hr, ddof=1))
        self.assertEqual((w["hr_min"], w["hr_max"]), (60.0, 118.0))
        self.assertAlmostEqual(w["hr_slope"], 2.0)

    def test_constant_series_has_zero_std_and_slope(self):
        w = window_at(build_window_features(silver_series([75.0] * 30)), T0)
        self.assertEqual(w["hr_std"], 0.0)
        self.assertEqual(w["hr_slope"], 0.0)

    def test_nulls_are_ignored(self):
        hr = [60.0 + i for i in range(30)]
        hr[3] = hr[17] = np.nan
        w = window_at(build_window_features(silver_series(hr)), T0)
        self.assertEqual(w["n_valid_hr"], 28)
        self.assertEqual(w["n_rows"], 30)
        self.assertAlmostEqual(w["hr_slope"], 1.0)
        self.assertAlmostEqual(w["hr_mean"], np.nanmean(hr))

    def test_slope_is_independent_of_the_time_offset(self):
        hr = [70.0 + (i % 7) for i in range(30)]
        a = window_at(build_window_features(silver_series(hr)), T0)
        b = window_at(build_window_features(silver_series(hr, t0=T0 + pd.Timedelta(milliseconds=437))), T0)
        self.assertAlmostEqual(a["hr_slope"], b["hr_slope"])


class BaselineTest(unittest.TestCase):
    def test_deviation_from_the_patient_baseline(self):
        window = [100.0 + (i % 3) for i in range(30)]
        w = window_at(build_window_features(with_baseline(window, base_hr=70.0)), W)
        self.assertEqual(w["n_base_valid_hr"], BASELINE_SECONDS)
        self.assertEqual((w["hr_base_mean"], w["hr_base_std"]), (70.0, 0.0))
        self.assertAlmostEqual(w["hr_dev_mean"], np.mean(window) - 70.0)
        self.assertEqual((w["hr_dev_min"], w["hr_dev_max"]), (30.0, 32.0))
        self.assertAlmostEqual(w["hr_dev_std"], np.std(window, ddof=1))

    def test_baseline_excludes_the_scored_window_and_older_measures(self):
        # 20 s à 200 avant la ligne de base : hors de la ligne de base de la fenêtre W.
        hr = [200.0] * 20 + [70.0] * BASELINE_SECONDS + [90.0] * 30
        w = window_at(build_window_features(silver_series(hr, t0=T0 - pd.Timedelta(seconds=20))), W)
        self.assertEqual(w["hr_base_mean"], 70.0)
        self.assertEqual(w["hr_mean"], 90.0)

    def test_steady_level_has_no_deviation(self):
        w = window_at(build_window_features(with_baseline([125.0] * 30, base_hr=125.0)), W)
        self.assertEqual(w["hr_mean"], 125.0)
        for stat in ("dev_mean", "dev_min", "dev_max", "dev_std"):
            self.assertEqual(w[f"hr_{stat}"], 0.0)
        self.assertTrue(w["eligible"])

    def test_short_baseline_is_not_eligible(self):
        def window_after(base_seconds):
            silver = silver_series([80.0] * (base_seconds + 30), t0=W - pd.Timedelta(seconds=base_seconds))
            return window_at(build_window_features(silver), W)
        self.assertEqual(window_after(MIN_BASE_VALID - 1)["n_base_valid_hr"], MIN_BASE_VALID - 1)
        self.assertFalse(window_after(MIN_BASE_VALID - 1)["eligible"])
        self.assertTrue(window_after(MIN_BASE_VALID)["eligible"])

    def test_baseline_counts_valid_values_per_signal(self):
        n = BASELINE_SECONDS + 30
        resp = [16.0] * n
        for i in range(BASELINE_SECONDS - MIN_BASE_VALID + 1):
            resp[i] = np.nan
        w = window_at(build_window_features(silver_series([80.0] * n, resp=resp)), W)
        self.assertEqual(w["n_base_valid_resp"], MIN_BASE_VALID - 1)
        self.assertEqual(w["n_base_valid_hr"], BASELINE_SECONDS)
        self.assertFalse(w["eligible"])


class EligibilityTest(unittest.TestCase):
    def test_complete_window_is_eligible(self):
        self.assertTrue(window_at(build_window_features(with_baseline([80.0] * 30)), W)["eligible"])

    def test_window_without_baseline_is_not_eligible(self):
        self.assertFalse(window_at(build_window_features(silver_series([80.0] * 30)), T0)["eligible"])

    def test_partial_window_is_not_eligible(self):
        features = build_window_features(with_baseline([80.0] * (MIN_ROWS - 1)))
        self.assertFalse(window_at(features, W)["eligible"])
        features = build_window_features(with_baseline([80.0] * MIN_ROWS))
        self.assertTrue(window_at(features, W)["eligible"])

    def test_signal_with_too_many_nulls(self):
        n = BASELINE_SECONDS + 30
        spo2 = [98.0] * n
        for i in range(BASELINE_SECONDS, BASELINE_SECONDS + 30 - MIN_VALID + 1):
            spo2[i] = np.nan
        w = window_at(build_window_features(silver_series([80.0] * n, spo2=spo2)), W)
        self.assertEqual(w["n_valid_spo2"], MIN_VALID - 1)
        self.assertFalse(w["eligible"])

    def test_duplicates_make_the_window_ineligible(self):
        silver = with_baseline([80.0] * 30)
        doubled = pd.concat([silver, silver.iloc[-2:]], ignore_index=True)
        w = window_at(build_window_features(doubled), W)
        self.assertEqual(w["n_rows"], 32)
        self.assertFalse(w["eligible"])

    def test_context_without_scored_rows_is_dropped(self):
        features = build_window_features(silver_series([80.0] * 30))
        self.assertTrue((features["n_rows"] > 0).all())
        self.assertEqual(features["window_start"].max(), T0 + pd.Timedelta(seconds=20))

    def test_mixed_series_has_both_kinds(self):
        features = build_window_features(mixed_silver())
        self.assertTrue(features["eligible"].any())
        self.assertFalse(features["eligible"].all())
        self.assertTrue(features.loc[features["eligible"], list(FEATURE_COLUMNS)].notna().all().all())


if __name__ == "__main__":
    unittest.main()
