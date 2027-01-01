"""Injection d'anomalies et séparation par patient."""
import unittest

import numpy as np
import pandas as pd

from ml.evaluation import (ATYPICAL_RECORDINGS, SUSPECTED_SAME_INDIVIDUAL, atypical_check, build_eval_set,
                           patient_unit, split_patients)
from ml.features import build_window_features
from ml.inject import KINDS, inject, overlap_seconds
from ml.tests.support import T0, silver_series


def patient(n=200, **kwargs):
    return silver_series([80.0] * n, [80.0] * n, [16.0] * n, [97.0] * n, **kwargs)


class InjectTest(unittest.TestCase):
    def test_original_is_not_modified(self):
        original = patient()
        before = original.copy()
        inject(original, KINDS["tachycardia"], 50, run_id="x")
        pd.testing.assert_frame_equal(original, before)

    def test_offset_profile(self):
        kind = KINDS["tachycardia"]
        copy, episode = inject(patient(), kind, 50, run_id="x")
        hr = copy["hr_bpm"].to_numpy()
        self.assertTrue((hr[:50] == 80).all())
        self.assertTrue((hr[50 + kind.ramp: 50 + kind.ramp + kind.hold] == 115).all())
        self.assertTrue((hr[50 + kind.length:] == 80).all())
        self.assertTrue(np.all(np.diff(hr[50: 50 + kind.ramp + 1]) >= 0))
        self.assertEqual(episode.hold_start, T0 + pd.Timedelta(seconds=50 + kind.ramp))
        self.assertEqual(episode.hold_end - episode.hold_start, pd.Timedelta(seconds=kind.hold))
        self.assertEqual(copy["run_id"].iat[0], "x")

    def test_floor_and_ceiling(self):
        copy, _ = inject(silver_series([80.0] * 200, spo2=[99.0] * 200), KINDS["desaturation"], 10, run_id="x")
        self.assertLessEqual(copy["spo2_pct"].max(), 100)
        self.assertEqual(copy["spo2_pct"].min(), 91)
        series = silver_series([40.0] * 200)
        copy, _ = inject(series, KINDS["bradycardia"], 10, run_id="x")
        self.assertEqual(copy["hr_bpm"].min(), KINDS["bradycardia"].floor)

    def test_apnea_keeps_missing_values(self):
        series = patient()
        series.loc[60, "resp_rpm"] = np.nan
        copy, _ = inject(series, KINDS["apnea"], 50, run_id="x")
        self.assertTrue(np.isnan(copy["resp_rpm"].iat[60]))
        self.assertEqual(copy["resp_rpm"].iat[61], 0)

    def test_freeze_holds_the_value_at_the_start(self):
        series = silver_series([float(70 + i % 5) for i in range(200)])
        copy, _ = inject(series, KINDS["freeze"], 52, run_id="x")
        self.assertTrue((copy["hr_bpm"].iloc[52: 52 + 60] == series["hr_bpm"].iat[52]).all())

    def test_episode_must_fit(self):
        with self.assertRaises(ValueError):
            inject(patient(100), KINDS["tachycardia"], 20, run_id="x")

    def test_overlap(self):
        starts = pd.Series([T0, T0 + pd.Timedelta(seconds=40)])
        ends = starts + pd.Timedelta(seconds=30)
        ov = overlap_seconds(starts, ends, T0 + pd.Timedelta(seconds=20), T0 + pd.Timedelta(seconds=50))
        self.assertEqual(ov.tolist(), [10.0, 10.0])


class EvalSetTest(unittest.TestCase):
    def test_labels(self):
        silver = pd.concat([patient(300, patient_id="Patient_1"), patient(300, patient_id="Patient_2")],
                           ignore_index=True)
        clean = build_window_features(silver)
        evalset = build_eval_set(silver, clean, ["Patient_1"], kinds=("tachycardia", "spike"),
                                 episodes_per_kind=2, seed=0)
        self.assertEqual(set(evalset.loc[evalset["label"] == 0, "patient_id"]), {"Patient_1"})
        self.assertEqual(set(evalset["kind"]), {"none", "tachycardia", "spike"})
        self.assertTrue(evalset["eligible"].all())
        self.assertEqual(evalset.loc[evalset["label"] == 1, "episode_id"].nunique(), 4)
        # Une fenêtre de tachycardie positive a un niveau nettement plus haut que les fenêtres d'origine.
        tachy = evalset[evalset["kind"] == "tachycardia"]
        self.assertTrue((tachy["hr_max"] > 100).all())


class SplitTest(unittest.TestCase):
    def setUp(self):
        self.ids = [f"Patient_{i}" for i in range(1, 54)]

    def test_partition(self):
        split = split_patients(self.ids, seed=42)
        members = split["train"] + split["test"] + split["atypical"]
        self.assertEqual(sorted(members), sorted(self.ids))
        self.assertEqual(len(members), len(set(members)))
        self.assertGreaterEqual(len(split["test"]), 10)
        self.assertEqual(set(split), {"train", "test", "atypical"})

    def test_atypical_set_aside_and_groups_kept(self):
        for seed in range(10):
            split = split_patients(self.ids, seed=seed)
            self.assertEqual(split["atypical"], sorted(ATYPICAL_RECORDINGS, key=lambda p: int(p.split("_")[1])))
            for pid in ATYPICAL_RECORDINGS:
                for name in ("train", "test"):
                    self.assertNotIn(pid, split[name])
            for group in SUSPECTED_SAME_INDIVIDUAL:
                members = {f"Patient_{n}" for n in group} - set(ATYPICAL_RECORDINGS)
                homes = {name for name in ("train", "test") for p in split[name] if p in members}
                self.assertEqual(len(homes), 1, f"groupe {group} séparé (graine {seed})")

    def test_patient_unit(self):
        self.assertEqual(patient_unit("Patient_8"), 6)
        self.assertEqual(patient_unit("Patient_23"), 20)
        self.assertEqual(patient_unit("Patient_5"), 5)

    def test_atypical_only_if_present(self):
        split = split_patients(["Patient_1", "Patient_2", "Patient_32"], seed=0, n_test=1)
        self.assertEqual(split["atypical"], ["Patient_32"])

    def test_atypical_check(self):
        features = pd.DataFrame({"patient_id": ["Patient_32"] * 4 + ["Patient_13"] * 2})
        result = atypical_check(features, np.array([0.9, 0.9, 0.1, 0.9, 0.0, 0.0]), threshold=0.5)
        self.assertEqual(list(result), ["Patient_13", "Patient_32"])
        self.assertEqual(result["Patient_32"]["n_windows"], 4)
        self.assertAlmostEqual(result["Patient_32"]["flagged"], 0.75)
        self.assertEqual(result["Patient_13"]["flagged"], 0.0)
        self.assertIn("SpO2", result["Patient_32"]["reason"])

    def test_deterministic(self):
        self.assertEqual(split_patients(self.ids, seed=1), split_patients(self.ids, seed=1))


if __name__ == "__main__":
    unittest.main()
