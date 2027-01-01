"""Modèle MLflow pyfunc : export, rechargement, contrat de sortie (docs/ml_features.md, § 7)."""
import tempfile
import unittest

import numpy as np
import pandas as pd

from ml.spec import FEATURE_COLUMNS
from ml.tests.support import export_small_model


class PyfuncModelTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import mlflow
        cls.tmp = tempfile.TemporaryDirectory()
        cls.path, cls.threshold, cls.features, cls.scorer = export_small_model(cls.tmp.name)
        cls.model = mlflow.pyfunc.load_model(str(cls.path))

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def eligible(self) -> pd.DataFrame:
        return self.features[self.features["eligible"]][list(FEATURE_COLUMNS)].reset_index(drop=True)

    def test_output_contract(self):
        out = self.model.predict(self.eligible())
        self.assertEqual(list(out.columns), ["anomaly_score", "is_anomaly"])
        self.assertEqual(len(out), len(self.eligible()))
        self.assertFalse(out["anomaly_score"].isna().any())

    def test_scores_match_the_estimator(self):
        X = self.eligible()
        out = self.model.predict(X)
        np.testing.assert_allclose(out["anomaly_score"], self.scorer.score(X.to_numpy()), rtol=1e-12)
        expected = (out["anomaly_score"] >= self.threshold).tolist()
        self.assertEqual(out["is_anomaly"].astype(bool).tolist(), expected)

    def test_row_with_missing_value_gets_null(self):
        X = self.eligible().head(3).copy()
        X.loc[1, "spo2_mean"] = np.nan
        out = self.model.predict(X)
        self.assertTrue(np.isnan(out["anomaly_score"].iat[1]))
        self.assertTrue(pd.isna(out["is_anomaly"].iat[1]))
        self.assertFalse(out["anomaly_score"].iloc[[0, 2]].isna().any())

    def test_columns_are_selected_by_name(self):
        X = self.eligible().head(5)
        shuffled = X[list(reversed(FEATURE_COLUMNS))].assign(extra=1.0)
        np.testing.assert_allclose(self.model.predict(shuffled)["anomaly_score"],
                                   self.model.predict(X)["anomaly_score"])

    def test_signature_lists_the_twenty_features(self):
        names = self.model.metadata.get_input_schema().input_names()
        self.assertEqual(names, list(FEATURE_COLUMNS))
        outputs = self.model.metadata.get_output_schema().input_names()
        self.assertEqual(outputs, ["anomaly_score", "is_anomaly"])


if __name__ == "__main__":
    unittest.main()
