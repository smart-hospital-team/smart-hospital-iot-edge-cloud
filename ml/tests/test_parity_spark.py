"""Parité des features pandas et PySpark (docs/ml_features.md, § 9).

Désactivé par défaut : il demande PySpark et Java. Activation (Git Bash) :
    SMART_HOSPITAL_SPARK=1 PYSPARK_PYTHON=.venv/Scripts/python.exe .venv/Scripts/python -m unittest ml.tests.test_parity_spark -v
"""
import os
import sys
import unittest

import numpy as np
import pandas as pd

from ml.features import build_window_features as pandas_features
from ml.spec import BASE_COLUMNS, BASE_VALID_COLUMNS, FEATURE_COLUMNS, GROUP_KEYS, VALID_COLUMNS
from ml.tests.support import mixed_silver

ENABLED = os.environ.get("SMART_HOSPITAL_SPARK") == "1"
KEY = [*GROUP_KEYS, "window_start"]
SLOPE_RTOL = 1e-6
SCHEMA = ("run_id string, patient_id string, device_id string, event_time timestamp, "
          "hr_bpm int, pulse_bpm int, resp_rpm int, spo2_pct int")


def spark_rows(silver: pd.DataFrame) -> list[tuple]:
    return [(r.run_id, r.patient_id, r.device_id, r.event_time.to_pydatetime(),
             *[None if pd.isna(v) else int(v) for v in (r.hr_bpm, r.pulse_bpm, r.resp_rpm, r.spo2_pct)])
            for r in silver.itertuples(index=False)]


@unittest.skipUnless(ENABLED, "SMART_HOSPITAL_SPARK=1 requis (PySpark et Java)")
class SparkParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[2]").appName("ml-parity")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def spark_features(self, silver: pd.DataFrame) -> pd.DataFrame:
        from ml.features_spark import build_window_features
        out = build_window_features(self.spark.createDataFrame(spark_rows(silver), SCHEMA)).toPandas()
        out["window_start"] = pd.to_datetime(out["window_start"], utc=True)
        return out

    def assert_parity(self, silver: pd.DataFrame, actual: pd.DataFrame | None = None):
        expected = pandas_features(silver)
        actual = self.spark_features(silver) if actual is None else actual
        if len(actual) < len(expected):        # streaming : seules les fenêtres fermées par le watermark
            expected = expected.merge(actual[KEY], on=KEY)
        expected = expected.sort_values(KEY).reset_index(drop=True)
        actual = actual.sort_values(KEY).reset_index(drop=True)
        self.assertEqual(len(actual), len(expected))
        pd.testing.assert_frame_equal(actual[KEY], expected[KEY], check_dtype=False)
        for column in ("n_rows", *VALID_COLUMNS, *BASE_VALID_COLUMNS, "eligible"):
            self.assertEqual(actual[column].tolist(), expected[column].tolist(), column)
        for column in (*BASE_COLUMNS, *FEATURE_COLUMNS):
            a = actual[column].astype("float64").to_numpy()
            e = expected[column].astype("float64").to_numpy()
            # Spark calcule covar_samp et var_samp sur l'epoch brut (~1,8e9 s) : écart relatif d'environ 1e-8 sur la
            # pente, sans effet sur le score. pandas centre le temps sur le début de la fenêtre.
            rtol = SLOPE_RTOL if column.endswith("_slope") else 1e-9
            np.testing.assert_allclose(a, e, rtol=rtol, atol=1e-9, equal_nan=True, err_msg=column)

    def test_mixed_series(self):
        self.assert_parity(mixed_silver())

    def test_score_windows_matches_pyfunc(self):
        """score_windows (spark_udf) donne le même score que le pyfunc pandas, null pour les non éligibles."""
        import tempfile

        import mlflow
        from ml.features_spark import score_windows
        from ml.tests.support import export_small_model, mixed_silver

        with tempfile.TemporaryDirectory() as tmp:
            path, _, expected_features, _ = export_small_model(tmp)
            from ml.features_spark import build_window_features
            features = build_window_features(self.spark.createDataFrame(spark_rows(mixed_silver()), SCHEMA))
            scored = score_windows(self.spark, features, str(path), model_version="test").toPandas()
            model = mlflow.pyfunc.load_model(str(path))

        self.assertTrue(scored.loc[~scored["eligible"], "anomaly_score"].isna().all())
        self.assertTrue(scored.loc[~scored["eligible"], "is_anomaly"].isna().all())
        eligible = scored[scored["eligible"]].copy()
        self.assertGreater(len(eligible), 0)
        expected = model.predict(eligible[list(FEATURE_COLUMNS)])
        np.testing.assert_allclose(eligible["anomaly_score"].to_numpy(), expected["anomaly_score"].to_numpy(),
                                   rtol=1e-9)
        self.assertEqual(eligible["is_anomaly"].astype(bool).tolist(), expected["is_anomaly"].astype(bool).tolist())
        self.assertEqual(set(scored["model_version"]), {"test"})

    @unittest.skipIf(os.name == "nt" and not os.environ.get("HADOOP_HOME"),
                     "Spark sous Windows ne lit ni n'écrit de fichiers sans HADOOP_HOME (winutils.exe) ; "
                     "test à lancer sous Linux, WSL ou Databricks")
    def test_structured_streaming_append(self):
        """Le même code accepté en Structured Streaming (watermark, mode append) ; fenêtres émises identiques."""
        import tempfile
        from pathlib import Path

        from ml.features_spark import build_window_features

        silver = mixed_silver()
        with tempfile.TemporaryDirectory() as tmp:
            # Deux fichiers écrits par pandas (Spark sous Windows ne peut écrire sans winutils.exe) : le watermark
            # avance après le premier, ce qui ferme des fenêtres.
            source = Path(tmp) / "silver"
            source.mkdir()
            cut = silver["event_time"].min() + pd.Timedelta(seconds=150)
            for i, part in enumerate((silver[silver["event_time"] < cut], silver[silver["event_time"] >= cut])):
                part = part.astype({c: "Int32" for c in ("hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct")})
                part.assign(event_time=part["event_time"].astype("datetime64[us, UTC]")).to_parquet(
                    source / f"part-{i}.parquet", index=False)
            stream = (self.spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).parquet(str(source))
                      .withWatermark("event_time", "1 minute"))
            query = (build_window_features(stream).writeStream.format("memory").queryName("ml_stream_features")
                     .outputMode("append").option("checkpointLocation", str(Path(tmp) / "checkpoint"))
                     .trigger(availableNow=True).start())
            query.awaitTermination(120)
            actual = self.spark.table("ml_stream_features").toPandas()
            query.stop()
        actual["window_start"] = pd.to_datetime(actual["window_start"], utc=True)
        self.assertGreater(len(actual), 0)
        self.assertTrue(actual["eligible"].any())
        self.assert_parity(silver, actual)

    def test_rule_columns(self):
        """add_rule_columns (Spark) = apply_rules (pandas), sur des patients avec et sans score rouge."""
        from ml.data import NUMERICS_CSV, load_silver
        from ml.features_spark import add_rule_columns, build_window_features
        from ml.rules import RULE_COLUMNS, apply_rules
        if not NUMERICS_CSV.is_file():
            self.skipTest("Numerics.csv absent")
        silver = load_silver()
        silver = silver[silver["patient_id"].isin(["Patient_1", "Patient_13", "Patient_32", "Patient_33"])]
        expected = apply_rules(pandas_features(silver)).sort_values(KEY).reset_index(drop=True)
        actual = add_rule_columns(build_window_features(
            self.spark.createDataFrame(spark_rows(silver), SCHEMA))).toPandas()
        actual["window_start"] = pd.to_datetime(actual["window_start"], utc=True)
        actual = actual.sort_values(KEY).reset_index(drop=True)
        self.assertTrue(expected["rule_alert"].fillna(False).any())
        for column in RULE_COLUMNS:
            a = [None if pd.isna(v) else v for v in actual[column]]
            e = [None if pd.isna(v) else v for v in expected[column]]
            self.assertEqual(a, e, column)

    def test_numerics_csv(self):
        from ml.data import NUMERICS_CSV, load_silver
        if not NUMERICS_CSV.is_file():
            self.skipTest("Numerics.csv absent")
        silver = load_silver()
        subset = silver[silver["patient_id"].isin(["Patient_1", "Patient_13", "Patient_19", "Patient_23"])]
        self.assert_parity(subset)


if __name__ == "__main__":
    unittest.main()
