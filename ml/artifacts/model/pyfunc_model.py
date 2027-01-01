"""Modèle MLflow pyfunc livré à Databricks (« models from code », docs/ml_features.md, § 7).

Ce fichier est autonome : il est copié dans le modèle MLflow et ne dépend pas du paquet ml/. Artefacts attendus :
    estimator  Isolation Forest scikit-learn, sérialisé par joblib
    config     JSON : feature_columns (ordre du § 4), threshold, feature_spec_version

Entrée : DataFrame contenant les 20 features. Sortie : anomaly_score (double, plus haut = plus inhabituel) et
is_anomaly (boolean) ; une ligne qui contient une valeur absente reçoit null dans les deux colonnes.
"""
import json

import joblib
import mlflow
import numpy as np
import pandas as pd


class VitalsAnomalyModel(mlflow.pyfunc.PythonModel):
    def load_context(self, context):
        self.estimator = joblib.load(context.artifacts["estimator"])
        with open(context.artifacts["config"], encoding="utf-8") as f:
            config = json.load(f)
        self.feature_columns = list(config["feature_columns"])
        self.threshold = float(config["threshold"])

    def predict(self, context, model_input, params=None):
        frame = pd.DataFrame(model_input)
        missing = [c for c in self.feature_columns if c not in frame.columns]
        if missing:
            raise ValueError(f"features absentes : {missing}")
        X = frame[self.feature_columns].astype("float64").to_numpy()
        complete = ~np.isnan(X).any(axis=1)
        score = np.full(len(X), np.nan)
        if complete.any():
            score[complete] = -self.estimator.score_samples(X[complete])
        is_anomaly = pd.array([bool(s >= self.threshold) if ok else None for s, ok in zip(score, complete)],
                              dtype="boolean")
        return pd.DataFrame({"anomaly_score": score, "is_anomaly": is_anomaly})


mlflow.models.set_model(VitalsAnomalyModel())
