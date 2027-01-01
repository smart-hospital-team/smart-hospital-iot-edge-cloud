"""Détecteurs comparés : Isolation Forest (modèle livré) et score z robuste (référence).

Convention commune : score() rend un score où « plus haut = plus inhabituel ».
"""
from __future__ import annotations

import numpy as np
from sklearn.ensemble import IsolationForest


class IsolationForestScorer:
    name = "isolation_forest"

    def __init__(self, *, n_estimators: int = 300, max_samples: int = 256, random_state: int = 42):
        self.params = dict(n_estimators=n_estimators, max_samples=max_samples, random_state=random_state)
        self.estimator = IsolationForest(contamination="auto", n_jobs=1, **self.params)

    def fit(self, X: np.ndarray) -> "IsolationForestScorer":
        self.estimator.fit(X)
        return self

    def score(self, X: np.ndarray) -> np.ndarray:
        return -self.estimator.score_samples(X)


class RobustZScorer:
    """Référence simple : plus grand écart robuste |x - médiane| / (1,4826 × MAD) parmi les features."""

    name = "robust_z"

    def fit(self, X: np.ndarray) -> "RobustZScorer":
        self.median = np.median(X, axis=0)
        scale = 1.4826 * np.median(np.abs(X - self.median), axis=0)
        fallback = np.std(X, axis=0)
        scale = np.where(scale > 0, scale, fallback)
        self.scale = np.where(scale > 0, scale, 1.0)
        return self

    def score(self, X: np.ndarray) -> np.ndarray:
        return np.max(np.abs((X - self.median) / self.scale), axis=1)
