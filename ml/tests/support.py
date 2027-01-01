"""Séries Silver construites à la main pour les tests du paquet ml/."""
from __future__ import annotations

import numpy as np
import pandas as pd

# Instant aligné sur le pas de 10 s, puis décalé d'une fraction comme un replay_start quelconque.
T0 = pd.Timestamp("2026-03-01T08:00:00Z")


def silver_series(hr, pulse=None, resp=None, spo2=None, *, patient_id="Patient_1", device_id="MON-001",
                  run_id="run-test", t0=T0) -> pd.DataFrame:
    n = len(hr)
    def column(values, default):
        values = [default] * n if values is None else values
        return pd.Series(values, dtype="float64")
    return pd.DataFrame({
        "run_id": run_id, "patient_id": patient_id, "device_id": device_id,
        "event_time": t0 + pd.to_timedelta(np.arange(n), unit="s"),
        "hr_bpm": column(hr, 80.0), "pulse_bpm": column(pulse, 80.0),
        "resp_rpm": column(resp, 16.0), "spo2_pct": column(spo2, 98.0),
    })


def export_small_model(directory, *, seed: int = 0):
    """Isolation Forest entraîné sur mixed_silver(), exporté en modèle MLflow pyfunc dans directory/model.

    Rend (chemin du modèle, seuil, features de mixed_silver()).
    """
    from pathlib import Path

    import mlflow

    from ml.features import build_window_features
    from ml.models import IsolationForestScorer
    from ml.spec import FEATURE_COLUMNS
    from ml.train import library_versions, pyfunc_kwargs

    features = build_window_features(mixed_silver(seed))
    eligible = features[features["eligible"]]
    X = eligible[list(FEATURE_COLUMNS)].to_numpy(dtype="float64")
    model = IsolationForestScorer(n_estimators=20, max_samples=min(32, len(X)), random_state=seed).fit(X)
    threshold = float(np.median(model.score(X)))
    path = Path(directory) / "model"
    example = eligible[list(FEATURE_COLUMNS)].head(3).reset_index(drop=True)
    mlflow.pyfunc.save_model(path=str(path), **pyfunc_kwargs(model, threshold, example, library_versions(),
                                                               Path(directory) / "build"))
    return path, threshold, features, model


def mixed_silver(seed: int = 7) -> pd.DataFrame:
    """Deux patients, 200 s chacun, avec des null, des plateaux et un départ décalé de 0,437 s."""
    rng = np.random.default_rng(seed)
    frames = []
    for i, offset in enumerate((0.0, 0.437)):
        n = 200
        hr = 80 + np.round(np.cumsum(rng.normal(0, 1, n)))
        pulse = hr + rng.integers(-2, 3, n)
        resp = 16 + np.round(rng.normal(0, 1, n))
        spo2 = np.minimum(100, 97 + np.round(rng.normal(0, 1, n)))
        pulse[10:22] = np.nan          # PULSE et SpO2 absents ensemble, comme dans Numerics.csv
        spo2[10:22] = np.nan
        resp[50:70] = np.nan           # fenêtres non éligibles
        hr[80] = np.nan
        resp[30:45] = 0                # apnée figée
        resp[150:170] = np.nan         # fenêtres non éligibles après une ligne de base complète
        hr[120:126] += 25              # saut bref, vu dans les écarts à la ligne de base
        frames.append(silver_series(hr.tolist(), pulse.tolist(), resp.tolist(), spo2.tolist(),
                                    patient_id=f"Patient_{i + 1}", device_id=f"MON-00{i + 1}",
                                    t0=T0 + pd.Timedelta(seconds=offset)))
    return pd.concat(frames, ignore_index=True)
