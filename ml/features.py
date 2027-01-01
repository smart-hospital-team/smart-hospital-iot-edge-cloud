"""Features par fenêtre glissante, en pandas (docs/ml_features.md, § 3 à § 5). Implémentation d'entraînement.

Elle reproduit la sémantique de F.window(event_time, "300 seconds", "10 seconds") de Spark : fenêtres de contexte
[début, fin[, débuts multiples du pas depuis l'epoch Unix. Dans chaque fenêtre de contexte, les 30 dernières
secondes forment la fenêtre évaluée et les 270 premières la ligne de base du patient. Le pendant PySpark est
ml/features_spark.py ; un test vérifie la parité.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from ml.spec import (BASE_COLUMNS, BASE_VALID_COLUMNS, BASELINE_SECONDS, CONTEXT_SECONDS, FEATURE_COLUMNS,
                     GROUP_KEYS, MAX_ROWS, MIN_BASE_VALID, MIN_ROWS, MIN_VALID, SIGNALS, SLIDE_SECONDS,
                     TIME_COLUMN, VALID_COLUMNS, WINDOW_SECONDS)

_EPOCH = pd.Timestamp("1970-01-01T00:00:00Z")

if WINDOW_SECONDS % SLIDE_SECONDS or BASELINE_SECONDS % SLIDE_SECONDS:
    raise ValueError("WINDOW_SECONDS et BASELINE_SECONDS doivent être des multiples de SLIDE_SECONDS")
CONTEXTS_PER_ROW = CONTEXT_SECONDS // SLIDE_SECONDS

FEATURE_TABLE_COLUMNS = (*GROUP_KEYS, "window_start", "window_end", "n_rows", *VALID_COLUMNS, *BASE_VALID_COLUMNS,
                         *BASE_COLUMNS, *FEATURE_COLUMNS, "eligible")


def _epoch_seconds(times: pd.Series) -> np.ndarray:
    times = pd.Series(pd.to_datetime(times, utc=True))
    return (times - _EPOCH).dt.total_seconds().to_numpy(dtype="float64")


def assign_windows(silver: pd.DataFrame) -> pd.DataFrame:
    """Une ligne par (mesure, fenêtre de contexte) : chaque mesure appartient à CONTEXTS_PER_ROW fenêtres.

    `window_start_s` est le début de la fenêtre évaluée (fin de la ligne de base), `t_rel` le temps relatif à ce
    début : dans [0, WINDOW_SECONDS[ pour la fenêtre évaluée (`in_window`), négatif pour la ligne de base.
    """
    columns = [*GROUP_KEYS, TIME_COLUMN, *SIGNALS.values()]
    missing = [c for c in columns if c not in silver.columns]
    if missing:
        raise KeyError(f"colonnes Silver absentes : {missing}")
    base = silver[columns].reset_index(drop=True)
    t = _epoch_seconds(base[TIME_COLUMN])
    last_context_start = np.floor(t / SLIDE_SECONDS) * SLIDE_SECONDS
    parts = []
    for k in range(CONTEXTS_PER_ROW):
        part = base.copy()
        start = last_context_start - k * SLIDE_SECONDS + BASELINE_SECONDS
        part["window_start_s"] = start
        part["t_rel"] = t - start
        part["in_window"] = part["t_rel"] >= 0
        parts.append(part)
    return pd.concat(parts, ignore_index=True)


def build_window_features(silver: pd.DataFrame) -> pd.DataFrame:
    """Une ligne par fenêtre évaluée : clé, bornes, contrôles, ligne de base, 36 features et `eligible`."""
    exploded = assign_windows(silver)
    keys = [exploded[k] for k in (*GROUP_KEYS, "window_start_s")]
    in_window = exploded["in_window"]
    out = in_window.groupby(keys, sort=True).sum().rename("n_rows").to_frame()

    for signal, column in SIGNALS.items():
        x_all = exploded[column].astype("float64")
        x = x_all.where(in_window)
        b = x_all.where(~in_window)
        stats = x.groupby(keys).agg(["count", "mean", "std", "min", "max"])
        base = b.groupby(keys).agg(["count", "mean", "std"])
        out[f"n_valid_{signal}"] = stats["count"]
        for stat in ("mean", "std", "min", "max"):
            out[f"{signal}_{stat}"] = stats[stat]
        out[f"n_base_valid_{signal}"] = base["count"]
        out[f"{signal}_base_mean"] = base["mean"]
        out[f"{signal}_base_std"] = base["std"]

        # Pente des moindres carrés sur les seules paires (t, x) de la fenêtre évaluée où x est non nul :
        # cov(t, x) / var(t).
        valid = x.notna()
        t = exploded["t_rel"].where(valid)
        sums = pd.DataFrame({"t": t, "x": x, "tx": t * x, "tt": t * t, "n": valid.astype("float64")})
        s = sums.groupby(keys).sum(min_count=1)
        n = s["n"]
        with np.errstate(divide="ignore", invalid="ignore"):
            cov = (s["tx"] - s["t"] * s["x"] / n) / (n - 1)
            var = (s["tt"] - s["t"] ** 2 / n) / (n - 1)
            slope = cov / var
        out[f"{signal}_slope"] = slope.where((n >= 2) & (var > 0))

        for stat in ("mean", "min", "max"):
            out[f"{signal}_dev_{stat}"] = out[f"{signal}_{stat}"] - out[f"{signal}_base_mean"]
        out[f"{signal}_dev_std"] = out[f"{signal}_std"] - out[f"{signal}_base_std"]

    # Une fenêtre de contexte sans mesure dans sa partie évaluée (fin d'un flux) ne produit pas de fenêtre.
    out = out[out["n_rows"] > 0].reset_index()
    out["window_start"] = _EPOCH + pd.to_timedelta(out.pop("window_start_s"), unit="s")
    out["window_end"] = out["window_start"] + pd.to_timedelta(WINDOW_SECONDS, unit="s")
    for column in ("n_rows", *VALID_COLUMNS, *BASE_VALID_COLUMNS):
        out[column] = out[column].astype("int64")
    for column in (*BASE_COLUMNS, *FEATURE_COLUMNS):
        out[column] = out[column].astype("float64")
    out["eligible"] = eligibility(out)
    return out[list(FEATURE_TABLE_COLUMNS)]


def eligibility(features: pd.DataFrame) -> pd.Series:
    """§ 5 : fenêtre évaluée assez complète, sans doublon apparent, ligne de base suffisante, features définies."""
    ok = features["n_rows"].between(MIN_ROWS, MAX_ROWS)
    for column in VALID_COLUMNS:
        ok &= features[column] >= MIN_VALID
    for column in BASE_VALID_COLUMNS:
        ok &= features[column] >= MIN_BASE_VALID
    return ok & features[list(FEATURE_COLUMNS)].notna().all(axis=1)
