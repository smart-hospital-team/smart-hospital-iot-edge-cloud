"""Séparation par patient, jeux d'évaluation étiquetés par injection, métriques (ml/README.md)."""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score

from ml.data import patient_number
from ml.features import assign_windows, build_window_features
from ml.inject import KINDS, overlap_seconds, inject
from ml.spec import MIN_BASE_VALID, WINDOW_SECONDS

# Séries consécutives de même âge et même sexe : peut-être un même individu (reports/audit_sources.md, § 3).
# Elles restent ensemble, dans le même sous-ensemble, pour éviter une fuite entre entraînement et test.
SUSPECTED_SAME_INDIVIDUAL = ((6, 7, 8, 9), (20, 21, 22, 23))
# Enregistrements anormaux sur tout ou presque tout leur durée, relevés par l'audit des sources avant tout modèle
# (reports/audit_sources.md, § 7.3 à 7.5). Ce relevé est descriptif : il ne pose aucun diagnostic.
# Ces enregistrements ne sont pas une référence de « normal » : ils sont exclus de l'entraînement et du calcul du
# seuil, et servent de contrôle naturel (le modèle doit les signaler). À valider par l'équipe (ml/README.md).
ATYPICAL_RECORDINGS = {
    "Patient_13": "RESP nulle (220 s) ou absente (146 s) sur 481 s ; capteur défaillant probable (§ 7.3)",
    "Patient_21": "HR au-dessus de 120 bpm pendant 446 s sur 481 (§ 7.5)",
    "Patient_25": "HR au-dessus de 120 bpm pendant 455 s sur 481 (§ 7.5)",
    "Patient_32": "SpO2 entre 83 et 87 % pendant 481 s sur 481 (§ 7.4)",
    "Patient_49": "SpO2 entre 84 et 88 % pendant 481 s sur 481 (§ 7.4)",
}
# Secondes laissées libres avant et après un épisode injecté. Au début : la ligne de base minimale (MIN_BASE_VALID)
# plus une fenêtre, car une fenêtre sans ligne de base n'est pas évaluée.
EPISODE_MARGIN_START = MIN_BASE_VALID + WINDOW_SECONDS
EPISODE_MARGIN_END = 40


def patient_unit(patient_id: str) -> int:
    """Unité de séparation : le premier numéro du groupe SUSPECTED_SAME_INDIVIDUAL du patient, sinon son numéro."""
    number = patient_number(patient_id)
    for group in SUSPECTED_SAME_INDIVIDUAL:
        if number in group:
            return group[0]
    return number


def split_patients(patient_ids, *, seed: int, n_test: int = 10) -> dict[str, list[str]]:
    """Séparation par patient : train et test (patients de référence), et atypical (contrôle naturel).

    Les enregistrements de ATYPICAL_RECORDINGS sont mis à part. Les autres sont tirés par unité (patient_unit), qui
    reste entière. Le seuil est calibré par validation croisée sur train (ml/train.py) : pas de jeu de validation.
    """
    present = set(patient_ids)
    atypical = sorted(present & set(ATYPICAL_RECORDINGS), key=patient_number)
    ids = sorted(present - set(atypical), key=patient_number)
    units: dict[int, list[str]] = {}
    for pid in ids:
        units.setdefault(patient_unit(pid), []).append(pid)
    unit_list = list(units.values())
    order = np.random.default_rng(seed).permutation(len(unit_list))
    split = {"train": [], "test": []}
    for i in order:
        split["test" if len(split["test"]) < n_test else "train"].extend(unit_list[i])
    split = {name: sorted(members, key=patient_number) for name, members in split.items()}
    split["atypical"] = atypical
    return split


def atypical_check(features: pd.DataFrame, scores: np.ndarray, threshold: float) -> dict:
    """Part des fenêtres éligibles signalées, par enregistrement atypique (`features` et `scores` dans le même ordre)."""
    flagged = pd.Series(scores >= threshold, index=features["patient_id"].to_numpy())
    by_patient = flagged.groupby(level=0)
    return {pid: {"reason": ATYPICAL_RECORDINGS.get(pid, ""), "n_windows": int(by_patient.size()[pid]),
                  "flagged": float(by_patient.mean()[pid])}
            for pid in sorted(by_patient.groups, key=patient_number)}


def build_eval_set(silver: pd.DataFrame, clean_features: pd.DataFrame, patients: list[str], *,
                   kinds=tuple(KINDS), episodes_per_kind: int, seed: int) -> pd.DataFrame:
    """Fenêtres éligibles étiquetées : négatives = fenêtres d'origine, positives = fenêtres d'épisodes injectés.

    Une fenêtre d'une copie injectée est positive si elle recouvre le plateau d'au moins min_overlap secondes ;
    les autres fenêtres des copies (ambiguës, ou identiques aux fenêtres d'origine) sont écartées.
    """
    rng = np.random.default_rng(seed)
    negatives = clean_features[clean_features["patient_id"].isin(patients) & clean_features["eligible"]].copy()
    negatives["label"] = 0
    negatives["kind"] = "none"
    negatives["episode_id"] = None
    parts = [negatives]
    for pid in patients:
        series = silver[silver["patient_id"] == pid]
        for name in kinds:
            kind = KINDS[name]
            for e in range(episodes_per_kind):
                start = int(rng.integers(EPISODE_MARGIN_START,
                                         len(series) - kind.length - EPISODE_MARGIN_END + 1))
                copy, episode = inject(series, kind, start, run_id=f"inject:{name}:{pid}:{e}")
                windows = build_window_features(copy)
                windows = windows[windows["eligible"]]
                overlap = overlap_seconds(windows["window_start"], windows["window_end"],
                                          episode.hold_start, episode.hold_end)
                positives = windows[overlap >= kind.min_overlap].copy()
                positives["label"] = 1
                positives["kind"] = name
                positives["episode_id"] = episode.episode_id
                parts.append(positives)
    return pd.concat(parts, ignore_index=True)


def _rates(y: np.ndarray, flagged: np.ndarray) -> dict:
    tp = int(np.sum(flagged & (y == 1)))
    fp = int(np.sum(flagged & (y == 0)))
    fn = int(np.sum(~flagged & (y == 1)))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": precision, "recall": recall, "f1": f1, "tp": tp, "fp": fp, "fn": fn}


def evaluate(eval_set: pd.DataFrame, scores: np.ndarray, threshold: float) -> dict:
    """Métriques globales et par type d'anomalie, à un seuil donné."""
    y = eval_set["label"].to_numpy()
    flagged = scores >= threshold
    negative = y == 0
    report = {
        "n_windows_negative": int(negative.sum()),
        "n_windows_positive": int((~negative).sum()),
        "alert_rate_clean": float(flagged[negative].mean()),
        **_rates(y, flagged),
        "roc_auc": float(roc_auc_score(y, scores)),
        "average_precision": float(average_precision_score(y, scores)),
        "by_kind": {},
    }
    for name in sorted(set(eval_set["kind"]) - {"none"}):
        mask = negative | (eval_set["kind"] == name).to_numpy()
        yk, sk, fk = y[mask], scores[mask], flagged[mask]
        episodes = eval_set.loc[eval_set["kind"] == name, "episode_id"].to_numpy()
        detected = pd.Series(flagged[eval_set["kind"] == name]).groupby(episodes).any()
        report["by_kind"][name] = {
            "n_windows_positive": int((yk == 1).sum()),
            **_rates(yk, fk),
            "roc_auc": float(roc_auc_score(yk, sk)),
            "average_precision": float(average_precision_score(yk, sk)),
            "episode_recall": float(detected.mean()),
            "n_episodes": int(detected.size),
        }
    return report


def natural_check(silver: pd.DataFrame, features: pd.DataFrame, scores: np.ndarray, threshold: float, *,
                  patient_id: str = "Patient_13", column: str = "resp_rpm", value: float = 0.0,
                  min_rows: int = 15) -> dict:
    """Contrôle sur une anomalie présente naturellement : fenêtres contenant au moins min_rows mesures égales à value.

    `features` et `scores` sont les fenêtres éligibles du patient, dans le même ordre.
    """
    series = silver[silver["patient_id"] == patient_id]
    exploded = assign_windows(series)
    exploded = exploded[exploded["in_window"]]
    hits =(exploded[column] == value).groupby(exploded["window_start_s"]).sum()
    starts_s = (features["window_start"] - pd.Timestamp("1970-01-01T00:00:00Z")).dt.total_seconds()
    in_episode = starts_s.map(hits).fillna(0).to_numpy() >= min_rows
    flagged = scores >= threshold
    return {
        "patient_id": patient_id,
        "condition": f"{column} == {value:g} sur au moins {min_rows} s de la fenêtre",
        "n_windows_in_episode": int(in_episode.sum()),
        "flagged_in_episode": float(flagged[in_episode].mean()) if in_episode.any() else None,
        "n_windows_outside": int((~in_episode).sum()),
        "flagged_outside": float(flagged[~in_episode].mean()) if (~in_episode).any() else None,
    }
