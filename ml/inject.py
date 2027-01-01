"""Injection d'anomalies connues dans une COPIE des mesures d'un patient, pour évaluer le modèle (ml/README.md).

Numerics.csv n'a pas d'étiquettes : on fabrique des épisodes dont on connaît le type, le début et la fin, puis on
mesure quelles fenêtres le modèle signale.

AVERTISSEMENT : les amplitudes et durées ci-dessous sont des VALEURS DE CONCEPTION DE TEST, choisies pour être
nettement visibles. Ce ne sont ni des seuils cliniques ni des normes physiologiques (D39, D149). Les mesures de
Numerics.csv ne sont jamais modifiées : chaque injection travaille sur une copie.

Forme d'un épisode : montée linéaire (ramp s), plateau (hold s), descente linéaire (ramp s). Les valeurs sont
arrondies à l'entier, comme celles d'un moniteur ; une valeur absente reste absente.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

PHYSIOLOGICAL = "physiological"
TECHNICAL = "technical"


@dataclass(frozen=True)
class AnomalyKind:
    name: str
    family: str
    catalog_id: str          # identifiant du catalogue des anomalies (reports/J2.5.2_F_RAPPORT.md, § 10)
    signals: tuple[str, ...]
    mode: str                # "offset" (décalage), "set" (valeur fixe) ou "freeze" (valeur figée)
    amount: float = 0.0
    hold: int = 60
    ramp: int = 15
    floor: float = 0.0
    ceiling: float = 300.0
    description: str = ""

    @property
    def length(self) -> int:
        return self.hold + 2 * self.ramp

    @property
    def min_overlap(self) -> int:
        """Recouvrement minimal entre une fenêtre et le plateau pour l'étiqueter positive."""
        return min(15, self.hold)


KINDS: dict[str, AnomalyKind] = {k.name: k for k in (
    AnomalyKind("tachycardia", PHYSIOLOGICAL, "P-01", ("hr_bpm", "pulse_bpm"), "offset", +35,
                description="HR et PULSE + 35 bpm"),
    AnomalyKind("bradycardia", PHYSIOLOGICAL, "P-01", ("hr_bpm", "pulse_bpm"), "offset", -30, floor=25,
                description="HR et PULSE - 30 bpm"),
    AnomalyKind("desaturation", PHYSIOLOGICAL, "P-02", ("spo2_pct",), "offset", -8, floor=50, ceiling=100,
                description="SpO2 - 8 points"),
    AnomalyKind("tachypnea", PHYSIOLOGICAL, "P-04", ("resp_rpm",), "offset", +14,
                description="RESP + 14 /min"),
    AnomalyKind("apnea", PHYSIOLOGICAL, "P-03", ("resp_rpm",), "set", 0, ramp=0,
                description="RESP = 0 pendant 60 s"),
    AnomalyKind("freeze", TECHNICAL, "Q-03", ("hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct"), "freeze", ramp=0,
                description="les 4 signaux figés pendant 60 s"),
    AnomalyKind("spike", TECHNICAL, "Q-04", ("hr_bpm",), "offset", +30, hold=3, ramp=0,
                description="HR + 30 bpm pendant 3 s"),
)}


@dataclass(frozen=True)
class Episode:
    episode_id: str
    kind: str
    run_id: str
    patient_id: str
    start: pd.Timestamp          # début de l'épisode (montée comprise)
    hold_start: pd.Timestamp
    hold_end: pd.Timestamp       # exclu
    end: pd.Timestamp            # exclu


def envelope(kind: AnomalyKind) -> np.ndarray:
    up = np.arange(1, kind.ramp + 1) / (kind.ramp + 1)
    return np.concatenate([up, np.ones(kind.hold), up[::-1]])


def inject(patient: pd.DataFrame, kind: AnomalyKind, start_index: int, *, run_id: str) -> tuple[pd.DataFrame, Episode]:
    """Copie des mesures d'un seul patient (triées par event_time), avec un épisode qui commence à start_index."""
    if patient["patient_id"].nunique() != 1:
        raise ValueError("inject() attend les mesures d'un seul patient")
    out = patient.sort_values("event_time").reset_index(drop=True).copy()
    if not 0 <= start_index <= len(out) - kind.length:
        raise ValueError(f"épisode hors de l'enregistrement : début {start_index}, longueur {kind.length}")
    span = slice(start_index, start_index + kind.length)
    weight = envelope(kind)
    for column in kind.signals:
        values = out[column].to_numpy(dtype="float64", copy=True)
        segment = values[span]
        if kind.mode == "offset":
            segment = segment + kind.amount * weight
        elif kind.mode == "set":
            segment = np.where(np.isnan(segment), np.nan, kind.amount)
        elif kind.mode == "freeze":
            before = values[: start_index + 1]
            known = before[~np.isnan(before)]
            frozen = known[-1] if known.size else np.nan
            segment = np.where(np.isnan(segment), np.nan, frozen)
        else:
            raise ValueError(f"mode inconnu : {kind.mode}")
        values[span] = np.clip(np.round(segment), kind.floor, kind.ceiling)
        out[column] = values
    out["run_id"] = run_id
    times = out["event_time"]
    second = pd.Timedelta(seconds=1)
    episode = Episode(
        episode_id=run_id, kind=kind.name, run_id=run_id, patient_id=out["patient_id"].iat[0],
        start=times.iat[start_index],
        hold_start=times.iat[start_index + kind.ramp],
        hold_end=times.iat[start_index + kind.ramp + kind.hold - 1] + second,
        end=times.iat[start_index + kind.length - 1] + second,
    )
    return out, episode


def overlap_seconds(window_start: pd.Series, window_end: pd.Series, start: pd.Timestamp,
                    end: pd.Timestamp) -> pd.Series:
    lo = window_start.where(window_start > start, start)
    hi = window_end.where(window_end < end, end)
    return (hi - lo).dt.total_seconds().clip(lower=0)
