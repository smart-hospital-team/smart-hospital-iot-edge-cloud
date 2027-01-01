"""« Silver locale » construite depuis Numerics.csv (docs/ml_features.md, § 8).

Le fichier source est lu en lecture seule et n'est jamais modifié. Aucune correction ni imputation : une cellule vide
reste NaN. Les colonnes sont celles de la Silver attendue (§ 2).
"""
from __future__ import annotations

import csv
import hashlib
from pathlib import Path

import pandas as pd

from ml.spec import SIGNALS

ROOT = Path(__file__).resolve().parent.parent
NUMERICS_CSV = ROOT / "data" / "raw" / "bidmc" / "Numerics.csv"
ASSIGNMENTS_CSV = ROOT / "data" / "reference" / "synthetic" / "assignments.csv"

# Empreinte auditée (simulator/config.py, AUDITED_SOURCE_SHA256) : la même source que le simulateur.
NUMERICS_SHA256 = "0f68a409b9ed01ab9f606a8382d631f7737be9fecfd4366f6f2df40b9c0fd968"

TRAINING_RUN_ID = "numerics-csv"
TRAINING_T0 = pd.Timestamp("2026-01-01T00:00:00Z")

_CSV_TO_SILVER = {"HR": "hr_bpm", "PULSE": "pulse_bpm", "RESP": "resp_rpm", "SpO2": "spo2_pct"}


class SourceError(RuntimeError):
    """Source absente ou différente de la source auditée."""


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_assignments(path: Path = ASSIGNMENTS_CSV) -> dict[str, str]:
    with path.open(newline="", encoding="utf-8") as f:
        return {row["patient_id"]: row["device_id"] for row in csv.DictReader(f)}


def patient_number(patient_id: str) -> int:
    return int(patient_id.rsplit("_", 1)[1])


def load_silver(path: Path = NUMERICS_CSV, *, verify: bool = True) -> pd.DataFrame:
    """Mesures de Numerics.csv au format Silver : une ligne par patient et par seconde.

    event_time = TRAINING_T0 + sample_index secondes, où sample_index est le rang de la ligne dans l'enregistrement
    du patient (comme le tick d'un Replay) ; Time[s] n'est pas utilisé.
    """
    if not path.is_file():
        raise SourceError(f"source absente : {path} (data/raw/ n'est pas versionné, voir HANDOVER.md § 9)")
    if verify and (actual := sha256_of(path)) != NUMERICS_SHA256:
        raise SourceError(f"empreinte inattendue pour {path} : {actual}")

    raw = pd.read_csv(path)
    devices = read_assignments()
    unknown = sorted(set(raw["Patient_id"]) - set(devices))
    if unknown:
        raise SourceError(f"patients sans moniteur affecté : {unknown[:5]}")

    silver = pd.DataFrame({
        "run_id": TRAINING_RUN_ID,
        "patient_id": raw["Patient_id"],
        "device_id": raw["Patient_id"].map(devices),
    })
    sample_index = raw.groupby("Patient_id", sort=False).cumcount()
    silver["sample_index"] = sample_index
    silver["event_time"] = TRAINING_T0 + pd.to_timedelta(sample_index, unit="s")
    for csv_column, silver_column in _CSV_TO_SILVER.items():
        silver[silver_column] = raw[csv_column].astype("float64")
    assert set(_CSV_TO_SILVER.values()) == set(SIGNALS.values())
    return silver
