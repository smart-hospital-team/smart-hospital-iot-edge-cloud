"""Lecture de Numerics.csv en lecture seule, sans correction ni imputation.

Règles (D05 à D14, D50, D65) :
    - en-tête exact attendu ; toute anomalie de FORMAT arrête le simulateur avant publication ;
    - cellule vide -> None (null) ; "94" ou "94.0" -> 94 (conversion textuelle, sans flottant) ;
    - toute autre forme ("94.5", "NaN", " 94"...) -> SourceFormatError (rien n'est deviné) ;
    - les anomalies de VALEUR (RESP = 0, time_s = -1, extrêmes) sont conservées telles quelles ;
    - sample_index = rang de la ligne dans l'enregistrement du patient ; time_s doit augmenter de 1.
"""
from __future__ import annotations

import csv
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

from simulator.contract import SOURCE_FILE

EXPECTED_HEADER = ["Patient_id", "Time[s]", "HR", "PULSE", "RESP", "SpO2"]
VITAL_COLUMNS = ("HR", "PULSE", "RESP", "SpO2")

PATIENT_ID_RE = re.compile(r"^Patient_[1-9][0-9]*$")
TIME_RE = re.compile(r"^-?[0-9]+$")
VITAL_RE = re.compile(r"^-?[0-9]+(?:\.0+)?$")


class SourceError(Exception):
    """Erreur liée à la source : le simulateur ne publie rien."""


class SourceFormatError(SourceError):
    """Anomalie de format dans Numerics.csv."""


class SourceIntegrityError(SourceError):
    """Empreinte SHA-256 différente de la source auditée, sans dérogation explicite."""


@dataclass(frozen=True, slots=True)
class SourceSample:
    patient_id: str
    time_s: int
    sample_index: int
    line: int
    hr: int | None
    pulse: int | None
    resp: int | None
    spo2: int | None


@dataclass(frozen=True)
class SourceIntegrity:
    sha256: str
    expected_sha256: str
    matches_expected: bool
    mismatch_accepted: bool


def patient_number(patient_id: str) -> int:
    return int(patient_id.split("_", 1)[1])


def parse_vital(raw: str, *, line: int, column: str) -> int | None:
    if raw == "":
        return None
    if not VITAL_RE.match(raw):
        raise SourceFormatError(f"ligne {line}, colonne {column} : valeur non entière {raw!r}")
    return int(raw.split(".", 1)[0])


def parse_time(raw: str, *, line: int) -> int:
    if not TIME_RE.match(raw):
        raise SourceFormatError(f"ligne {line}, colonne Time[s] : valeur non entière {raw!r}")
    return int(raw)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_source_file(path: Path) -> None:
    if path.name != SOURCE_FILE:
        raise SourceError(f"le fichier source doit s'appeler {SOURCE_FILE} (contrat 2.0.0, source.file) : {path.name}")
    if not path.is_file():
        raise SourceError(
            f"source introuvable : {path}. data/raw/ n'est pas versionné dans git : "
            "placer Numerics.csv dans data/raw/bidmc/ ou utiliser --source.")


def verify_integrity(path: Path, expected_sha256: str, *, allow_mismatch: bool) -> SourceIntegrity:
    """Vérifie l'empreinte (D66). Sans dérogation explicite, une différence arrête tout."""
    check_source_file(path)
    actual = sha256_file(path)
    matches = actual == expected_sha256
    if not matches and not allow_mismatch:
        raise SourceIntegrityError(
            f"SHA-256 de {path.name} différent de la source auditée "
            f"(attendu {expected_sha256}, obtenu {actual}). Dérogation possible uniquement "
            "via --allow-source-mismatch.")
    return SourceIntegrity(actual, expected_sha256, matches, mismatch_accepted=not matches)


def load_numerics(path: Path) -> dict[str, tuple[SourceSample, ...]]:
    """Charge toutes les lignes, groupées par patient dans l'ordre du fichier."""
    check_source_file(path)
    recordings: dict[str, list[SourceSample]] = {}
    last_time: dict[str, int] = {}
    try:
        with path.open(newline="", encoding="utf-8") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if header != EXPECTED_HEADER:
                raise SourceFormatError(f"en-tête inattendu : {header!r} (attendu {EXPECTED_HEADER})")
            for row in reader:
                line = reader.line_num
                if len(row) != len(EXPECTED_HEADER):
                    raise SourceFormatError(f"ligne {line} : {len(row)} champs au lieu de {len(EXPECTED_HEADER)}")
                patient_id, raw_time, *raw_vitals = row
                if not PATIENT_ID_RE.match(patient_id):
                    raise SourceFormatError(f"ligne {line} : identifiant patient non conforme {patient_id!r}")
                time_s = parse_time(raw_time, line=line)
                if patient_id in last_time and time_s != last_time[patient_id] + 1:
                    raise SourceFormatError(
                        f"ligne {line} : {patient_id} time_s={time_s} après {last_time[patient_id]} "
                        "(pas de 1 s attendu, D09/D14)")
                last_time[patient_id] = time_s
                samples = recordings.setdefault(patient_id, [])
                hr, pulse, resp, spo2 = (parse_vital(v, line=line, column=c)
                                         for v, c in zip(raw_vitals, VITAL_COLUMNS))
                samples.append(SourceSample(patient_id, time_s, len(samples), line, hr, pulse, resp, spo2))
    except UnicodeDecodeError as exc:
        raise SourceFormatError(f"encodage invalide dans {path.name} : {exc}") from exc
    if not recordings:
        raise SourceFormatError(f"{path.name} ne contient aucune mesure")
    return {pid: tuple(samples) for pid, samples in recordings.items()}
