"""Affectations patient -> moniteur -> chambre, lues depuis les référentiels synthétiques (D18 à D21).

assignments.csv est la seule source de la correspondance : la règle sequential_v1 n'est pas
recalculée ici. patients.csv n'est pas lu (D15 : aucune donnée démographique dans le simulateur).

Contrôle des collisions du mode Synthetic (J2.4.3-C, D129) : load_reference_ids lit, en lecture seule,
les identifiants des trois référentiels (rooms.csv compris) ; find_collisions compare des identités à ces
identifiants, espace par espace (device_id, patient_id, assignment_id, room_id), sans unicité globale.
"""
from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

DEVICE_ID_RE = re.compile(r"^MON-[0-9]{3}$")
EXPECTED_CHANNELS = "hr,pulse,resp,spo2"
ASSIGNMENT_COLUMNS = {"assignment_id", "patient_id", "device_id", "room_id", "assignment_rule", "is_synthetic"}
DEVICE_COLUMNS = {"device_id", "device_type", "model", "channels", "sampling_hz", "status", "is_synthetic"}
ROOM_COLUMNS = {"room_id", "unit_code", "unit_name", "floor", "bed_capacity", "is_synthetic"}
ID_NAMESPACES = ("device_id", "patient_id", "assignment_id", "room_id")   # D129


class ReferenceDataError(Exception):
    """Référentiel incohérent : le simulateur ne publie rien."""


@dataclass(frozen=True)
class DeviceAssignment:
    assignment_id: str
    patient_id: str
    device_id: str
    room_id: str  # utilisé seulement pour les logs : absent du message (contrat 2.0.0)


def _read(path: Path, required: set[str]) -> list[dict[str, str]]:
    if not path.is_file():
        raise ReferenceDataError(f"référentiel introuvable : {path}")
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ReferenceDataError(f"{path.name} : colonnes manquantes {sorted(missing)}")
        rows = list(reader)
    for row in rows:
        if row["is_synthetic"] != "true":
            raise ReferenceDataError(f"{path.name} : ligne non marquée is_synthetic=true : {row}")
    return rows


def load_assignments(reference_dir: Path) -> dict[str, DeviceAssignment]:
    devices = _read(reference_dir / "devices.csv", DEVICE_COLUMNS)
    device_by_id: dict[str, dict[str, str]] = {}
    for d in devices:
        if d["device_id"] in device_by_id:
            raise ReferenceDataError(f"devices.csv : device_id dupliqué {d['device_id']}")
        device_by_id[d["device_id"]] = d

    assignments: dict[str, DeviceAssignment] = {}
    used_devices: set[str] = set()
    for row in _read(reference_dir / "assignments.csv", ASSIGNMENT_COLUMNS):
        pid, dev = row["patient_id"], row["device_id"]
        if pid in assignments:
            raise ReferenceDataError(f"assignments.csv : plusieurs affectations pour {pid}")
        if dev in used_devices:
            raise ReferenceDataError(f"assignments.csv : {dev} affecté à plusieurs patients")
        if not DEVICE_ID_RE.match(dev):
            raise ReferenceDataError(f"assignments.csv : device_id non conforme {dev!r}")
        device = device_by_id.get(dev)
        if device is None:
            raise ReferenceDataError(f"assignments.csv : {dev} absent de devices.csv")
        if device["status"] != "ACTIVE":
            raise ReferenceDataError(f"devices.csv : {dev} n'est pas ACTIVE ({device['status']})")
        if device["channels"] != EXPECTED_CHANNELS or device["sampling_hz"] != "1":
            raise ReferenceDataError(f"devices.csv : {dev} n'émet pas {EXPECTED_CHANNELS} à 1 Hz")
        used_devices.add(dev)
        assignments[pid] = DeviceAssignment(row["assignment_id"], pid, dev, row["room_id"])
    return assignments


def resolve(patient_ids: Iterable[str], assignments: dict[str, DeviceAssignment]) -> dict[str, DeviceAssignment]:
    """Exige une correspondance exacte entre les patients de la source et les affectations (D65)."""
    source_ids = set(patient_ids)
    missing = sorted(source_ids - set(assignments))
    extra = sorted(set(assignments) - source_ids)
    if missing or extra:
        raise ReferenceDataError(f"affectations incohérentes avec la source : sans affectation={missing}, "
                             f"affectations sans données={extra}")
    return {pid: assignments[pid] for pid in source_ids}


@dataclass(frozen=True)
class ReferenceIds:
    """Identifiants des référentiels, par espace (D129). Lus pour le contrôle des collisions seulement."""
    device_id: frozenset[str]        # devices.csv et colonne device_id d'assignments.csv
    patient_id: frozenset[str]       # assignments.csv
    assignment_id: frozenset[str]    # assignments.csv
    room_id: frozenset[str]          # rooms.csv et colonne room_id d'assignments.csv


def _column(rows: list[dict[str, str]], column: str, file_name: str, *, unique: bool) -> set[str]:
    values: list[str] = []
    for row in rows:
        value = (row[column] or "").strip()
        if not value:
            raise ReferenceDataError(f"{file_name} : {column} vide : {row}")
        values.append(value)
    if unique:
        duplicates = sorted({v for v in values if values.count(v) > 1})
        if duplicates:
            raise ReferenceDataError(f"{file_name} : {column} en double {duplicates}")
    return set(values)


def load_reference_ids(reference_dir: Path) -> ReferenceIds:
    """Lit devices.csv, assignments.csv et rooms.csv (lecture seule, D129).

    Contrôles de structure seulement : fichier présent, colonnes requises, is_synthetic = true, valeurs non
    vides, clé primaire unique dans son fichier. Les contrôles propres au Replay (statut, canaux, 1 Hz,
    correspondance avec la source) relèvent de load_assignments et ne s'appliquent pas ici.
    Lève ReferenceDataError (code 2)."""
    devices = _read(reference_dir / "devices.csv", DEVICE_COLUMNS)
    assignments = _read(reference_dir / "assignments.csv", ASSIGNMENT_COLUMNS)
    rooms = _read(reference_dir / "rooms.csv", ROOM_COLUMNS)
    return ReferenceIds(
        device_id=frozenset(_column(devices, "device_id", "devices.csv", unique=True)
                            | _column(assignments, "device_id", "assignments.csv", unique=False)),
        patient_id=frozenset(_column(assignments, "patient_id", "assignments.csv", unique=False)),
        assignment_id=frozenset(_column(assignments, "assignment_id", "assignments.csv", unique=True)),
        room_id=frozenset(_column(rooms, "room_id", "rooms.csv", unique=True)
                          | _column(assignments, "room_id", "assignments.csv", unique=False)),
    )


def find_collisions(identities: Iterable, reference_ids: ReferenceIds) -> dict[str, list[str]]:
    """Collisions entre des identités (objets dotés de device_id, patient_id, assignment_id et room_id, par
    exemple SyntheticIdentity) et les référentiels, **espace par espace** (D129) : une même chaîne dans deux
    espaces différents n'est pas une collision. Rend {espace: valeurs triées}, seulement pour les espaces en
    collision ; un dictionnaire vide signifie aucune collision."""
    identities = list(identities)
    collisions = {}
    for namespace in ID_NAMESPACES:
        values = {getattr(identity, namespace) for identity in identities}
        common = sorted(values & getattr(reference_ids, namespace))
        if common:
            collisions[namespace] = common
    return collisions
