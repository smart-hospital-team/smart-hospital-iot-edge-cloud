"""Affectations patient -> moniteur -> chambre, lues depuis les référentiels synthétiques (D18 à D21).

assignments.csv est la seule source de la correspondance : la règle sequential_v1 n'est pas
recalculée ici. patients.csv n'est pas lu (D15 : aucune donnée démographique dans le simulateur).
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
