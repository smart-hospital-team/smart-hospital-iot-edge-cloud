"""Génère les référentiels métier SYNTHÉTIQUES : rooms.csv, devices.csv, assignments.csv.

Règle d'affectation : sequential_v1
    Les patients de patients.csv sont triés selon le numéro de leur identifiant
    (Patient_1 < Patient_2 < ... < Patient_53). Le n-ième patient reçoit le n-ième
    moniteur (MON-nnn) et la n-ième chambre (ROOM-A101..A127 puis ROOM-B201..B226).

Garanties :
    - Seule la colonne Patient_id de patients.csv est lue : ni l'âge, ni le sexe,
      ni aucune mesure physiologique ne participe à la règle.
    - Aucune source n'est modifiée (lecture seule).
    - Aucun aléa ni horodatage : deux exécutions produisent des fichiers
      identiques octet pour octet.

Usage :
    python scripts/generate_synthetic_reference.py [--output-dir DIR]
"""
from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PATIENTS_CSV = PROJECT_ROOT / "data" / "raw" / "bidmc" / "patients.csv"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "data" / "reference" / "synthetic"

ASSIGNMENT_RULE = "sequential_v1"
IS_SYNTHETIC = "true"
EXPECTED_PATIENTS = 53

# (unit_code, unit_name, floor, room prefix, first room number, room count)
UNITS = [
    ("ICU-A", "Soins intensifs A", 1, "A", 101, 27),
    ("ICU-B", "Soins intensifs B", 2, "B", 201, 26),
]
BED_CAPACITY = 1

DEVICE_TYPE = "BEDSIDE_MONITOR"
DEVICE_MODEL = "SIM-MONITOR-1"
DEVICE_CHANNELS = "hr,pulse,resp,spo2"
DEVICE_SAMPLING_HZ = "1"
DEVICE_STATUS = "ACTIVE"

ROOM_FIELDS = ["room_id", "unit_code", "unit_name", "floor", "bed_capacity", "is_synthetic"]
DEVICE_FIELDS = ["device_id", "device_type", "model", "channels", "sampling_hz", "status", "is_synthetic"]
ASSIGNMENT_FIELDS = ["assignment_id", "patient_id", "device_id", "room_id", "assignment_rule", "is_synthetic"]

PATIENT_ID_PATTERN = re.compile(r"^Patient_(\d+)$")


def read_patient_ids(patients_csv: Path = PATIENTS_CSV) -> list[str]:
    """Lit uniquement la colonne Patient_id et renvoie les identifiants triés par numéro."""
    with patients_csv.open(newline="", encoding="ascii") as f:
        ids = [row["Patient_id"] for row in csv.DictReader(f)]

    for pid in ids:
        if not PATIENT_ID_PATTERN.match(pid):
            raise ValueError(f"Identifiant patient non conforme : {pid!r}")
    if len(ids) != len(set(ids)):
        raise ValueError("Identifiants patients dupliqués dans patients.csv")
    if len(ids) != EXPECTED_PATIENTS:
        raise ValueError(f"{EXPECTED_PATIENTS} patients attendus, {len(ids)} trouvés")

    return sorted(ids, key=lambda pid: int(PATIENT_ID_PATTERN.match(pid).group(1)))


def build_rooms() -> list[dict[str, str]]:
    rooms = []
    for unit_code, unit_name, floor, prefix, first, count in UNITS:
        for number in range(first, first + count):
            rooms.append({
                "room_id": f"ROOM-{prefix}{number}",
                "unit_code": unit_code,
                "unit_name": unit_name,
                "floor": str(floor),
                "bed_capacity": str(BED_CAPACITY),
                "is_synthetic": IS_SYNTHETIC,
            })
    return rooms


def build_devices(count: int) -> list[dict[str, str]]:
    return [{
        "device_id": f"MON-{n:03d}",
        "device_type": DEVICE_TYPE,
        "model": DEVICE_MODEL,
        "channels": DEVICE_CHANNELS,
        "sampling_hz": DEVICE_SAMPLING_HZ,
        "status": DEVICE_STATUS,
        "is_synthetic": IS_SYNTHETIC,
    } for n in range(1, count + 1)]


def build_assignments(patient_ids: list[str], devices: list[dict], rooms: list[dict]) -> list[dict[str, str]]:
    """sequential_v1 : rang du patient trié = rang du device = rang de la chambre."""
    if not (len(patient_ids) == len(devices) == len(rooms)):
        raise ValueError("sequential_v1 exige autant de patients, de devices et de chambres")
    return [{
        "assignment_id": f"ASG-{rank:03d}",
        "patient_id": pid,
        "device_id": device["device_id"],
        "room_id": room["room_id"],
        "assignment_rule": ASSIGNMENT_RULE,
        "is_synthetic": IS_SYNTHETIC,
    } for rank, (pid, device, room) in enumerate(zip(patient_ids, devices, rooms), start=1)]


def write_csv(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    # UTF-8 sans BOM, fins de ligne LF : sortie identique quel que soit l'OS.
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def generate(output_dir: Path = DEFAULT_OUTPUT_DIR, patients_csv: Path = PATIENTS_CSV) -> dict[str, Path]:
    patient_ids = read_patient_ids(patients_csv)
    rooms = build_rooms()
    devices = build_devices(len(patient_ids))
    assignments = build_assignments(patient_ids, devices, rooms)

    output_dir.mkdir(parents=True, exist_ok=True)
    outputs = {
        "rooms": output_dir / "rooms.csv",
        "devices": output_dir / "devices.csv",
        "assignments": output_dir / "assignments.csv",
    }
    write_csv(outputs["rooms"], ROOM_FIELDS, rooms)
    write_csv(outputs["devices"], DEVICE_FIELDS, devices)
    write_csv(outputs["assignments"], ASSIGNMENT_FIELDS, assignments)
    return outputs


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    args = parser.parse_args()
    for name, path in generate(args.output_dir).items():
        print(f"{name}: {path}")


if __name__ == "__main__":
    main()
