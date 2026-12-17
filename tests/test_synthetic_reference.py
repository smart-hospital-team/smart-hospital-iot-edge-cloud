"""Contrôles automatisés des référentiels synthétiques (Jalon 1).

Exécution (bibliothèque standard uniquement) :
    python -m unittest discover -s tests -v
"""
from __future__ import annotations

import csv
import hashlib
import shutil
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import generate_synthetic_reference as gen  # noqa: E402

RAW_DIR = PROJECT_ROOT / "data" / "raw" / "bidmc"
REF_DIR = PROJECT_ROOT / "data" / "reference" / "synthetic"
REFERENCE_FILES = ("rooms.csv", "devices.csv", "assignments.csv")

# Empreintes relevées lors de l'audit initial (reports/audit_sources.md, section 1).
SOURCE_SHA256 = {
    "Numerics.csv": "0f68a409b9ed01ab9f606a8382d631f7737be9fecfd4366f6f2df40b9c0fd968",
    "patients.csv": "ed7cbc0f1776970551243d69220629ec1bcd5cf528210e78d5bd8596d003de03",
}


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class SyntheticReferenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.patients = read_rows(RAW_DIR / "patients.csv")
        cls.patient_ids = {p["Patient_id"] for p in cls.patients}
        cls.rooms = read_rows(REF_DIR / "rooms.csv")
        cls.devices = read_rows(REF_DIR / "devices.csv")
        cls.assignments = read_rows(REF_DIR / "assignments.csv")

    # -- 1 à 3 : volumétrie ---------------------------------------------------
    def test_01_exactly_53_patients_covered(self):
        covered = {a["patient_id"] for a in self.assignments}
        self.assertEqual(len(covered), 53)
        self.assertEqual(covered, self.patient_ids)

    def test_02_exactly_53_devices(self):
        self.assertEqual(len(self.devices), 53)

    def test_03_exactly_53_rooms(self):
        self.assertEqual(len(self.rooms), 53)
        per_unit = Counter(r["unit_code"] for r in self.rooms)
        self.assertEqual(per_unit, {"ICU-A": 27, "ICU-B": 26})
        expected = [f"ROOM-A{n}" for n in range(101, 128)] + [f"ROOM-B{n}" for n in range(201, 227)]
        self.assertEqual([r["room_id"] for r in self.rooms], expected)

    # -- 4 à 6 : unicité ------------------------------------------------------
    def test_04_no_duplicate_patient_id(self):
        source_ids = [p["Patient_id"] for p in self.patients]
        self.assertEqual(len(source_ids), len(set(source_ids)))
        assigned = [a["patient_id"] for a in self.assignments]
        self.assertEqual(len(assigned), len(set(assigned)))

    def test_05_no_duplicate_device_id(self):
        ids = [d["device_id"] for d in self.devices]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(ids, [f"MON-{n:03d}" for n in range(1, 54)])

    def test_06_no_duplicate_room_id(self):
        ids = [r["room_id"] for r in self.rooms]
        self.assertEqual(len(ids), len(set(ids)))

    # -- 7 à 10 : cardinalités des affectations -------------------------------
    def test_07_each_patient_has_a_device(self):
        by_patient = Counter(a["patient_id"] for a in self.assignments if a["device_id"])
        for pid in self.patient_ids:
            self.assertEqual(by_patient[pid], 1, pid)

    def test_08_each_patient_has_a_room(self):
        by_patient = Counter(a["patient_id"] for a in self.assignments if a["room_id"])
        for pid in self.patient_ids:
            self.assertEqual(by_patient[pid], 1, pid)

    def test_09_each_device_has_a_single_patient(self):
        by_device = Counter(a["device_id"] for a in self.assignments)
        self.assertTrue(all(n == 1 for n in by_device.values()))
        self.assertEqual(set(by_device), {d["device_id"] for d in self.devices})

    def test_10_each_room_has_at_most_one_patient(self):
        by_room = Counter(a["room_id"] for a in self.assignments)
        capacity = {r["room_id"]: int(r["bed_capacity"]) for r in self.rooms}
        for room_id, n in by_room.items():
            self.assertLessEqual(n, capacity[room_id], room_id)
            self.assertLessEqual(n, 1, room_id)

    # -- 11 : intégrité référentielle -----------------------------------------
    def test_11_foreign_keys_are_valid(self):
        device_ids = {d["device_id"] for d in self.devices}
        room_ids = {r["room_id"] for r in self.rooms}
        for a in self.assignments:
            self.assertIn(a["patient_id"], self.patient_ids)
            self.assertIn(a["device_id"], device_ids)
            self.assertIn(a["room_id"], room_ids)
        ids = [a["assignment_id"] for a in self.assignments]
        self.assertEqual(len(ids), len(set(ids)))

    # -- 12 : marquage synthétique --------------------------------------------
    def test_12_all_rows_flagged_synthetic(self):
        for table in (self.rooms, self.devices, self.assignments):
            self.assertTrue(table)
            self.assertTrue(all(row["is_synthetic"] == "true" for row in table))

    # -- 13 : reproductibilité ------------------------------------------------
    def test_13_generation_is_reproducible(self):
        with tempfile.TemporaryDirectory() as t1, tempfile.TemporaryDirectory() as t2:
            gen.generate(Path(t1))
            gen.generate(Path(t2))
            for name in REFERENCE_FILES:
                first = (Path(t1) / name).read_bytes()
                self.assertEqual(first, (Path(t2) / name).read_bytes(), name)
                self.assertEqual(first, (REF_DIR / name).read_bytes(),
                                 f"{name} versionné diffère d'une régénération")

    # -- 14 : sources intactes ------------------------------------------------
    def test_14_original_sources_unchanged(self):
        for name, expected in SOURCE_SHA256.items():
            self.assertEqual(sha256(RAW_DIR / name), expected, name)
        with tempfile.TemporaryDirectory() as t:
            gen.generate(Path(t))
        for name, expected in SOURCE_SHA256.items():
            self.assertEqual(sha256(RAW_DIR / name), expected, f"{name} modifié par la génération")

    # -- Contrôles complémentaires --------------------------------------------
    def test_headers_match_specification(self):
        expected = {
            "rooms.csv": gen.ROOM_FIELDS,
            "devices.csv": gen.DEVICE_FIELDS,
            "assignments.csv": gen.ASSIGNMENT_FIELDS,
        }
        for name, fields in expected.items():
            with (REF_DIR / name).open(newline="", encoding="utf-8") as f:
                self.assertEqual(next(csv.reader(f)), fields, name)

    def test_sequential_v1_rank_mapping(self):
        rooms_in_order = [r["room_id"] for r in self.rooms]
        for a in self.assignments:
            n = int(a["patient_id"].split("_")[1])
            self.assertEqual(a["assignment_rule"], "sequential_v1")
            self.assertEqual(a["device_id"], f"MON-{n:03d}")
            self.assertEqual(a["room_id"], rooms_in_order[n - 1])
            self.assertEqual(a["assignment_id"], f"ASG-{n:03d}")
        first, last = self.assignments[0], self.assignments[-1]
        self.assertEqual((first["patient_id"], first["device_id"], first["room_id"]),
                         ("Patient_1", "MON-001", "ROOM-A101"))
        self.assertEqual((last["patient_id"], last["device_id"], last["room_id"]),
                         ("Patient_53", "MON-053", "ROOM-B226"))

    def test_rule_ignores_age_and_gender(self):
        """Changer Age/Gender et l'ordre des lignes ne change pas les affectations."""
        with tempfile.TemporaryDirectory() as t:
            altered = Path(t) / "patients.csv"
            rows = list(reversed(self.patients))
            with altered.open("w", newline="", encoding="ascii") as f:
                w = csv.DictWriter(f, fieldnames=["Patient_id", "Age", "Gender"], lineterminator="\n")
                w.writeheader()
                for i, row in enumerate(rows):
                    w.writerow({"Patient_id": row["Patient_id"], "Age": str(20 + i), "Gender": "M" if i % 2 else "F"})
            out = Path(t) / "out"
            gen.generate(out, patients_csv=altered)
            self.assertEqual((out / "assignments.csv").read_bytes(), (REF_DIR / "assignments.csv").read_bytes())

    def test_device_attributes(self):
        for d in self.devices:
            self.assertEqual(d["device_type"], "BEDSIDE_MONITOR")
            self.assertEqual(d["model"], "SIM-MONITOR-1")
            self.assertEqual(d["channels"], "hr,pulse,resp,spo2")
            self.assertEqual(d["sampling_hz"], "1")
            self.assertEqual(d["status"], "ACTIVE")


if __name__ == "__main__":
    unittest.main()
