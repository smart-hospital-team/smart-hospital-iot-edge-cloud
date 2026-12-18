"""Affectations patient -> moniteur -> chambre lues depuis les référentiels synthétiques."""
from __future__ import annotations

import csv
import shutil
import tempfile
import unittest
from pathlib import Path

import support
from simulator.reference import ReferenceDataError, load_assignments, resolve


class RealReferenceTest(unittest.TestCase):
    def test_load(self):
        a = load_assignments(support.REFERENCE_DIR)
        self.assertEqual(len(a), 53)
        self.assertEqual((a["Patient_1"].device_id, a["Patient_1"].room_id), ("MON-001", "ROOM-A101"))
        self.assertEqual((a["Patient_23"].device_id, a["Patient_23"].room_id), ("MON-023", "ROOM-A123"))
        self.assertEqual((a["Patient_53"].device_id, a["Patient_53"].room_id), ("MON-053", "ROOM-B226"))
        self.assertEqual(len({x.device_id for x in a.values()}), 53)

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_resolve_with_source(self):
        resolved = resolve(support.recordings(), load_assignments(support.REFERENCE_DIR))
        self.assertEqual(set(resolved), set(support.recordings()))

    def test_resolve_requires_exact_match(self):
        a = load_assignments(support.REFERENCE_DIR)
        with self.assertRaises(ReferenceDataError):
            resolve(list(a) + ["Patient_54"], a)          # patient sans affectation
        with self.assertRaises(ReferenceDataError):
            resolve(list(a)[:-1], a)                      # affectation sans données


class BrokenReferenceTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.reset()

    def reset(self):
        for name in ("devices.csv", "assignments.csv"):
            shutil.copyfile(support.REFERENCE_DIR / name, self.dir / name)

    def tearDown(self):
        self._tmp.cleanup()

    def edit(self, name: str, row_index: int, **changes):
        path = self.dir / name
        with path.open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fields, rows = reader.fieldnames, list(reader)
        rows[row_index].update(changes)
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
            w.writeheader()
            w.writerows(rows)

    def test_inconsistencies_are_rejected(self):
        cases = [
            ("devices.csv", 1, {"device_id": "MON-001"}),            # device dupliqué
            ("devices.csv", 4, {"status": "INACTIVE"}),
            ("devices.csv", 4, {"channels": "hr,pulse"}),
            ("devices.csv", 4, {"sampling_hz": "2"}),
            ("devices.csv", 4, {"is_synthetic": "false"}),
            ("assignments.csv", 1, {"patient_id": "Patient_1"}),     # patient affecté deux fois
            ("assignments.csv", 1, {"device_id": "MON-001"}),        # device affecté deux fois
            ("assignments.csv", 1, {"device_id": "MON-999"}),        # device inconnu
            ("assignments.csv", 1, {"device_id": "MON-2"}),          # format non conforme
        ]
        for name, idx, changes in cases:
            with self.subTest(name=name, changes=changes):
                self.reset()
                self.edit(name, idx, **changes)
                with self.assertRaises(ReferenceDataError):
                    load_assignments(self.dir)

    def test_missing_file(self):
        (self.dir / "devices.csv").unlink()
        with self.assertRaises(ReferenceDataError):
            load_assignments(self.dir)


if __name__ == "__main__":
    unittest.main()
