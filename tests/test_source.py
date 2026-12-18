"""Lecture de Numerics.csv : format strict, conversion sans imputation, ordre, traçabilité, intégrité."""
from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path

import support
from simulator.config import AUDITED_SOURCE_SHA256
from simulator.source import (SourceError, SourceFormatError, SourceIntegrityError, load_numerics, parse_time,
                              parse_vital, sha256_file, verify_integrity)

HEADER = "Patient_id,Time[s],HR,PULSE,RESP,SpO2\n"


def write_csv(directory: Path, body: str, header: str = HEADER, name: str = "Numerics.csv") -> Path:
    path = directory / name
    path.write_text(header + body, encoding="utf-8", newline="")
    return path


class ParseTest(unittest.TestCase):
    def test_parse_vital_valid(self):
        cases = {"": None, "94": 94, "93.0": 93, "0": 0, "0.0": 0, "100": 100, "-1": -1, "97.00": 97}
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                self.assertEqual(parse_vital(raw, line=2, column="HR"), expected)

    def test_parse_vital_rejects_anything_else(self):
        for raw in ["94.5", "NaN", "nan", " 94", "94 ", "1e2", "+5", "9,4", "?", "null", "0x10"]:
            with self.subTest(raw=raw), self.assertRaises(SourceFormatError) as ctx:
                parse_vital(raw, line=7, column="RESP")
            self.assertIn("ligne 7", str(ctx.exception))
            self.assertIn("RESP", str(ctx.exception))

    def test_parse_time(self):
        self.assertEqual(parse_time("-1", line=2), -1)
        self.assertEqual(parse_time("480", line=2), 480)
        for raw in ["1.0", "", "a"]:
            with self.assertRaises(SourceFormatError):
                parse_time(raw, line=2)


class SyntheticFileTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_minimal_file(self):
        path = write_csv(self.dir, "Patient_2,-1,63,63,18,97\nPatient_2,0,,63.0,0,\n")
        rec = load_numerics(path)
        s0, s1 = rec["Patient_2"]
        self.assertEqual((s0.time_s, s0.sample_index, s0.line), (-1, 0, 2))
        self.assertEqual((s1.hr, s1.pulse, s1.resp, s1.spo2, s1.line), (None, 63, 0, None, 3))

    def test_format_errors_stop_everything(self):
        bad = {
            "en-tête": (HEADER.replace("SpO2", "SPO2"), "Patient_1,0,1,1,1,1\n"),
            "colonnes": (HEADER, "Patient_1,0,1,1,1\n"),
            "identifiant": (HEADER, "Patient_01,0,1,1,1,1\n"),
            "time_s décimal": (HEADER, "Patient_1,0.0,1,1,1,1\n"),
            "pas != 1": (HEADER, "Patient_1,0,1,1,1,1\nPatient_1,2,1,1,1,1\n"),
            "doublon de temps": (HEADER, "Patient_1,0,1,1,1,1\nPatient_1,0,1,1,1,1\n"),
            "retour arrière": (HEADER, "Patient_1,1,1,1,1,1\nPatient_1,0,1,1,1,1\n"),
            "valeur décimale": (HEADER, "Patient_1,0,94.5,1,1,1\n"),
            "vide": (HEADER, ""),
        }
        for label, (header, body) in bad.items():
            with self.subTest(label), self.assertRaises(SourceFormatError):
                load_numerics(write_csv(self.dir, body, header))

    def test_file_name_must_match_contract(self):
        path = write_csv(self.dir, "Patient_1,0,1,1,1,1\n", name="Other.csv")
        with self.assertRaises(SourceError):
            load_numerics(path)

    def test_missing_file_message(self):
        with self.assertRaises(SourceError) as ctx:
            load_numerics(self.dir / "Numerics.csv")
        self.assertIn("data/raw", str(ctx.exception))


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class RealSourceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sha_before = sha256_file(support.NUMERICS_CSV)
        cls.rec = support.recordings()

    def test_volumes(self):
        self.assertEqual(len(self.rec), 53)
        self.assertEqual({len(s) for s in self.rec.values()}, {481})
        self.assertEqual(sum(len(s) for s in self.rec.values()), 25_493)

    def test_null_counts_match_audit(self):
        samples = [s for rec in self.rec.values() for s in rec]
        counts = {f: sum(getattr(s, f) is None for s in samples) for f in ("hr", "pulse", "resp", "spo2")}
        self.assertEqual(counts, {"hr": 4, "pulse": 128, "resp": 153, "spo2": 128})

    def test_values_kept_as_is(self):
        samples = [s for rec in self.rec.values() for s in rec]
        self.assertEqual(sum(s.resp == 0 for s in samples), 220)          # RESP = 0 conservé (D11)
        self.assertEqual(min(s.pulse for s in samples if s.pulse is not None), 37)
        self.assertEqual(min(s.spo2 for s in samples if s.spo2 is not None), 83)

    def test_order_lines_and_sample_index(self):
        for pid, samples in self.rec.items():
            n = int(pid.split("_")[1])
            self.assertEqual([s.sample_index for s in samples], list(range(481)))
            self.assertEqual([s.time_s for s in samples], list(range(samples[0].time_s, samples[0].time_s + 481)))
            for s in samples:
                self.assertEqual(s.line, 2 + (n - 1) * 481 + s.sample_index)

    def test_known_lines(self):
        p23 = self.rec["Patient_23"][0]
        self.assertEqual((p23.time_s, p23.sample_index, p23.line, p23.hr, p23.pulse, p23.resp, p23.spo2),
                         (-1, 0, 10584, 63, 63, 18, 97))
        p19 = self.rec["Patient_19"][0]
        self.assertEqual((p19.line, p19.hr, p19.pulse, p19.resp, p19.spo2), (8660, 74, None, 15, None))
        p13 = self.rec["Patient_13"][63]
        self.assertEqual((p13.line, p13.resp), (5837, 0))
        p27 = self.rec["Patient_27"][207]
        self.assertEqual((p27.line, p27.hr, p27.pulse), (12715, None, 88))

    def test_integrity_default_and_derogation(self):
        ok = verify_integrity(support.NUMERICS_CSV, AUDITED_SOURCE_SHA256, allow_mismatch=False)
        self.assertEqual((ok.matches_expected, ok.mismatch_accepted), (True, False))
        with tempfile.TemporaryDirectory() as t:
            copy = Path(t) / "Numerics.csv"
            shutil.copyfile(support.NUMERICS_CSV, copy)
            with copy.open("ab") as f:
                f.write(b"Patient_53,481,94,95,19,100\n")
            with self.assertRaises(SourceIntegrityError):
                verify_integrity(copy, AUDITED_SOURCE_SHA256, allow_mismatch=False)
            accepted = verify_integrity(copy, AUDITED_SOURCE_SHA256, allow_mismatch=True)
            self.assertEqual((accepted.matches_expected, accepted.mismatch_accepted), (False, True))

    def test_source_unchanged(self):
        self.assertEqual(self.sha_before, AUDITED_SOURCE_SHA256)
        load_numerics(support.NUMERICS_CSV)
        self.assertEqual(sha256_file(support.NUMERICS_CSV), AUDITED_SOURCE_SHA256)


if __name__ == "__main__":
    unittest.main()
