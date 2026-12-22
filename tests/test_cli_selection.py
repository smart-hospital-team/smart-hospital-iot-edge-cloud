"""Sélection des patients Replay par la ligne de commande (J2.4.2, D108 à D113), sans réseau.

Identifiants des tests : reports/J2.4.2_CADRAGE.md, § 7 (C-02, T-SEL-04, -05, -09, -10, -13). Les
copies modifiées de la source ou des référentiels sont créées dans un répertoire temporaire : les
fichiers originaux ne sont jamais modifiés. Le MQTT utilise le faux client paho de test_publisher.py.
"""
from __future__ import annotations

import contextlib
import io
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import support
from test_cli import read_run
from test_publisher import FakeClient
from simulator.cli import EXIT_INVALID, EXIT_OK, main
from simulator.config import AUDITED_SOURCE_SHA256
from simulator.source import sha256_file

FIVE = [f"Patient_{n}" for n in range(1, 6)]


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class CliSelectionTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.runs = self.tmp / "runs"
        self.addCleanup(self._tmp.cleanup)

    def cli(self, *args: str, runs: Path | None = None) -> int:
        return main(["--runs-dir", str(runs or self.runs), "--log-level", "ERROR", *args])

    def assert_nothing_left(self, runs: Path | None = None):
        runs = runs or self.runs
        self.assertFalse(runs.exists() and any(runs.iterdir()), list(runs.iterdir()) if runs.exists() else None)

    # -- C-02 (T-SEL-02 et T-SEL-06 de bout en bout) -----------------------------------------------
    def test_first_five_patients_end_to_end(self):
        self.assertEqual(self.cli("--replay-patients", "5", "--speed", "1000"), EXIT_OK)
        manifest, lines = read_run(self.runs)
        self.assertEqual(len(lines), 2_405)
        validator = support.schema_validator()
        devices = {env["payload"]["device_id"] for env in lines}
        self.assertEqual(devices, {f"MON-{n:03d}" for n in range(1, 6)})
        for env in lines:
            self.assertEqual(list(validator.iter_errors(env["payload"])), [])
            self.assertEqual(env["topic"], f"smart-hospital-test/v2/devices/{env['payload']['device_id']}/vitals")
        self.assertEqual(manifest["replay_selection"], {"strategy": "count", "requested": 5, "patient_ids": FIVE,
                                                        "device_ids": sorted(devices), "count": 5})
        self.assertEqual((manifest["status"], manifest["expected_messages_total"]), ("completed", 2_405))
        self.assertEqual(set(manifest["expected_messages_per_device"]), devices)
        self.assertEqual(manifest["source"]["sha256"], AUDITED_SOURCE_SHA256)      # fichier complet
        self.assertEqual(manifest["simulator_version"], "0.10.0")                   # J2.5.2-D (0.9.0 en J2.5.2-B, 0.8.0 en J2.5.2-A, 0.7.0 en J2.4.4-D)
        self.assertEqual(list(self.runs.glob("*.lock")), [])

    # -- T-SEL-04 : entrées invalides, code 2, rien de publié --------------------------------------
    def test_invalid_selections_publish_nothing(self):
        returned = [("--replay-patients", "0"), ("--replay-patients", "-1"),
                    ("--replay-patient-ids", "Patient_01"), ("--replay-patient-ids", "patient_5"),
                    ("--replay-patient-ids", "MON-005"), ("--replay-patient-ids", "Patient_5,Patient_5"),
                    ("--replay-patient-ids", "Patient_5", "Patient_5"), ("--replay-patient-ids", "Patient_5,,Patient_13"),
                    ("--replay-patient-ids", "Patient_5,"), ("--replay-patient-ids", ""),
                    ("--replay-patients", "54"),                                   # au-delà des 53 patients
                    ("--replay-patient-ids", "Patient_99"), ("--replay-patient-ids", "Patient_5", "Patient_99")]
        for args in returned:
            with self.subTest(args=args):
                self.assertEqual(self.cli(*args, "--speed", "1000"), EXIT_INVALID)
                self.assert_nothing_left()                                         # ni messages, ni manifeste, ni verrou
        rejected_by_parser = [("--replay-patients", "abc"), ("--replay-patients", "2.5"),
                              ("--replay-patients", "5", "--replay-patient-ids", "Patient_1"),
                              ("--replay-patient-ids",)]
        for args in rejected_by_parser:
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as cm:
                    self.cli(*args)
                self.assertEqual(cm.exception.code, EXIT_INVALID)
                self.assert_nothing_left()

    # -- T-SEL-05 : contrôles sur le jeu complet, avant la sélection (D111) ------------------------
    def test_integrity_checks_cover_unselected_patients(self):
        raw = support.NUMERICS_CSV.read_bytes()
        lines = raw.decode("ascii").splitlines(keepends=True)
        self.assertTrue(lines[-1].startswith("Patient_53,"))
        # (a) Ligne de Patient_53 mal formée, dérogation SHA-256 accordée : le contrôle de format échoue.
        corrupted = self.tmp / "corrupted" / "Numerics.csv"
        corrupted.parent.mkdir()
        fields = lines[-1].rstrip("\r\n").split(",")
        fields[2] = "abc"
        corrupted.write_bytes("".join(lines[:-1] + [",".join(fields) + "\n"]).encode("ascii"))
        # (b) Source modifiée (ligne valide ajoutée à Patient_53), sans dérogation : le SHA-256 échoue.
        extended = self.tmp / "extended" / "Numerics.csv"
        extended.parent.mkdir()
        extended.write_bytes(raw + b"Patient_53,481,94,95,19,100\n")
        # (c) Affectation de Patient_53 supprimée : la correspondance exacte échoue.
        reference = self.tmp / "reference"
        reference.mkdir()
        shutil.copyfile(support.REFERENCE_DIR / "devices.csv", reference / "devices.csv")
        assignments = (support.REFERENCE_DIR / "assignments.csv").read_text(encoding="utf-8").splitlines(keepends=True)
        (reference / "assignments.csv").write_text("".join(l for l in assignments if ",Patient_53," not in l),
                                                   encoding="utf-8", newline="")
        cases = {"format": ("--source", str(corrupted), "--allow-source-mismatch", "--replay-patient-ids", "Patient_1", "Patient_2"),
                 "sha256": ("--source", str(extended), "--replay-patients", "2"),
                 "affectations": ("--reference-dir", str(reference), "--replay-patients", "2")}
        for name, args in cases.items():
            with self.subTest(case=name):
                self.assertEqual(self.cli(*args, "--speed", "1000"), EXIT_INVALID)
                self.assert_nothing_left()
        self.assertEqual(sha256_file(support.NUMERICS_CSV), AUDITED_SOURCE_SHA256)  # original intact

    # -- T-SEL-09 : syntaxes de la liste, dont les formes PowerShell et bash (D109) ------------------
    def test_list_syntaxes_including_powershell_forms(self):
        forms = {"virgules": ["Patient_23,Patient_5"],
                 "espaces (et PowerShell « Patient_23, Patient_5 »)": ["Patient_23", "Patient_5"],
                 "bash « Patient_23, Patient_5 »": ["Patient_23,", "Patient_5"],
                 "un argument avec espace": ["Patient_23, Patient_5"]}
        for i, (name, values) in enumerate(forms.items()):
            with self.subTest(form=name):
                runs = self.tmp / f"runs_{i}"
                self.assertEqual(self.cli("--replay-patient-ids", *values, "--max-ticks", "2", "--speed", "1000",
                                          runs=runs), EXIT_OK)
                manifest, lines = read_run(runs)
                self.assertEqual(manifest["replay_selection"]["patient_ids"], ["Patient_5", "Patient_23"])
                self.assertEqual(manifest["replay_selection"]["requested"], ["Patient_23", "Patient_5"])
                self.assertEqual([env["payload"]["patient_id"] for env in lines],
                                 ["Patient_5", "Patient_23", "Patient_5", "Patient_23"])   # ordre numérique

    # -- T-SEL-10 : sélection, boucle et plafond ----------------------------------------------------
    def test_selection_with_loops_and_max_ticks(self):
        self.assertEqual(self.cli("--replay-patients", "5", "--loops", "2", "--max-ticks", "500", "--speed", "1000"),
                         EXIT_OK)
        manifest, lines = read_run(self.runs)
        self.assertEqual(len(lines), 2_500)
        self.assertEqual(manifest["expected_messages_per_device"], {f"MON-{n:03d}": 962 for n in range(1, 6)})
        self.assertEqual(manifest["incomplete_reasons"], ["max_ticks_limit"])
        self.assertEqual(manifest["replay_selection"]["count"], 5)

    # -- T-SEL-13 : MQTT avec faux client paho ------------------------------------------------------
    def test_selection_over_mqtt_with_a_fake_client(self):
        client = FakeClient(early_ack=True)
        with mock.patch("simulator.publisher._default_client_factory", lambda cid: client):
            code = self.cli("--output-mode", "mqtt", "--replay-patients", "2", "--max-ticks", "3", "--speed", "1000")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(len(client.published), 6)
        self.assertEqual({topic for topic, *_ in client.published},
                         {"smart-hospital-test/v2/devices/MON-001/vitals", "smart-hospital-test/v2/devices/MON-002/vitals"})
        manifests = list(self.runs.glob("*.json"))
        self.assertEqual(len(manifests), 1)
        manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
        self.assertEqual(manifest["replay_selection"]["device_ids"], ["MON-001", "MON-002"])
        self.assertEqual(manifest["stats"]["messages_published_per_device"], {"MON-001": 3, "MON-002": 3})
        self.assertIsNotNone(manifest["limits"])                                     # protection inchangée (D101)
        self.assertEqual(list(self.runs.glob("*.lock")), [])                          # verrou inchangé (D103)

    def test_help_describes_the_selection_options(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit):
            main(["--help"])
        text = " ".join(out.getvalue().split())
        for needle in ("--replay-patients", "--replay-patient-ids", "ordre numérique", "Patient_23,Patient_5"):
            self.assertIn(needle, text)


if __name__ == "__main__":
    unittest.main()
