"""Bout en bout en mode JSONL (aucun réseau) : python -m simulator via cli.main()."""
from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from collections import Counter
from pathlib import Path

import support
from simulator.cli import EXIT_INVALID, EXIT_OK, main
from simulator.config import AUDITED_SOURCE_SHA256
from simulator.source import sha256_file

VITAL_KEYS = ("hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct")


def read_run(runs_dir: Path) -> tuple[dict, list[dict]]:
    manifests = [p for p in runs_dir.glob("*.json")]
    assert len(manifests) == 1, manifests
    manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
    jsonl = runs_dir / f"{manifest['run_id']}.messages.jsonl"
    return manifest, [json.loads(line) for line in jsonl.read_bytes().splitlines()]


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class CliTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.runs = Path(self._tmp.name) / "runs"

    def tearDown(self):
        self._tmp.cleanup()

    def cli(self, *args: str) -> int:
        return main(["--runs-dir", str(self.runs), "--log-level", "ERROR", *args])

    def test_full_accelerated_run_25493_messages(self):
        self.assertEqual(self.cli("--speed", "1000"), EXIT_OK)
        manifest, lines = read_run(self.runs)
        validator = support.schema_validator()
        raw = support.NUMERICS_CSV.read_text(encoding="ascii").splitlines()

        self.assertEqual(len(lines), 25_493)
        self.assertEqual(manifest["status"], "completed")
        self.assertEqual(manifest["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})
        self.assertEqual(manifest["stats"]["messages_published"], 25_493)
        self.assertEqual(manifest["expected_messages_total"], 25_493)
        self.assertEqual(Counter(l["topic"].split("/")[0] for l in lines), {"smart-hospital-test": 25_493})
        nulls = Counter()
        for env in lines:
            msg = env["payload"]
            self.assertEqual(list(validator.iter_errors(msg)), [])
            self.assertEqual((env["qos"], env["retain"]), (1, False))
            self.assertEqual(env["topic"], f"smart-hospital-test/v2/devices/{msg['device_id']}/vitals")  # D92
            r_pid, r_time, *r_vitals = raw[msg["source"]["line"] - 1].split(",")
            self.assertEqual((msg["patient_id"], msg["source"]["time_s"]), (r_pid, int(r_time)))
            self.assertEqual([msg["vitals"][k] for k in VITAL_KEYS],
                             [None if v == "" else int(float(v)) for v in r_vitals])
            nulls.update(k for k in VITAL_KEYS if msg["vitals"][k] is None)
        self.assertEqual(nulls, {"hr_bpm": 4, "pulse_bpm": 128, "resp_rpm": 153, "spo2_pct": 128})
        self.assertEqual(sha256_file(support.NUMERICS_CSV), AUDITED_SOURCE_SHA256)

    def test_normal_speed_uses_production_topics(self):
        self.assertEqual(self.cli("--max-ticks", "2"), EXIT_OK)
        manifest, lines = read_run(self.runs)
        self.assertEqual(len(lines), 106)
        self.assertTrue(all(l["topic"].startswith("smart-hospital/v2/devices/") for l in lines))  # D92
        self.assertEqual((manifest["status"], manifest["incomplete_reasons"]), ("incomplete", ["max_ticks_limit"]))
        self.assertEqual(manifest["isolation"]["test_mode"], False)
        skew = manifest["stats"]["sent_minus_event_ms"]
        self.assertEqual(set(skew), {"min", "max", "negative_count", "warning_threshold_ms", "beyond_warning_count"})
        self.assertEqual(skew["warning_threshold_ms"], 250.0)
        self.assertLessEqual(skew["min"], skew["max"])
        self.assertLessEqual(skew["negative_count"], 106)

    def test_skew_warning_option_recorded_in_manifest(self):
        self.assertEqual(self.cli("--speed", "1000", "--max-ticks", "2", "--skew-warning-ms", "40"), EXIT_OK)
        manifest, _ = read_run(self.runs)
        self.assertEqual(manifest["stats"]["sent_minus_event_ms"]["warning_threshold_ms"], 40.0)

    def test_jsonl_manifest_has_null_mqtt_stats(self):
        self.assertEqual(self.cli("--speed", "1000", "--max-ticks", "1"), EXIT_OK)
        manifest, _ = read_run(self.runs)
        self.assertIsNone(manifest["stats"]["mqtt"])
        self.assertEqual(manifest["publisher"]["type"], "jsonl")

    def test_source_sha256_mismatch(self):
        alt = Path(self._tmp.name) / "alt"
        alt.mkdir()
        copy = alt / "Numerics.csv"
        shutil.copyfile(support.NUMERICS_CSV, copy)
        with copy.open("ab") as f:
            f.write(b"Patient_53,481,94,95,19,100\n")
        # Sans dérogation : refus, rien n'est produit.
        self.assertEqual(self.cli("--source", str(copy), "--speed", "1000", "--max-ticks", "1"), EXIT_INVALID)
        self.assertFalse(self.runs.exists() and any(self.runs.iterdir()))
        # Dérogation explicite : acceptée, tracée dans les logs et le manifeste.
        with self.assertLogs("simulator", level="WARNING") as logs:
            code = self.cli("--source", str(copy), "--speed", "1000", "--max-ticks", "1", "--allow-source-mismatch")
        self.assertEqual(code, EXIT_OK)
        self.assertTrue(any("allow-source-mismatch" in m for m in logs.output))
        manifest, _ = read_run(self.runs)
        self.assertEqual(manifest["source"]["sha256_matches_expected"], False)
        self.assertEqual(manifest["source"]["sha256_mismatch_accepted"], True)
        self.assertEqual(manifest["source"]["expected_sha256"], AUDITED_SOURCE_SHA256)
        self.assertEqual(manifest["expected_messages_per_device"]["MON-053"], 482)

    def test_invalid_inputs_publish_nothing(self):
        cases = [("--speed", "0"), ("--speed", "nan"), ("--max-ticks", "0"),
                 ("--skew-warning-ms", "0"), ("--skew-warning-ms", "-250"), ("--skew-warning-ms", "inf"),
                 ("--source", str(Path(self._tmp.name) / "absent" / "Numerics.csv")),
                 ("--reference-dir", str(Path(self._tmp.name) / "absent"))]
        for args in cases:
            with self.subTest(args=args):
                self.assertEqual(self.cli(*args), EXIT_INVALID)
                self.assertFalse(self.runs.exists() and any(self.runs.iterdir()))


if __name__ == "__main__":
    unittest.main()
