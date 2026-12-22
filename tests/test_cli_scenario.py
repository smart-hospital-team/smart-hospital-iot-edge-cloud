"""Option --scenario de la ligne de commande (J2.5.2-A, D161 à D166). Sorties JSONL, aucun réseau.

Matrice : modes Replay, Synthetic et Hybrid ; vitesse 1.0 et 10 ; sans ou avec scénario. Sans scénario, le
comportement historique est inchangé : racine de production à la vitesse 1.0, aucune clé « scenario », aucun
fichier de vérité terrain. Avec un scénario : racine de test à toute vitesse (D146), clé « scenario » et vérité
terrain finale. Refus avant toute publication : scénario invalide, boucle infinie (code 2, aucun fichier).
Les cas Replay et Hybrid exigent data/raw (non versionné) ; ils sont ignorés sans lui.
"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import support
from simulator.cli import EXIT_INVALID, EXIT_OK, main
from simulator.scenario import COUNTER_NAMES

EXAMPLE = support.PROJECT_ROOT / "scenarios" / "minimal.json"
MODES = {
    "replay": ["--mode", "replay", "--replay-patients", "2"],
    "synthetic": ["--mode", "synthetic", "--synthetic-patients", "2", "--synthetic-seed", "42"],
    "hybrid": ["--mode", "hybrid", "--replay-patients", "2", "--synthetic-patients", "2", "--synthetic-seed", "42"],
}


class CliScenarioTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)

    def cli(self, runs: Path, *args: str) -> int:
        return main(["--runs-dir", str(runs), "--log-level", "ERROR", "--max-ticks", "3", *args])

    def read(self, runs: Path):
        manifests = [p for p in runs.glob("*.json") if not p.name.endswith(".scenario.json")]
        self.assertEqual(len(manifests), 1, list(runs.iterdir()))
        manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
        lines = [json.loads(x) for x in (runs / f"{manifest['run_id']}.messages.jsonl").read_bytes().splitlines()]
        truth = runs / f"{manifest['run_id']}.scenario.json"
        return manifest, lines, truth

    def check_matrix(self, mode: str):
        for speed in ("1.0", "10"):
            for with_scenario in (False, True):
                with self.subTest(mode=mode, speed=speed, scenario=with_scenario):
                    runs = self.tmp / f"{mode}-{speed}-{with_scenario}"
                    extra = ["--scenario", str(EXAMPLE)] if with_scenario else []
                    self.assertEqual(self.cli(runs, *MODES[mode], "--speed", speed, *extra), EXIT_OK)
                    manifest, lines, truth = self.read(runs)
                    test_root = with_scenario or speed != "1.0"
                    root = "smart-hospital-test/" if test_root else "smart-hospital/"
                    self.assertTrue(lines)
                    self.assertTrue(all(line["topic"].startswith(root + "v2/devices/") for line in lines))
                    self.assertEqual(manifest["isolation"]["test_mode"], test_root)
                    self.assertEqual(all(line["payload"]["schema_version"] == "2.0.0" for line in lines), True)
                    if with_scenario:
                        self.assertEqual(manifest["scenario"]["id"], "minimal")
                        self.assertEqual(manifest["scenario"]["counters"], dict.fromkeys(COUNTER_NAMES, 0))
                        self.assertEqual(manifest["scenario"]["ground_truth"], truth.name)
                        document = json.loads(truth.read_text(encoding="utf-8"))
                        self.assertEqual((document["status"], document["run_id"], document["mode"], document["events"]),
                                         ("final", manifest["run_id"], mode, []))
                        self.assertEqual(document["run_status"], manifest["status"])
                        self.assertNotIn("scenario", json.dumps([line["payload"] for line in lines]))
                    else:
                        self.assertNotIn("scenario", manifest)
                        self.assertFalse(truth.exists())
                        self.assertEqual(sorted(p.suffix for p in runs.iterdir()), [".json", ".jsonl"])

    def test_synthetic_matrix(self):
        self.check_matrix("synthetic")

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_replay_matrix(self):
        self.check_matrix("replay")

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_hybrid_matrix(self):
        self.check_matrix("hybrid")

    def test_external_scenario_file(self):
        external = self.tmp / "externe.json"
        external.write_text(json.dumps({"scenario_format": 1, "id": "externe", "version": "0.1.0", "seed": 1,
                                        "injections": []}), encoding="utf-8")
        runs = self.tmp / "runs"
        self.assertEqual(self.cli(runs, *MODES["synthetic"], "--scenario", str(external)), EXIT_OK)
        manifest, _, truth = self.read(runs)
        self.assertEqual((manifest["scenario"]["id"], manifest["scenario"]["file"]), ("externe", "externe.json"))
        self.assertTrue(truth.exists())

    def test_invalid_scenario_publishes_nothing(self):
        cases = {"format inconnu": {"scenario_format": 2, "id": "x", "version": "1.0.0", "seed": 1, "injections": []},
                 "graine absente": {"scenario_format": 1, "id": "x", "version": "1.0.0", "injections": []},
                 "injection": {"scenario_format": 1, "id": "x", "version": "1.0.0", "seed": 1,
                               "injections": [{"id": "t1", "catalog_id": "T-01", "mechanism": "publisher",
                                               "target": {"device_ids": ["MON-501"]},
                                               "window": {"start_tick": 0, "duration_ticks": 1}}]}}
        for label, definition in cases.items():
            with self.subTest(label=label):
                path = self.tmp / f"{label}.json"
                path.write_text(json.dumps(definition), encoding="utf-8")
                runs = self.tmp / f"runs-{label}"
                self.assertEqual(self.cli(runs, *MODES["synthetic"], "--scenario", str(path)), EXIT_INVALID)
                self.assertFalse(runs.exists() and any(runs.iterdir()))
        runs = self.tmp / "runs-absent"
        self.assertEqual(self.cli(runs, *MODES["synthetic"], "--scenario", str(self.tmp / "absent.json")),
                         EXIT_INVALID)
        self.assertFalse(runs.exists() and any(runs.iterdir()))

    def test_infinite_run_with_scenario_refused(self):
        runs = self.tmp / "runs"
        code = main(["--runs-dir", str(runs), "--log-level", "ERROR", *MODES["synthetic"], "--output-mode", "mqtt",
                     "--loops", "infinite", "--scenario", str(EXAMPLE), "--broker-port", "1"])
        self.assertEqual(code, EXIT_INVALID)                 # refusé par la configuration, avant toute connexion
        self.assertFalse(runs.exists() and any(runs.iterdir()))

    def test_help_mentions_option(self):
        import contextlib
        import io
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit):
            main(["--help"])
        self.assertIn("--scenario", out.getvalue())


if __name__ == "__main__":
    unittest.main()
