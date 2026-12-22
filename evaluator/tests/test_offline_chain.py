"""Chaîne hors ligne réelle : simulateur (JSONL), instance de test de l'Edge (rejeu), évaluateur (J2.5.2-C).

Suite par défaut, sans réseau ni broker. Les six scénarios techniques (sc-technique.json), les neuf variantes
d'altération (dont S-08), des effets combinés, un run Replay et un run Hybrid sont évalués. Puis des sorties
copiées et modifiées vérifient que l'évaluateur détecte les écarts, et que les runs incomplets ou orphelins ne
sont jamais évalués comme complets.
"""
from __future__ import annotations

import base64
import hashlib
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from evaluator.tests import chain

OBS, NOBS, NDET = "observed", "not_observed", "not_detectable"


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class ChainTestCase(unittest.TestCase):
    """Un run réel par classe (setUpClass), puis des évaluations de copies."""

    SCENARIO = chain.REFERENCE_SCENARIOS / "sc-technique.json"
    OPTIONS = chain.SYNTHETIC_3
    NEEDS_REPLAY = False

    @classmethod
    def setUpClass(cls):
        if cls.NEEDS_REPLAY and not chain.NUMERICS.is_file():
            raise unittest.SkipTest("data/raw/bidmc/Numerics.csv absent : run Replay impossible")
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.sim = chain.simulate(cls.root / "runs", cls.SCENARIO, cls.OPTIONS)
        if cls.sim["exit"] != 0:
            raise AssertionError(cls.sim["stderr"])
        cls.edge_run = chain.edge_offline(cls.sim["messages"], cls.root / "edge")
        cls.hashes = {p: sha(p) for p in [cls.sim["ground_truth"], cls.sim["manifest"], cls.sim["messages"],
                                          *cls.edge_run.iterdir()]}
        cls.code, cls.report, cls.line = chain.evaluate(cls.sim["ground_truth"], cls.edge_run, cls.root / "eval.json")
        cls.counter = 0

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def events(self, report=None):
        return (report or self.report)["events"]

    def copy(self):
        type(self).counter += 1
        return chain.copy_run(self.sim, self.edge_run, self.root / f"copy{self.counter}")

    def evaluate(self, ground_truth, edge_run):
        type(self).counter += 1
        return chain.evaluate(ground_truth, edge_run, self.root / f"eval{self.counter}.json")


class TechnicalScenariosTest(ChainTestCase):
    """Les six scénarios techniques SC-T01 à SC-T04, SC-S01, SC-S02 (sc-technique.json, D143)."""

    def test_passed(self):
        self.assertEqual((self.code, self.report["verdict"], self.report["evaluation_status"]),
                         (0, "passed", "complete"))
        self.assertEqual(self.report["summary"]["by_verdict"], {OBS: 8, NOBS: 0, NDET: 0})
        self.assertEqual(self.report["summary"]["run_checks"],
                         {"coverage": OBS, "receptions_total": OBS, "publication_order": OBS,
                          "no_unexplained_detection": OBS})
        self.assertIn("verdict=passed", self.line)

    def test_each_case(self):
        by_injection = {}
        for e in self.events():
            by_injection.setdefault(e["injection_id"], []).append(e)
        self.assertEqual(sorted(by_injection), ["sc-s01-json-invalide", "sc-s02-schema", "sc-t01-doublon",
                                                "sc-t02-perte", "sc-t03-retard", "sc-t04-desordre"])
        reasons = {e["injection_id"]: c["evidence"][0]["reason"] for e in self.events() for c in e["checks"]
                   if c["check"] == "rejected_with_reason"}
        self.assertEqual(reasons, {"sc-s01-json-invalide": "invalid_json", "sc-s02-schema": "schema_validation_failed"})
        for e in self.events():
            self.assertEqual(e["verdict"], OBS)
            for c in e["checks"]:
                self.assertTrue(c["justification"])
                if c["verdict"] == OBS and c["kind"] == "detection":
                    self.assertTrue(c["evidence"], c)       # toute détection observée cite ses lignes

    def test_inputs_are_never_modified_and_evaluation_is_reproducible(self):
        code, again, _ = self.evaluate(self.sim["ground_truth"], self.edge_run)
        self.assertEqual(code, 0)

        def stable(report):
            return {k: v for k, v in report.items() if k not in ("generated_at", "performance")}
        self.assertEqual(stable(again), stable(self.report))
        self.assertEqual({p: sha(p) for p in self.hashes}, self.hashes)

    def test_existing_output_is_never_replaced(self):
        target = self.root / "eval.json"
        before = sha(target)
        code, _, _ = chain.evaluate(self.sim["ground_truth"], self.edge_run, target)
        self.assertEqual(code, 2)
        self.assertEqual(sha(target), before)

    # -- écarts détectés ----------------------------------------------------------------------------
    def test_lost_reception_is_detected(self):
        gt, edge = self.copy()
        chain.edit_lines(edge / "accepted.jsonl", lambda rs: [r for r in rs if not (r["device_id"] == "MON-503"
                                                                                     and r["sequence"] == 300)])
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual((code, report["verdict"]), (1, "failed"))
        checks = report["summary"]["run_checks"]
        self.assertEqual((checks["coverage"], checks["receptions_total"]), (NOBS, NOBS))
        coverage = next(c for c in report["run_checks"] if c["check"] == "coverage")
        self.assertEqual(coverage["observed"]["MON-503"]["missing"], [300])

    def test_missing_duplicate_is_detected(self):
        gt, edge = self.copy()
        chain.edit_lines(edge / "duplicates.jsonl", lambda rs: rs[1:])
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual(code, 1)
        t01 = [e for e in report["events"] if e["catalog_id"] == "T-01"]
        self.assertEqual([e["verdict"] for e in t01], [NOBS, OBS])

    def test_wrong_rejection_reason_is_detected(self):
        gt, edge = self.copy()

        def change(rs):
            for r in rs:
                if r["rejection"]["reason"] == "invalid_json":
                    r["rejection"]["reason"] = "invalid_encoding"
            return rs
        chain.edit_lines(edge / "rejected.jsonl", change)
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual(code, 1)
        s01 = next(e for e in report["events"] if e["catalog_id"] == "S-01")
        self.assertEqual(s01["verdict"], NOBS)

    def test_missing_gap_is_detected(self):
        gt, edge = self.copy()
        drop = next(e for e in self.events() if e["catalog_id"] == "T-02")

        def change(rs):
            for r in rs:
                if r["device_id"] == drop["device_id"] and r.get("gap") and r["gap"]["first"] == drop["sequence"]:
                    r["gap"], r["events"] = None, []
            return rs
        chain.edit_lines(edge / "accepted.jsonl", change)
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual(code, 1)
        first = next(e for e in report["events"] if e["index"] == drop["index"])
        self.assertEqual(first["verdict"], NOBS)

    def test_missing_order_events_are_detected(self):
        gt, edge = self.copy()
        delay = next(e for e in self.events() if e["catalog_id"] == "T-03")

        def change(rs):
            for r in rs:
                if r["device_id"] == delay["device_id"] and r["sequence"] == delay["sequence"]:
                    r["events"] = []
            return rs
        chain.edit_lines(edge / "accepted.jsonl", change)
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual(code, 1)
        self.assertEqual(next(e for e in report["events"] if e["index"] == delay["index"])["verdict"], NOBS)

    def test_unexplained_duplicate_is_a_false_positive(self):
        gt, edge = self.copy()
        accepted = chain.json_lines(edge / "accepted.jsonl")
        extra = dict(accepted[100], status="duplicate", duplicate_check="identical_bytes", differing_fields=[],
                     reception_seq=10_000)
        for key in ("events", "gap", "gap_closed"):
            extra.pop(key)
        chain.edit_lines(edge / "duplicates.jsonl", lambda rs: rs + [extra])
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual(code, 1)
        self.assertEqual(report["summary"]["run_checks"]["no_unexplained_detection"], NOBS)
        # Le même doublon, marqué renvoi MQTT (drapeau DUP), est un renvoi naturel (NC-06), et non un écart.
        gt2, edge2 = self.copy()
        extra["mqtt"] = dict(extra["mqtt"], dup=True)
        chain.edit_lines(edge2 / "duplicates.jsonl", lambda rs: rs + [extra])
        code, report, _ = self.evaluate(gt2, edge2)
        self.assertEqual((code, report["verdict"]), (0, "passed"))
        self.assertEqual(report["information"]["natural_redeliveries"], 1)

    # -- runs jamais évalués comme complets ---------------------------------------------------------
    def test_truncated_edge_output_is_partial(self):
        gt, edge = self.copy()
        with open(edge / "accepted.jsonl", "ab") as f:
            f.write(b'{"record_version":1,"status":"acc')
        code, report, _ = self.evaluate(gt, edge)
        self.assertEqual((code, report["verdict"], report["evaluation_status"]), (3, "inconclusive", "partial"))

    def test_blocking_preconditions(self):
        cases = {
            "ground_truth_final": lambda gt, m, e: chain.edit_json(gt, lambda d: d.update(status="running")),
            "ground_truth_invariant": lambda gt, m, e: chain.edit_json(
                gt, lambda d: d["invariant"].update(satisfied=False)),
            "ground_truth_counters": lambda gt, m, e: chain.edit_json(
                gt, lambda d: d["counters"].update(dropped=d["counters"]["dropped"] + 1)),
            "simulator_run_finished": lambda gt, m, e: chain.edit_json(m, lambda d: d.update(status="running")),
            "simulator_manifest": lambda gt, m, e: chain.edit_json(
                m, lambda d: d["scenario"].update(sha256="0" * 64)),
            "edge_test_instance": lambda gt, m, e: chain.edit_json(
                e / "manifest.json", lambda d: d["config"].update(instance="production")),
        }
        for check, change in cases.items():
            with self.subTest(check=check):
                gt, edge = self.copy()
                change(gt, gt.parent / self.sim["manifest"].name, edge)
                code, report, line = self.evaluate(gt, edge)
                self.assertEqual((code, report["verdict"], report["events"]), (2, "not_evaluable", []))
                failed = [p["check"] for p in report["preconditions"] if not p["ok"]]
                self.assertIn(check, failed)
                self.assertIn("verdict=not_evaluable", line)


class AlterVariantsTest(ChainTestCase):
    """Les neuf variantes d'altération du catalogue, dont S-08 (D170)."""

    SCENARIO = chain.SCENARIOS / "c-variants.json"
    OPTIONS = ["--mode", "synthetic", "--synthetic-patients", "1", "--synthetic-seed", "42"]

    def test_each_variant_is_rejected_with_its_reason(self):
        self.assertEqual((self.code, self.report["verdict"]), (0, "passed"))
        reasons = {(e["catalog_id"], e["variant"]): next(c["evidence"][0]["reason"] for c in e["checks"]
                                                        if c["check"] == "rejected_with_reason")
                   for e in self.events()}
        self.assertEqual(reasons, {
            ("S-01", "truncate"): "invalid_json", ("S-01", "invalid_utf8"): "invalid_encoding",
            ("S-02", "remove_field"): "schema_validation_failed", ("S-03", "add_field"): "schema_validation_failed",
            ("S-04", "wrong_type"): "schema_validation_failed", ("S-05", "malformed_field"): "schema_validation_failed",
            ("S-06", "unsupported_version"): "unsupported_schema_version",
            ("S-07", "source_mismatch"): "schema_validation_failed",
            ("S-08", "device_mismatch"): "topic_device_mismatch"})
        self.assertEqual({e["verdict"] for e in self.events()}, {OBS})


class CombinedEffectsTest(ChainTestCase):
    """Effets combinés sur un même appareil, et cas non détectables par construction."""

    SCENARIO = chain.SCENARIOS / "c-combined.json"

    def verdicts(self, injection_id):
        return [e["verdict"] for e in self.events() if e["injection_id"] == injection_id]

    def check(self, injection_id, name):
        event = next(e for e in self.events() if e["injection_id"] == injection_id)
        return next(c for c in event["checks"] if c["check"] == name)

    def test_passed_with_justified_not_detectable(self):
        self.assertEqual((self.code, self.report["verdict"]), (0, "passed"))
        self.assertEqual(self.verdicts("c-delay1-503"), [NDET])
        self.assertIn("sans dépassement", self.check("c-delay1-503", "accepted_without_order_event")["justification"])
        self.assertEqual(self.verdicts("c-drop-final-503"), [NDET])
        self.assertIn("§ 12.3", self.check("c-drop-final-503", "sequence_gap_at_next_message")["justification"])
        # Avant-dernier message altéré : rejet observé, trou non détectable (le dernier message est perdu).
        self.assertEqual(self.verdicts("c-alter-final-503"), [OBS])
        self.assertEqual(self.check("c-alter-final-503", "sequence_gap_at_next_message")["verdict"], NDET)

    def test_combined_effects_are_read_from_the_outputs(self):
        # Perte de la séquence 10 puis retard de la 11 : un seul trou [10, 11], ouvert par la séquence 12.
        drop_gap = self.check("c-drop-501", "sequence_gap_at_next_message")["evidence"][0]
        overtaking = self.check("c-delay-501", "overtaking_gap")["evidence"][0]
        self.assertEqual((drop_gap["gap"], overtaking["gap"]), ([10, 11], [10, 11]))
        self.assertEqual(drop_gap["reception_seq"], overtaking["reception_seq"])
        # Altération de la 20 puis désordre de la 21 : trou [20, 21] au message 22.
        self.assertEqual(self.check("c-reorder-502", "overtaking_gap")["evidence"][0]["gap"], [20, 21])
        self.assertEqual(self.check("c-trunc-502", "sequence_gap_at_next_message")["evidence"][0]["gap"], [20, 21])
        for injection in ("c-delay-501", "c-reorder-501", "c-reorder-502"):
            self.assertEqual(self.verdicts(injection), [OBS])
        probabilistic = self.verdicts("c-prob-503")
        self.assertTrue(probabilistic and set(probabilistic) == {OBS}, probabilistic)


class ReplayTest(ChainTestCase):
    """Injections techniques sur des appareils Replay (MON-001 à MON-003)."""

    SCENARIO = chain.SCENARIOS / "c-replay.json"
    OPTIONS = ["--mode", "replay", "--replay-patients", "3"]
    NEEDS_REPLAY = True

    def test_passed(self):
        self.assertEqual((self.code, self.report["verdict"]), (0, "passed"))
        final = [e for e in self.events() if e["sequence"] == 480]
        self.assertEqual([(e["catalog_id"], e["verdict"]) for e in final], [("T-02", NDET)])
        self.assertEqual(self.report["inputs"]["ground_truth"]["mode"], "replay")


class HybridTest(ChainTestCase):
    """Les six scénarios techniques sur les appareils Synthetic d'un run Hybrid."""

    OPTIONS = ["--mode", "hybrid", "--replay-patients", "3", "--synthetic-patients", "3", "--synthetic-seed", "42"]
    NEEDS_REPLAY = True

    def test_passed(self):
        self.assertEqual((self.code, self.report["verdict"]), (0, "passed"))
        self.assertEqual(self.report["summary"]["by_verdict"], {OBS: 8, NOBS: 0, NDET: 0})
        coverage = next(c for c in self.report["run_checks"] if c["check"] == "coverage")
        self.assertEqual(coverage["observed"]["devices"], 6)


def edit_vitals(record: dict, change) -> None:
    """Modifie les mesures de la charge utile d'une ligne acceptée (copie de test seulement)."""
    message = json.loads(base64.b64decode(record["payload_b64"]))
    change(message["vitals"])
    record["payload_b64"] = base64.b64encode(json.dumps(message, separators=(",", ":")).encode()).decode()


class DataScenariosTest(ChainTestCase):
    """J2.5.2-D (D174, D175) : les trois scénarios de données du périmètre initial (sc-donnees.json)."""

    SCENARIO = chain.REFERENCE_SCENARIOS / "sc-donnees.json"

    def test_passed_and_never_detected_by_the_edge(self):
        self.assertEqual((self.code, self.report["verdict"], self.report["evaluation_status"]),
                         (0, "passed", "complete"))
        self.assertEqual(self.report["evaluator_version"], "0.2.0")
        self.assertEqual(self.report["summary"]["by_verdict"], {OBS: 0, NOBS: 0, NDET: 41})
        self.assertEqual(self.report["summary"]["data_events"], {"count": 41, "in_stream": {OBS: 41}})
        self.assertEqual({e["catalog_id"] for e in self.events()}, {"Q-01", "Q-03", "Q-04"})
        for e in self.events():
            self.assertEqual(e["layers"], {"injected": True, "in_stream": OBS, "edge": NDET, "silver": "to_qualify"})
            values, edge = e["checks"]
            self.assertEqual((values["check"], values["verdict"], edge["check"], edge["verdict"]),
                             ("injected_values_received", OBS, "edge_detection", NDET))
            self.assertIn("D149", edge["justification"])
            self.assertEqual(values["evidence"][0]["status"], "accepted")
        self.assertEqual(self.report["summary"]["run_checks"],
                         {"coverage": OBS, "receptions_total": OBS, "publication_order": OBS,
                          "no_unexplained_detection": OBS})

    def test_wrong_value_and_leak_are_detected(self):
        null_event = next(e for e in self.events() if e["catalog_id"] == "Q-01")
        cases = {
            "valeur injectée absente": lambda v: v.update(spo2_pct=97),
            "fuite sur un signal non visé": lambda v: v.update(resp_rpm=v["resp_rpm"] + 1),
        }
        for label, change in cases.items():
            with self.subTest(label=label):
                gt, edge = self.copy()

                def modify(rs):
                    for r in rs:
                        if (r["device_id"], r["sequence"]) == (null_event["device_id"], null_event["sequence"]):
                            edit_vitals(r, change)
                    return rs
                chain.edit_lines(edge / "accepted.jsonl", modify)
                code, report, _ = self.evaluate(gt, edge)
                self.assertEqual((code, report["verdict"]), (1, "failed"))
                event = next(e for e in report["events"] if e["index"] == null_event["index"])
                self.assertEqual((event["verdict"], event["layers"]["in_stream"]), (NOBS, NOBS))

    def test_data_preconditions(self):
        cases = {
            "ground_truth_counters": lambda d: d["counters"].update(data_injected=d["counters"]["data_injected"] + 1),
            "data_on_synthetic_only": lambda d: d["devices"].update(synthetic=["MON-502", "MON-503"]),
        }
        for check, change in cases.items():
            with self.subTest(check=check):
                gt, edge = self.copy()
                chain.edit_json(gt, change)
                code, report, _ = self.evaluate(gt, edge)
                self.assertEqual((code, report["verdict"]), (2, "not_evaluable"))
                self.assertIn(check, [p["check"] for p in report["preconditions"] if not p["ok"]])


class DataCombinedTest(ChainTestCase):
    """Anomalies de données combinées à des anomalies techniques sur les mêmes messages (D166)."""

    SCENARIO = chain.SCENARIOS / "c-data-combined.json"

    def event(self, injection_id, sequence=None):
        return next(e for e in self.events() if e["injection_id"] == injection_id
                    and (sequence is None or e["sequence"] == sequence))

    def test_passed_with_combined_effects_read_from_the_outputs(self):
        self.assertEqual((self.code, self.report["verdict"]), (0, "passed"))
        self.assertEqual(self.report["summary"]["data_events"],
                         {"count": 42, "in_stream": {OBS: 40, "not_observable": 2}})
        lost = self.event("d-null-501", 12)                      # même message que t-drop-501
        self.assertEqual((lost["verdict"], lost["layers"]["in_stream"]), (NDET, "not_observable"))
        self.assertIn("perdu", lost["checks"][0]["justification"])
        altered = self.event("d-jump-502", 21)                    # même message que t-alter-502
        self.assertEqual(altered["layers"]["in_stream"], "not_observable")
        self.assertIn("altéré", altered["checks"][0]["justification"])
        for injection, sequence in (("d-null-501", 13), ("d-freeze-503", 33), ("d-freeze-spo2-503", 105)):
            self.assertEqual(self.event(injection, sequence)["layers"]["in_stream"], OBS)   # doublon, retard, désordre
        for injection in ("t-drop-501", "t-dup-501", "t-alter-502", "t-delay-503", "t-reorder-503"):
            self.assertEqual(self.event(injection)["verdict"], OBS)
        bounded = self.event("d-jump-502", 20)["checks"][0]["observed"]["received"]
        self.assertEqual(bounded, {"spo2": 100})                   # saut borné au domaine du générateur
        self.assertEqual(self.event("d-down-501")["checks"][0]["observed"]["received"], {"resp": 0})
        same_message = [e for e in self.events() if e.get("mechanism") == "data"
                        and e["device_id"] == "MON-502" and e["sequence"] == 480]
        self.assertEqual(sorted(e["injection_id"] for e in same_message), ["d-jump-end-502", "d-null-end-502"])


class DataHybridTest(ChainTestCase):
    """Anomalies de données sur les appareils Synthetic d'un run Hybrid ; les appareils Replay ne sont jamais visés."""

    SCENARIO = chain.REFERENCE_SCENARIOS / "sc-donnees.json"
    OPTIONS = ["--mode", "hybrid", "--replay-patients", "3", "--synthetic-patients", "3", "--synthetic-seed", "42"]
    NEEDS_REPLAY = True

    def test_passed(self):
        self.assertEqual((self.code, self.report["verdict"]), (0, "passed"))
        self.assertEqual({e["device_id"] for e in self.events()}, {"MON-501", "MON-502", "MON-503"})
        self.assertEqual(self.report["summary"]["data_events"]["in_stream"], {OBS: 41})


class IncompleteRunsTest(unittest.TestCase):
    """Runs réels incomplets : jamais évalués comme complets."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_max_ticks_run_is_partial(self):
        sim = chain.simulate(self.root / "runs", chain.REFERENCE_SCENARIOS / "sc-technique.json", chain.SYNTHETIC_3,
                             extra=["--max-ticks", "40"])
        self.assertEqual(sim["exit"], 0)
        edge = chain.edge_offline(sim["messages"], self.root / "edge")
        code, report, _ = chain.evaluate(sim["ground_truth"], edge, self.root / "eval.json")
        self.assertEqual((code, report["verdict"], report["evaluation_status"]), (3, "inconclusive", "partial"))
        failed = [p["check"] for p in report["preconditions"] if not p["ok"]]
        self.assertEqual(failed, ["simulator_run_complete"])
        self.assertEqual(report["summary"]["by_verdict"][OBS], 8)     # évalué, mais jamais déclaré complet

    def test_killed_run_is_not_evaluable(self):
        """Arrêt brutal réel (SIGKILL sous POSIX, TerminateProcess sous Windows) : vérité terrain « running »."""
        runs = self.root / "runs"
        proc = subprocess.Popen([sys.executable, "-m", "simulator", *chain.SYNTHETIC_3, "--output-mode", "jsonl",
                                 "--speed", "20", "--runs-dir", str(runs), "--scenario",
                                 str(chain.REFERENCE_SCENARIOS / "sc-technique.json"), "--log-level", "ERROR"],
                                cwd=chain.PROJECT_ROOT, env=chain.ENV, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not list(runs.glob("*.scenario.json")):
            time.sleep(0.05)
        time.sleep(1.5)                                 # quelques ticks publiés, dont des injections
        proc.kill()
        proc.wait(30)
        (gt,) = runs.glob("*.scenario.json")
        run_id = gt.name.removesuffix(".scenario.json")
        self.assertTrue((runs / f"{run_id}.lock").exists())            # orphelin (D103)
        edge = chain.edge_offline(runs / f"{run_id}.messages.jsonl", self.root / "edge")
        code, report, _ = chain.evaluate(gt, edge, self.root / "eval.json")
        self.assertEqual((code, report["verdict"]), (2, "not_evaluable"))
        failed = [p["check"] for p in report["preconditions"] if not p["ok"]]
        self.assertIn("ground_truth_final", failed)
        self.assertIn("simulator_run_finished", failed)


if __name__ == "__main__":
    unittest.main()
