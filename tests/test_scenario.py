"""Scenario Engine (J2.5.2-A, D161 à D166 ; adapté en J2.5.2-B, D167) : définition, validation, règles de
composition, dérivation SHA-256, compteurs, vérité terrain, et intégration à ReplayRunner. Un scénario SANS
injection laisse les messages identiques à ceux d'un run sans scénario : seule la racine du topic change (D146).
Les injections techniques sont testées dans test_scenario_injections.py. Aucun réseau, aucun data/raw pour les
tests Synthetic.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import support
from simulator.config import ConfigError, SimulatorConfig
from simulator.contract import parse_utc_ms
from simulator.manifest import STATUS_COMPLETED
from simulator.replay import ReplayRunner
from simulator.scenario import (CATALOG, COUNTER_NAMES, DERIVATION_NAMESPACE, GROUND_TRUTH_FINAL,
                                GROUND_TRUTH_RUNNING, InjectionSpec, Scenario, ScenarioCounters, ScenarioError,
                                check_run_compatibility, derivation_key, derive_u64, derive_unit,
                                ground_truth_document, ground_truth_path, load_scenario, manifest_block,
                                parse_scenario, static_data_expectation, validate_injections, write_ground_truth)
from simulator.synthetic import SEED_MAX, SyntheticGenerator

EXAMPLE = support.PROJECT_ROOT / "scenarios" / "minimal.json"
RUN_ID = "00000000-0000-4000-8000-000000000000"
VALID = {"scenario_format": 1, "id": "essai", "version": "1.0.0", "seed": 7, "injections": []}


def raw(**changes) -> bytes:
    d = dict(VALID)
    for key, value in changes.items():
        if value is ...:
            d.pop(key)
        else:
            d[key] = value
    return json.dumps(d).encode("utf-8")


def publisher_injection(**changes) -> dict:
    # J2.5.2-B (D167) : une injection technique déclare son action et sa sélection.
    d = {"id": "t1", "catalog_id": "T-01", "mechanism": "publisher", "action": "duplicate",
         "target": {"device_ids": ["MON-001"]}, "window": {"start_tick": 10, "duration_ticks": 5},
         "selection": {"mode": "all"}, "params": {"copies": 1}}
    d.update(changes)
    return d


def data_injection(**changes) -> dict:
    # J2.5.2-D (D174) : une injection de données déclare son action, imposée par le catalogue (Q-01 : set_null).
    d = {"id": "d1", "catalog_id": "Q-01", "mechanism": "data", "action": "set_null",
         "target": {"device_ids": ["MON-501"], "signals": ["pulse", "spo2"]},
         "window": {"start_tick": 10, "duration_ticks": 5}}
    d.update(changes)
    return d


class DefinitionTest(unittest.TestCase):
    def test_reference_example_is_valid(self):
        s = load_scenario(EXAMPLE)
        self.assertEqual((s.id, s.version, s.scenario_format, s.seed, s.injections, s.file),
                         ("minimal", "1.0.0", 1, 20261221, (), "minimal.json"))
        self.assertEqual(s.sha256, hashlib.sha256(EXAMPLE.read_bytes()).hexdigest())
        self.assertTrue(s.description)

    def test_external_file_is_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "externe.json"
            path.write_bytes(raw(id="externe", description="hors du dépôt"))
            self.assertEqual(load_scenario(path).file, "externe.json")

    def test_unknown_or_missing_format_refused(self):
        for value in (2, 0, "1", True, 1.0, None):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ScenarioError, "scenario_format"):
                    parse_scenario(raw(scenario_format=value))
        with self.assertRaisesRegex(ScenarioError, "scenario_format absent"):
            parse_scenario(raw(scenario_format=...))

    def test_seed_must_be_explicit(self):
        with self.assertRaisesRegex(ScenarioError, "seed"):
            parse_scenario(raw(seed=...))
        for value in (None, True, -1, SEED_MAX + 1, 1.5, "7"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ScenarioError, "seed"):
                    parse_scenario(raw(seed=value))
        self.assertEqual(parse_scenario(raw(seed=SEED_MAX)).seed, SEED_MAX)
        self.assertEqual(parse_scenario(raw(seed=0)).seed, 0)

    def test_required_fields_and_types(self):
        for key in ("id", "version", "injections"):
            with self.subTest(missing=key):
                with self.assertRaisesRegex(ScenarioError, f"absent.*{key}"):
                    parse_scenario(raw(**{key: ...}))
        cases = {"id": ["", "Majuscule", "a/b", "-x", "x" * 65, 3], "version": ["1.0", "v1.0.0", "01.0.0", 1],
                 "description": [3, ["x"]], "injections": [{}, "[]", None]}
        for key, values in cases.items():
            for value in values:
                with self.subTest(key=key, value=value):
                    with self.assertRaises(ScenarioError):
                        parse_scenario(raw(**{key: value}))

    def test_unknown_fields_refused(self):
        with self.assertRaisesRegex(ScenarioError, "inconnu.*enabled"):
            parse_scenario(raw(enabled=True))

    def test_malformed_json_refused(self):
        cases = {"non JSON": b"{scenario", "tableau": b"[]", "NaN": b'{"seed": NaN}', "non UTF-8": b"\xff\xfe",
                 "clé répétée": b'{"scenario_format":1,"scenario_format":1}', "vide": b""}
        for label, data in cases.items():
            with self.subTest(label=label):
                with self.assertRaises(ScenarioError):
                    parse_scenario(data)
        with self.assertRaisesRegex(ScenarioError, "trop grande"):
            parse_scenario(b" " * 1_048_577)

    def test_missing_file(self):
        with self.assertRaisesRegex(ScenarioError, "introuvable"):
            load_scenario(Path("scenarios/inexistant.json"))

    def test_data_injections_of_the_initial_perimeter_are_accepted(self):
        # J2.5.2-B (D167) : injections techniques acceptées. J2.5.2-D (D174) : les données du périmètre initial
        # (Q-01, Q-03, Q-04 ; D143) aussi ; les autres identifiants Q et P restent refusés.
        self.assertEqual(len(parse_scenario(raw(injections=[publisher_injection()])).injections), 1)
        accepted = parse_scenario(raw(injections=[
            data_injection(),
            data_injection(id="d2", catalog_id="Q-03", action="freeze", target={"device_ids": ["MON-502"],
                                                                                 "signals": ["resp"]}),
            data_injection(id="d3", catalog_id="Q-04", action="jump", params={"delta": 25},
                           target={"device_ids": ["MON-503"], "signals": ["hr"]})]))
        self.assertEqual([(s.catalog_id, s.action, s.params) for s in accepted.injections],
                         [("Q-01", "set_null", {}), ("Q-03", "freeze", {}), ("Q-04", "jump", {"delta": 25})])
        for catalog_id in ("Q-02", "Q-05", "Q-06", "P-01", "P-02", "P-03", "P-04"):
            with self.subTest(catalog_id=catalog_id):
                with self.assertRaisesRegex(ScenarioError, "hors du périmètre initial"):
                    parse_scenario(raw(injections=[data_injection(catalog_id=catalog_id)]))
        with self.assertRaisesRegex(ScenarioError, "catalogue"):           # validation d'abord
            parse_scenario(raw(injections=[publisher_injection(catalog_id="X-99")]))


class InjectionRulesTest(unittest.TestCase):
    def test_valid_entries(self):
        specs = validate_injections([publisher_injection(), data_injection()])
        self.assertEqual([(s.id, s.mechanism, s.device_ids, s.signals, s.start_tick, s.end_tick) for s in specs],
                         [("t1", "publisher", ("MON-001",), (), 10, 15),
                          ("d1", "data", ("MON-501",), ("pulse", "spo2"), 10, 15)])
        self.assertEqual(specs[1].to_dict(), dict(data_injection(), params={}, expected=static_data_expectation()))
        self.assertEqual(specs[0].to_dict(), dict(publisher_injection(),
                                                  expected={"edge_status": "accepted", "copies_status": "duplicate"}))

    def test_catalog_identifiers(self):
        # D143 : 37 identifiants stables ; D170 (J2.5.2-B) : S-08 ajouté, aucun identifiant retiré ni renommé.
        self.assertEqual(len(CATALOG), 38)
        self.assertEqual(len(set(CATALOG)), 38)
        self.assertEqual({c[0] for c in CATALOG}, set("STHQPE"))
        self.assertEqual([c for c in CATALOG if c.startswith("S-")], [f"S-{i:02d}" for i in range(1, 9)])

    def test_entry_errors(self):
        cases = {
            "catalogue inconnu": publisher_injection(catalog_id="T-08"),
            "cas extrême": publisher_injection(catalog_id="E-01"),
            "mécanisme inconnu": publisher_injection(mechanism="broker"),
            "famille T en data": publisher_injection(mechanism="data", target={"device_ids": ["MON-001"],
                                                                                 "signals": ["hr"]}),
            "famille Q en publisher": data_injection(mechanism="publisher", target={"device_ids": ["MON-501"]}),
            "signaux en publisher": publisher_injection(target={"device_ids": ["MON-001"], "signals": ["hr"]}),
            "signaux absents en data": data_injection(target={"device_ids": ["MON-501"]}),
            "signal inconnu": data_injection(target={"device_ids": ["MON-501"], "signals": ["bp"]}),
            "appareil mal formé": publisher_injection(target={"device_ids": ["MON-1"]}),
            "aucun appareil": publisher_injection(target={"device_ids": []}),
            "appareil en double": publisher_injection(target={"device_ids": ["MON-001", "MON-001"]}),
            "tick négatif": publisher_injection(window={"start_tick": -1, "duration_ticks": 1}),
            "durée nulle": publisher_injection(window={"start_tick": 0, "duration_ticks": 0}),
            "champ inconnu": publisher_injection(extra=1),
            "identifiant invalide": publisher_injection(id="T 1"),
        }
        for label, entry in cases.items():
            with self.subTest(label=label):
                with self.assertRaises(ScenarioError):
                    validate_injections([entry])

    def test_one_technical_action_per_message(self):
        with self.assertRaisesRegex(ScenarioError, "une seule action technique"):
            validate_injections([publisher_injection(),
                                 publisher_injection(id="t2", catalog_id="T-02", action="drop", params={},
                                                     window={"start_tick": 14, "duration_ticks": 3})])
        validate_injections([publisher_injection(),                              # ticks disjoints : permis
                             publisher_injection(id="t2", window={"start_tick": 15, "duration_ticks": 3})])
        validate_injections([publisher_injection(),                              # autre appareil : simultané
                             publisher_injection(id="t2", target={"device_ids": ["MON-002"]})])

    def test_data_overlap_on_same_signal_refused(self):
        with self.assertRaisesRegex(ScenarioError, "spo2"):
            validate_injections([data_injection(),
                                 data_injection(id="d2", catalog_id="Q-03", action="freeze",
                                                target={"device_ids": ["MON-501"], "signals": ["spo2"]})])
        validate_injections([data_injection(),                                   # autre signal : permis
                             data_injection(id="d2", target={"device_ids": ["MON-501"], "signals": ["hr"]})])
        validate_injections([data_injection(),                                   # donnée + technique : permis
                             publisher_injection(target={"device_ids": ["MON-501"]})])

    def test_duplicate_injection_ids_refused(self):
        with self.assertRaisesRegex(ScenarioError, "en double"):
            validate_injections([publisher_injection(), publisher_injection(target={"device_ids": ["MON-002"]})])

    def test_run_compatibility(self):
        def scenario(*entries):
            return Scenario("s", "1.0.0", 1, validate_injections(list(entries)), "0" * 64, "s.json")
        replay, synthetic = ["MON-001", "MON-002"], ["MON-501"]
        check_run_compatibility(scenario(publisher_injection(), data_injection()), mode="hybrid",
                                replay_device_ids=replay, synthetic_device_ids=synthetic)
        with self.assertRaisesRegex(ScenarioError, "réservées au Synthetic"):
            check_run_compatibility(scenario(data_injection(target={"device_ids": ["MON-001"], "signals": ["hr"]})),
                                    mode="hybrid", replay_device_ids=replay, synthetic_device_ids=synthetic)
        with self.assertRaisesRegex(ScenarioError, "absent"):
            check_run_compatibility(scenario(publisher_injection(target={"device_ids": ["MON-777"]})),
                                    mode="replay", replay_device_ids=replay, synthetic_device_ids=[])
        check_run_compatibility(load_scenario(EXAMPLE), mode="replay", replay_device_ids=replay,
                                synthetic_device_ids=[])


class DerivationTest(unittest.TestCase):
    ARGS = ("minimal", "inj-a", 20261221, "MON-001", 5)

    def test_key_format(self):
        self.assertEqual(derivation_key(*self.ARGS),
                         f"{DERIVATION_NAMESPACE}/1/minimal/inj-a/20261221/MON-001/5")

    def test_frozen_values(self):
        # Valeurs figées : toute modification du schéma de dérivation casse ce test (reproductibilité).
        key = derivation_key(*self.ARGS).encode("ascii")
        expected = int.from_bytes(hashlib.sha256(key).digest()[:8], "big")
        self.assertEqual(derive_u64(*self.ARGS), expected)
        self.assertEqual(derive_unit(*self.ARGS), (expected >> 11) / 2 ** 53)

    def test_deterministic_across_processes(self):
        code = ("import sys; sys.path.insert(0, r'%s'); from simulator.scenario import derive_u64; "
                "print(derive_u64('minimal', 'inj-a', 20261221, 'MON-001', 5))" % support.PROJECT_ROOT)
        outputs = {subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True,
                                  env=dict(os.environ, PYTHONHASHSEED=seed)).stdout.strip() for seed in ("1", "2")}
        self.assertEqual(outputs, {str(derive_u64(*self.ARGS))})

    def test_independent_per_message_device_injection_seed(self):
        base = derive_u64(*self.ARGS)
        variants = [("minimal", "inj-a", 20261221, "MON-001", 6), ("minimal", "inj-a", 20261221, "MON-002", 5),
                    ("minimal", "inj-b", 20261221, "MON-001", 5), ("minimal", "inj-a", 20261222, "MON-001", 5),
                    ("autre", "inj-a", 20261221, "MON-001", 5)]
        values = [derive_u64(*v) for v in variants]
        self.assertNotIn(base, values)
        self.assertEqual(len(set(values)), len(values))
        units = [derive_unit("minimal", "inj-a", 20261221, "MON-001", s) for s in range(2000)]
        self.assertTrue(all(0.0 <= u < 1.0 for u in units))
        self.assertGreater(len(set(units)), 1990)
        self.assertAlmostEqual(sum(units) / len(units), 0.5, delta=0.05)

    def test_invalid_components_refused(self):
        for args in (("a/b", "i", 1, "MON-001", 0), ("s", "i", -1, "MON-001", 0), ("s", "i", 1, "MON-1", 0),
                     ("s", "i", 1, "MON-001", -1), ("s", "i", True, "MON-001", 0)):
            with self.subTest(args=args):
                with self.assertRaises(ScenarioError):
                    derive_u64(*args)


class CountersAndGroundTruthTest(unittest.TestCase):
    def test_six_counters_initialised_to_zero(self):
        self.assertEqual(COUNTER_NAMES, ("dropped", "duplicated", "altered", "delayed", "reordered", "data_injected"))
        self.assertEqual(ScenarioCounters().to_dict(), dict.fromkeys(COUNTER_NAMES, 0))

    def test_manifest_block(self):
        s = load_scenario(EXAMPLE)
        block = manifest_block(s, RUN_ID, ScenarioCounters())
        self.assertEqual(block, {"id": "minimal", "version": "1.0.0", "scenario_format": 1, "file": "minimal.json",
                                 "sha256": s.sha256, "seed": 20261221, "ground_truth": f"{RUN_ID}.scenario.json",
                                 "counters": dict.fromkeys(COUNTER_NAMES, 0)})

    def test_ground_truth_document_and_atomic_write(self):
        s = load_scenario(EXAMPLE)
        doc = ground_truth_document(s, run_id=RUN_ID, status=GROUND_TRUTH_RUNNING, mode="synthetic", speed=1.0,
                                    topic_root="smart-hospital-test", simulator_version="0.8.0",
                                    schema_version="2.0.0", started_at="2026-12-17T09:00:00.123Z", ended_at=None,
                                    run_status=None, counters=ScenarioCounters())
        self.assertEqual((doc["ground_truth_format"], doc["kind"], doc["status"], doc["events"], doc["injections"]),
                         (1, "scenario_ground_truth", "running", [], []))
        self.assertEqual(doc["manifest"], f"{RUN_ID}.json")
        with tempfile.TemporaryDirectory() as tmp:
            path = ground_truth_path(Path(tmp), RUN_ID)
            self.assertEqual(path.name, f"{RUN_ID}.scenario.json")
            write_ground_truth(doc, path)
            write_ground_truth(dict(doc, status=GROUND_TRUTH_FINAL), path)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["status"], "final")
            self.assertEqual([p.name for p in Path(tmp).iterdir()], [path.name])        # aucun .tmp restant


class ConfigScenarioTest(unittest.TestCase):
    def config(self, **kwargs):
        return SimulatorConfig(mode="synthetic", synthetic_patients=1, **kwargs)

    def test_test_mode_rule(self):
        self.assertFalse(self.config().test_mode)                                 # règle historique inchangée
        self.assertTrue(self.config(speed=10.0).test_mode)
        self.assertTrue(self.config(scenario_path=EXAMPLE).test_mode)             # D146 : même à la vitesse 1.0
        self.assertTrue(self.config(scenario_path=EXAMPLE, speed=10.0).test_mode)
        self.assertFalse(self.config().scenario_active)

    def test_scenario_requires_finite_run(self):
        with self.assertRaisesRegex(ConfigError, "run fini"):
            self.config(scenario_path=EXAMPLE, loops=None, output_mode="mqtt")
        self.assertEqual(self.config(scenario_path=EXAMPLE, loops=3).loops, 3)


class RunnerScenarioTest(unittest.TestCase):
    """ReplayRunner avec un scénario (mode Synthetic, sans data/raw)."""

    def run_synthetic(self, *, scenario, speed=1.0, test_mode=None, documents=None, max_ticks=4):
        publisher = support.RecordingPublisher()
        manifests = []
        runner = ReplayRunner({}, {}, publisher, None, speed=speed,
                              test_mode=(speed != 1.0 or scenario is not None) if test_mode is None else test_mode,
                              clock=support.FakeClock(), run_id_factory=lambda: RUN_ID, max_ticks=max_ticks,
                              on_manifest=lambda m: manifests.append(m.to_dict()),
                              synthetic=SyntheticGenerator(2, 42), scenario=scenario,
                              on_ground_truth=None if documents is None else documents.append)
        manifest = runner.run()
        return manifest, publisher.messages, manifests

    def test_isolation_rule(self):
        s = load_scenario(EXAMPLE)
        for speed, test_mode, scenario in [(1.0, False, s), (2.0, False, s), (1.0, True, None), (2.0, False, None)]:
            with self.subTest(speed=speed, test_mode=test_mode, scenario=scenario is not None):
                with self.assertRaises(ValueError):
                    ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=speed, test_mode=test_mode,
                                 clock=support.FakeClock(), synthetic=SyntheticGenerator(1, 42), scenario=scenario)

    def test_infinite_and_injections_refused(self):
        s = load_scenario(EXAMPLE)
        with self.assertRaisesRegex(ValueError, "fini"):
            ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=True, loops=None,
                         clock=support.FakeClock(), synthetic=SyntheticGenerator(1, 42), scenario=s)
        # J2.5.2-D (D174) : une injection de données est appliquée par l'ordonnanceur, mais seulement à un appareil
        # Synthetic du run ; MON-502 n'existe pas dans un run à un seul patient synthétique (MON-501).
        outside = Scenario("s", "1.0.0", 1, (InjectionSpec("d1", "Q-01", "data", ("MON-502",), ("hr",), 0, 1,
                                                           action="set_null", params={},
                                                           expected=static_data_expectation()),), "0" * 64, "s.json")
        runner = ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=True,
                              clock=support.FakeClock(), synthetic=SyntheticGenerator(1, 42), scenario=outside)
        with self.assertRaisesRegex(ValueError, "réservées aux appareils Synthetic"):     # avant toute écriture
            runner.run()

    def test_scenario_run_at_speed_1_uses_test_root_and_writes_ground_truth(self):
        s = load_scenario(EXAMPLE)
        documents = []
        manifest, messages, manifests = self.run_synthetic(scenario=s, documents=documents)
        self.assertTrue(all(topic.startswith("smart-hospital-test/v2/devices/") for topic, *_ in messages))
        d = manifest.to_dict()
        self.assertEqual(d["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})
        self.assertEqual(list(d)[-1], "scenario")
        self.assertEqual(d["scenario"], manifest_block(s, RUN_ID, ScenarioCounters()))
        self.assertTrue(all("scenario" in m for m in manifests))
        self.assertEqual([doc["status"] for doc in documents], ["running", "final"])     # avant chaque manifeste
        final = documents[-1]
        self.assertEqual((final["run_id"], final["run_status"], final["mode"], final["speed"], final["topic_root"]),
                         (RUN_ID, manifest.status, "synthetic", 1.0, "smart-hospital-test"))
        self.assertEqual(final["counters"], dict.fromkeys(COUNTER_NAMES, 0))
        self.assertEqual(final["events"], [])
        self.assertLessEqual(parse_utc_ms(final["started_at"]), parse_utc_ms(final["ended_at"]))

    def test_payloads_unchanged_by_scenario(self):
        _, with_scenario, _ = self.run_synthetic(scenario=load_scenario(EXAMPLE), documents=[])
        _, without, manifests = self.run_synthetic(scenario=None, speed=1.0)
        self.assertEqual([p for _, p, *_ in with_scenario], [p for _, p, *_ in without])    # octets identiques
        self.assertEqual([t.replace("smart-hospital-test/", "smart-hospital/", 1) for t, *_ in with_scenario],
                         [t for t, *_ in without])
        self.assertTrue(all(t.startswith("smart-hospital/v2/") for t, *_ in without))
        self.assertTrue(all("scenario" not in m for m in manifests))                    # D148 : aucune clé

    def test_ordinary_run_never_calls_ground_truth(self):
        documents = []
        runner = ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=False,
                              clock=support.FakeClock(), synthetic=SyntheticGenerator(1, 42), max_ticks=2,
                              on_ground_truth=documents.append)
        manifest = runner.run()
        self.assertEqual(documents, [])
        self.assertNotIn("scenario", manifest.to_dict())
        self.assertIsNone(runner.scenario_counters)

    def test_interrupted_run_finalises_ground_truth(self):
        documents = []
        clock = support.FakeClock()
        holder = {}

        def stop_after_two_ticks(c):
            if c.t - c.t_origin >= 2:
                holder["runner"].request_stop("SIGINT")
        clock.on_monotonic = stop_after_two_ticks
        runner = ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=True, clock=clock,
                              synthetic=SyntheticGenerator(1, 42), scenario=load_scenario(EXAMPLE),
                              on_ground_truth=documents.append)
        holder["runner"] = runner
        manifest = runner.run()
        self.assertIn("interrupted", manifest.incomplete_reasons)
        self.assertEqual((documents[-1]["status"], documents[-1]["run_status"]), ("final", "incomplete"))

    def test_ground_truth_write_failure_is_an_internal_error(self):
        calls = []

        def failing(document):
            calls.append(document["status"])
            if document["status"] == "final":
                raise OSError("disque plein")
        runner = ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=True,
                              clock=support.FakeClock(), synthetic=SyntheticGenerator(1, 42), max_ticks=2,
                              scenario=load_scenario(EXAMPLE), on_ground_truth=failing)
        manifest = runner.run()
        self.assertEqual(calls, ["running", "final"])
        self.assertIn("internal_error", manifest.incomplete_reasons)
        self.assertEqual(manifest.status, "incomplete")

    def test_completed_run_final_ground_truth(self):
        documents = []
        manifest, _, _ = self.run_synthetic(scenario=load_scenario(EXAMPLE), documents=documents, max_ticks=None)
        self.assertEqual(manifest.status, STATUS_COMPLETED)
        self.assertEqual((documents[-1]["status"], documents[-1]["run_status"]), ("final", "completed"))


if __name__ == "__main__":
    unittest.main()
