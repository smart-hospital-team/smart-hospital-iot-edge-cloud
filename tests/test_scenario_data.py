"""Anomalies de données du Scenario Engine (J2.5.2-D, D143, D144, D166, D174) : format, couture Synthetic,
vérité terrain, compteurs, isolation de Replay, combinaison avec les injections techniques, déterminisme.

Publieur simulé (support.RecordingPublisher) et horloge simulée : aucun réseau, aucun broker. Ce ne sont PAS des
tests MQTT réels. Mode Synthetic (sans data/raw), sauf les cas Replay et Hybrid, ignorés sans data/raw.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import support
from simulator.cli import EXIT_INVALID, EXIT_OK, main
from simulator.replay import ReplayRunner
from simulator.scenario import (MAX_JUMP_DELTA, SIGNALS, ScenarioError, load_scenario, parse_scenario,
                                static_data_expectation)
from simulator.synthetic import SyntheticGenerator

RUN_ID = "00000000-0000-4000-8000-000000000000"
FIELD = {"hr": "hr_bpm", "pulse": "pulse_bpm", "resp": "resp_rpm", "spo2": "spo2_pct"}
REFERENCE = support.PROJECT_ROOT / "scenarios" / "sc-donnees.json"
MINIMAL = support.PROJECT_ROOT / "scenarios" / "minimal.json"
ACTION = {"Q-01": "set_null", "Q-03": "freeze", "Q-04": "jump"}


def data(id, catalog_id, signals, device="MON-501", start=2, duration=3, params=None, **extra):
    d = {"id": id, "catalog_id": catalog_id, "mechanism": "data", "action": extra.pop("action", ACTION.get(catalog_id)),
         "target": {"device_ids": [device], "signals": list(signals)},
         "window": {"start_tick": start, "duration_ticks": duration}}
    if params is not None:
        d["params"] = params
    d.update(extra)
    return d


def technical(id, catalog_id, action, device="MON-501", start=2, duration=1, params=None):
    d = {"id": id, "catalog_id": catalog_id, "mechanism": "publisher", "action": action,
         "target": {"device_ids": [device]}, "window": {"start_tick": start, "duration_ticks": duration},
         "selection": {"mode": "all"}}
    if params is not None:
        d["params"] = params
    return d


def definition(*injections, seed=7):
    return json.dumps({"scenario_format": 1, "id": "essai-donnees", "version": "1.0.0", "seed": seed,
                       "injections": list(injections)}).encode("utf-8")


def run(scenario_bytes, *, patients=3, max_ticks=12):
    """Run Synthetic déterministe : (manifeste, messages [(topic, octets)], documents de vérité terrain, runner)."""
    scenario = parse_scenario(scenario_bytes, "essai.json")
    documents, publisher = [], support.RecordingPublisher()
    runner = ReplayRunner({}, {}, publisher, None, speed=1.0, test_mode=True, clock=support.FakeClock(),
                          run_id_factory=lambda: RUN_ID, max_ticks=max_ticks, loops=1,
                          synthetic=SyntheticGenerator(patients, 42), scenario=scenario,
                          on_ground_truth=documents.append)
    manifest = runner.run()
    return manifest, [(t, p) for t, p, *_ in publisher.messages], documents, runner


def by_message(messages):
    out = {}
    for topic, payload in messages:
        m = json.loads(payload)
        out.setdefault((m["device_id"], m["sequence"]), []).append((topic, payload, m))
    return out


class FormatTest(unittest.TestCase):
    def test_three_actions_of_the_initial_perimeter(self):
        s = parse_scenario(definition(data("n", "Q-01", ["pulse", "spo2"]),
                                      data("f", "Q-03", ["resp"], device="MON-502"),
                                      data("j", "Q-04", ["hr"], device="MON-503", params={"delta": -20})))
        self.assertEqual([(i.catalog_id, i.action, i.params, i.selection) for i in s.injections],
                         [("Q-01", "set_null", {}, None), ("Q-03", "freeze", {}, None),
                          ("Q-04", "jump", {"delta": -20}, None)])
        self.assertEqual(s.injections[2].to_dict(), dict(data("j", "Q-04", ["hr"], device="MON-503",
                                                              params={"delta": -20}),
                                                         expected=static_data_expectation()))
        self.assertEqual(static_data_expectation(),
                         {"edge_status": "accepted", "edge_detection": "none", "qualified_in": "silver"})

    def test_reference_scenario(self):
        s = load_scenario(REFERENCE)
        self.assertEqual([(i.id, i.catalog_id, i.action, i.signals, i.start_tick, i.end_tick) for i in s.injections],
                         [("sc-d01-absences", "Q-01", "set_null", ("pulse", "spo2"), 20, 30),
                          ("sc-d02-plateau", "Q-03", "freeze", ("resp",), 40, 70),
                          ("sc-d03-saut", "Q-04", "jump", ("hr",), 60, 61)])

    def test_invalid_entries(self):
        cases = {
            "action d'un autre identifiant": data("x", "Q-01", ["hr"], action="freeze"),
            "action inconnue": data("x", "Q-01", ["hr"], action="blank"),
            "action technique": data("x", "Q-01", ["hr"], action="drop"),
            "action absente": {k: v for k, v in data("x", "Q-01", ["hr"]).items() if k != "action"},
            "sélection": data("x", "Q-01", ["hr"], selection={"mode": "all"}),
            "paramètre en trop (set_null)": data("x", "Q-01", ["hr"], params={"delta": 1}),
            "paramètre en trop (freeze)": data("x", "Q-03", ["hr"], params={"value": 1}),
            "delta absent": data("x", "Q-04", ["hr"]),
            "delta nul": data("x", "Q-04", ["hr"], params={"delta": 0}),
            "delta trop grand": data("x", "Q-04", ["hr"], params={"delta": MAX_JUMP_DELTA + 1}),
            "delta trop petit": data("x", "Q-04", ["hr"], params={"delta": -MAX_JUMP_DELTA - 1}),
            "delta non entier": data("x", "Q-04", ["hr"], params={"delta": 2.5}),
            "delta booléen": data("x", "Q-04", ["hr"], params={"delta": True}),
            "delta et autre clé": data("x", "Q-04", ["hr"], params={"delta": 3, "ticks": 1}),
            "plateau d'un tick": data("x", "Q-03", ["hr"], duration=1),
            "résultat attendu faux": data("x", "Q-01", ["hr"], expected={"edge_status": "rejected"}),
            "signal inconnu": data("x", "Q-01", ["bp"]),
            "signal en double": data("x", "Q-01", ["hr", "hr"]),
            "aucun signal": data("x", "Q-01", []),
            "hors du périmètre (Q-02)": data("x", "Q-02", ["resp"], action="set_null"),
            "hors du périmètre (P-02)": data("x", "P-02", ["spo2"], action="jump", params={"delta": -10}),
        }
        for label, entry in cases.items():
            with self.subTest(label=label):
                with self.assertRaises(ScenarioError):
                    parse_scenario(definition(entry))

    def test_composition(self):
        with self.assertRaisesRegex(ScenarioError, "chevauchement"):          # même signal, ticks communs
            parse_scenario(definition(data("a", "Q-01", ["spo2"], duration=5), data("b", "Q-04", ["spo2"], start=6,
                                                                                    params={"delta": 3})))
        parse_scenario(definition(data("a", "Q-01", ["spo2"], duration=5),     # autre signal : permis
                                  data("b", "Q-04", ["hr"], start=3, params={"delta": 3})))
        parse_scenario(definition(data("a", "Q-01", ["spo2"]), technical("t", "T-02", "drop", start=3)))


class SeamTest(unittest.TestCase):
    """Couture entre sample_at et build : seuls les signaux visés des messages visés changent."""

    SCENARIO = definition(data("n", "Q-01", ["pulse", "spo2"], device="MON-501", start=2, duration=3),
                          data("f", "Q-03", ["resp"], device="MON-502", start=3, duration=6),
                          data("j", "Q-04", ["hr", "spo2"], device="MON-503", start=5, duration=2,
                               params={"delta": 40}),
                          data("k", "Q-04", ["resp"], device="MON-501", start=8, duration=1, params={"delta": -60}))

    @classmethod
    def setUpClass(cls):
        cls.manifest, cls.messages, cls.docs, cls.runner = run(cls.SCENARIO)
        cls.base = run(MINIMAL.read_bytes())[1]
        cls.truth = cls.docs[-1]
        cls.events = cls.truth["events"]

    def test_only_targeted_signals_of_targeted_messages_change(self):
        self.assertEqual(len(self.messages), len(self.base))
        targeted = {}
        for e in self.events:
            targeted.setdefault((e["device_id"], e["sequence"]), {}).update(e["injected"])
        changed = 0
        for (topic, payload), (base_topic, base_payload) in zip(self.messages, self.base):
            self.assertEqual(topic, base_topic)
            m, b = json.loads(payload), json.loads(base_payload)
            key = (m["device_id"], m["sequence"])
            if key not in targeted:
                self.assertEqual(payload, base_payload)                        # identique à l'octet
                continue
            expected = dict(b["vitals"])
            for signal, value in targeted[key].items():
                expected[FIELD[signal]] = value
            self.assertEqual(m["vitals"], expected)
            self.assertEqual({k: v for k, v in m.items() if k != "vitals"},
                             {k: v for k, v in b.items() if k != "vitals"})
            changed += m["vitals"] != b["vitals"]
        self.assertEqual(self.truth["counters"]["data_injected"], changed)
        self.assertEqual(self.manifest.scenario["counters"], self.truth["counters"])

    def test_set_null(self):
        events = [e for e in self.events if e["injection_id"] == "n"]
        self.assertEqual([e["tick"] for e in events], [2, 3, 4])
        for e in events:
            self.assertEqual(e["injected"], {"pulse": None, "spo2": None})
            self.assertEqual(e["changed_signals"], ["pulse", "spo2"])
            self.assertIsNotNone(e["original"]["pulse"])

    def test_freeze_keeps_the_first_value(self):
        events = [e for e in self.events if e["injection_id"] == "f"]
        self.assertEqual([e["tick"] for e in events], list(range(3, 9)))
        anchor = events[0]
        self.assertTrue(anchor["anchor"])
        self.assertEqual((anchor["injected"], anchor["changed_signals"]), ({"resp": anchor["original"]["resp"]}, []))
        for e in events[1:]:
            self.assertNotIn("anchor", e)
            self.assertEqual(e["injected"], {"resp": anchor["original"]["resp"]})
            unchanged = e["original"]["resp"] == anchor["original"]["resp"]
            self.assertEqual(e["changed_signals"], [] if unchanged else ["resp"])

    def test_jump_is_bounded_to_the_generator_domain(self):
        for e in (e for e in self.events if e["injection_id"] in ("j", "k")):
            for signal in e["signals"]:
                raw = e["original"][signal] + e["params"]["delta"]
                bounded = max(0, raw) if signal != "spo2" else min(100, max(0, raw))
                self.assertEqual(e["injected"][signal], bounded)
                self.assertEqual(signal in e["clamped"], raw != bounded)
                if raw != bounded:
                    self.assertEqual(e["unclamped"][signal], raw)
        spo2 = [e for e in self.events if e["injection_id"] == "j"]
        self.assertTrue(all("spo2" in e["clamped"] for e in spo2))             # SpO2 + 40 > 100 : borné
        resp = next(e for e in self.events if e["injection_id"] == "k")
        self.assertEqual((resp["injected"]["resp"], resp["clamped"]), (0, ["resp"]))   # RESP - 60 < 0 : borné

    def test_event_fields_and_ground_truth(self):
        messages = by_message(self.messages)
        for e in self.events:
            (_, _, m), = messages[(e["device_id"], e["sequence"])]
            self.assertEqual((e["mechanism"], e["source_kind"], e["message_id"], e["patient_id"], e["topic"]),
                             ("data", "synthetic", m["message_id"], m["patient_id"],
                              f"smart-hospital-test/v2/devices/{e['device_id']}/vitals"))
            self.assertEqual(e["tick"], m["simulation"]["tick"])
            self.assertEqual(sorted(e["original"]), sorted(SIGNALS))
            self.assertEqual(e["expected"], static_data_expectation())
            self.assertEqual(e["combined_with"], [])
        self.assertEqual([e["index"] for e in self.events], list(range(len(self.events))))
        self.assertEqual(self.truth["devices"], {"replay": [], "synthetic": ["MON-501", "MON-502", "MON-503"]})
        self.assertTrue(self.truth["invariant"]["satisfied"])
        self.assertEqual(self.truth["status"], "final")

    def test_messages_respect_the_contract(self):
        validator = support.schema_validator()
        for _, payload in self.messages:
            validator.validate(json.loads(payload))

    def test_window_beyond_the_end_of_the_run(self):
        _, _, docs, _ = run(definition(data("n", "Q-01", ["hr"], start=10, duration=20)), max_ticks=12)
        self.assertEqual([e["tick"] for e in docs[-1]["events"]], [10, 11])

    def test_no_injector_without_data_injection(self):
        self.assertIsNotNone(self.runner.data_injector)
        self.assertIsNone(run(MINIMAL.read_bytes())[3].data_injector)
        self.assertIsNone(run(definition(technical("t", "T-02", "drop")))[3].data_injector)


class CombinedTest(unittest.TestCase):
    """Anomalie de données et anomalie technique sur un même message (D166) : données d'abord, puis l'action."""

    def test_data_then_technical(self):
        _, messages, docs, _ = run(definition(
            data("n", "Q-01", ["spo2"], device="MON-501", start=2, duration=3),
            technical("p", "T-02", "drop", device="MON-501", start=3),
            technical("d", "T-01", "duplicate", device="MON-501", start=4, params={"copies": 1})))
        events = docs[-1]["events"]
        data_events = {e["sequence"]: e for e in events if e["mechanism"] == "data"}
        drop = next(e for e in events if e["action"] == "drop")
        dup = next(e for e in events if e["action"] == "duplicate")
        self.assertEqual(data_events[2]["combined_with"], [])
        self.assertEqual(data_events[3]["combined_with"], [drop["index"]])
        self.assertEqual(data_events[4]["combined_with"], [dup["index"]])
        self.assertLess(data_events[3]["index"], drop["index"])                # données d'abord (cadrage, § 7)
        for e in (drop, dup):                     # les octets d'origine portent déjà la valeur injectée
            self.assertIsNone(json.loads(base64.b64decode(e["original"]["payload_b64"]))["vitals"]["spo2_pct"])
        received = by_message(messages)
        self.assertNotIn(("MON-501", 3), received)
        self.assertEqual([m["vitals"]["spo2_pct"] for _, _, m in received[("MON-501", 4)]], [None, None])
        self.assertEqual(docs[-1]["counters"]["data_injected"], 3)
        self.assertTrue(docs[-1]["invariant"]["satisfied"])


class DeterminismTest(unittest.TestCase):
    SCRIPT = r'''
import hashlib, json, sys
sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[1] + "/tests")
import support
from simulator.replay import ReplayRunner
from simulator.scenario import load_scenario
from simulator.synthetic import SyntheticGenerator
docs, pub = [], support.RecordingPublisher()
runner = ReplayRunner({}, {}, pub, None, speed=1.0, test_mode=True, clock=support.FakeClock(),
                      run_id_factory=lambda: "00000000-0000-4000-8000-000000000000", max_ticks=80,
                      synthetic=SyntheticGenerator(3, 42), scenario=load_scenario(sys.argv[2]),
                      on_ground_truth=docs.append)
runner.run()
published = hashlib.sha256(b"\n".join(t.encode() + b"|" + p for t, p, *_ in pub.messages)).hexdigest()
print(json.dumps({"published": published,
                  "events": hashlib.sha256(json.dumps(docs[-1]["events"], sort_keys=True).encode()).hexdigest(),
                  "counters": docs[-1]["counters"], "n_events": len(docs[-1]["events"])}))
'''

    def test_same_outputs_in_independent_processes(self):
        outputs = [subprocess.run([sys.executable, "-c", self.SCRIPT, str(support.PROJECT_ROOT), str(REFERENCE)],
                                  capture_output=True, text=True, check=True,
                                  env=dict(os.environ, PYTHONHASHSEED=seed)).stdout for seed in ("1", "2")]
        self.assertEqual(outputs[0], outputs[1])
        result = json.loads(outputs[0])
        self.assertEqual(result["n_events"], 10 + 30 + 1)
        self.assertGreater(result["counters"]["data_injected"], 10)


class CliTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)

    def read_run(self, runs):
        manifest = json.loads(next(p for p in runs.glob("*.json") if not p.name.endswith(".scenario.json"))
                              .read_text(encoding="utf-8"))
        truth = json.loads((runs / f"{manifest['run_id']}.scenario.json").read_text(encoding="utf-8"))
        lines = (runs / f"{manifest['run_id']}.messages.jsonl").read_bytes().splitlines()
        payloads = [json.loads(line[line.index(b'"payload":') + len(b'"payload":'):-1]) for line in lines]
        return manifest, truth, {(m["device_id"], m["sequence"]): m for m in payloads}

    def test_reference_scenario_in_synthetic_mode(self):
        runs = self.tmp / "runs"
        code = main(["--runs-dir", str(runs), "--log-level", "ERROR", "--mode", "synthetic", "--synthetic-patients",
                     "3", "--synthetic-seed", "42", "--max-ticks", "80", "--speed", "1000", "--scenario",
                     str(REFERENCE)])
        self.assertEqual(code, EXIT_OK)
        manifest, truth, messages = self.read_run(runs)
        self.assertEqual((manifest["simulator_version"], manifest["isolation"]["topic_root"]),
                         ("0.10.0", "smart-hospital-test"))
        self.assertEqual(manifest["scenario"]["counters"], truth["counters"])
        self.assertEqual(len(truth["events"]), 41)
        for e in truth["events"]:
            vitals = messages[(e["device_id"], e["sequence"])]["vitals"]
            self.assertEqual({s: vitals[FIELD[s]] for s in e["signals"]}, e["injected"])

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_hybrid_replay_messages_are_untouched(self):
        runs = {}
        for name, scenario in (("donnees", REFERENCE), ("minimal", MINIMAL)):
            runs[name] = self.tmp / name
            code = main(["--runs-dir", str(runs[name]), "--log-level", "ERROR", "--mode", "hybrid",
                         "--replay-patients", "3", "--synthetic-patients", "3", "--synthetic-seed", "42",
                         "--max-ticks", "80", "--speed", "1000", "--scenario", str(scenario)])
            self.assertEqual(code, EXIT_OK)
        _, truth, with_data = self.read_run(runs["donnees"])
        _, _, without = self.read_run(runs["minimal"])
        self.assertEqual(truth["devices"]["replay"], ["MON-001", "MON-002", "MON-003"])
        self.assertTrue(all(e["device_id"] in truth["devices"]["synthetic"] for e in truth["events"]))
        for (device, sequence), m in with_data.items():
            if device in truth["devices"]["replay"]:                           # Replay : mesures BIDMC inchangées
                self.assertEqual(m["vitals"], without[(device, sequence)]["vitals"])
        self.assertEqual(sorted(with_data), sorted(without))

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_data_injection_on_replay_is_refused_without_any_file(self):
        path = self.tmp / "replay.json"
        path.write_bytes(definition(data("n", "Q-01", ["hr"], device="MON-001")))
        hybrid = ["--replay-patients", "2", "--synthetic-patients", "1", "--synthetic-seed", "1"]
        for mode, extra in (("replay", ["--replay-patients", "2"]), ("hybrid", hybrid)):
            with self.subTest(mode=mode):
                runs = self.tmp / f"runs-{mode}"
                code = main(["--runs-dir", str(runs), "--log-level", "ERROR", "--mode", mode, *extra, "--max-ticks",
                             "4", "--speed", "1000", "--scenario", str(path)])
                self.assertEqual(code, EXIT_INVALID)
                self.assertFalse(runs.exists() and any(runs.iterdir()))


if __name__ == "__main__":
    unittest.main()
