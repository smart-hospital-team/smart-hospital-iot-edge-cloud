"""Injections techniques du Scenario Engine (J2.5.2-B, D167 à D169) : format des actions, cinq mécanismes,
vérité terrain, compteurs, invariant de D147, déterminisme entre processus.

Publieur simulé (support.RecordingPublisher) et horloge simulée : aucun réseau, aucun broker. Ce ne sont PAS des
tests MQTT réels. Mode Synthetic (sans data/raw), sauf les cas Replay et Hybrid, ignorés sans data/raw.

Le contrôle de cohérence avec l'Edge 0.3.0 (classe EdgeExpectationTest) fait passer les octets publiés par
l'EdgeProcessor existant, en remplaçant la racine de test par la racine de production (l'Edge de production ne
lit que celle-ci) : il vérifie seulement les résultats attendus de la vérité terrain. Ce n'est pas l'évaluateur
de J2.5.2-C.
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
from simulator.publisher import FlushResult
from simulator.replay import ReplayRunner
from simulator.scenario import (ALTER_VARIANTS, ScenarioError, alter_expected_reason, check_run_compatibility,
                                derive_unit, parse_scenario, selects)
from simulator.scenario_publisher import ScenarioPublisher, alter_payload
from simulator.synthetic import SyntheticGenerator

RUN_ID = "00000000-0000-4000-8000-000000000000"


def injection(id, catalog_id, action, device="MON-501", start=2, duration=1, selection=None, params=None, **extra):
    d = {"id": id, "catalog_id": catalog_id, "mechanism": "publisher", "action": action,
         "target": {"device_ids": [device]}, "window": {"start_tick": start, "duration_ticks": duration},
         "selection": selection or {"mode": "all"}}
    if params is not None:
        d["params"] = params
    d.update(extra)
    return d


def definition(*injections, seed=7, scenario_id="essai"):
    return json.dumps({"scenario_format": 1, "id": scenario_id, "version": "1.0.0", "seed": seed,
                       "injections": list(injections)}).encode("utf-8")


def run(scenario_bytes, *, patients=2, max_ticks=8, loops=1, documents=None):
    """Run Synthetic déterministe : (manifeste, messages publiés [(topic, octets)], documents de vérité terrain)."""
    scenario = parse_scenario(scenario_bytes, "essai.json")
    documents = [] if documents is None else documents
    publisher = support.RecordingPublisher()
    runner = ReplayRunner({}, {}, publisher, None, speed=1.0, test_mode=True, clock=support.FakeClock(),
                          run_id_factory=lambda: RUN_ID, max_ticks=max_ticks, loops=loops,
                          synthetic=SyntheticGenerator(patients, 42), scenario=scenario,
                          on_ground_truth=documents.append)
    manifest = runner.run()
    return manifest, [(t, p) for t, p, *_ in publisher.messages], documents, runner


def ids(messages):
    out = []
    for _, payload in messages:
        try:
            m = json.loads(payload)
            out.append((m["device_id"], m["sequence"]))
        except ValueError:
            out.append(("invalide", None))
    return out


class ConfigurationTest(unittest.TestCase):
    def test_valid_definition_for_each_action(self):
        scenario = parse_scenario(definition(
            injection("p", "T-02", "drop", start=0),
            injection("h", "H-05", "drop", start=1),
            injection("d", "T-01", "duplicate", start=2, params={"copies": 3}),
            injection("r", "T-03", "delay", start=3, params={"ticks": 2}),
            injection("o", "T-04", "reorder", start=4, params={"after": 1}),
            *[injection(f"a{i}", catalog, "alter", start=10 + i,
                        params=dict({"variant": variant},
                                    **({"field": "vitals"} if variant == "remove_field" else
                                       {"field": "vitals.hr_bpm"} if variant == "wrong_type" else
                                       {"field": "event_time"} if variant == "malformed_field" else {})))
              for i, (catalog, variant) in enumerate((c, v) for c, vs in ALTER_VARIANTS.items() for v in vs)]))
        self.assertEqual(len(scenario.injections), 5 + 9)                        # 9 variantes d'altération
        self.assertEqual(scenario.injections[0].params, {})                     # drop : aucun paramètre

    def test_expected_is_optional_but_checked(self):
        good = injection("a", "S-01", "alter", params={"variant": "invalid_utf8"},
                         expected={"edge_status": "rejected", "edge_reason": "invalid_encoding"})
        self.assertEqual(parse_scenario(definition(good)).injections[0].expected["edge_reason"], "invalid_encoding")
        bad = dict(good, expected={"edge_status": "rejected", "edge_reason": "invalid_json"})
        with self.assertRaisesRegex(ScenarioError, "expected"):
            parse_scenario(definition(bad))

    def test_invalid_definitions(self):
        cases = {
            "action inconnue": injection("x", "T-02", "lose"),
            "action incompatible": injection("x", "T-01", "drop"),
            "identifiant non pris en charge": injection("x", "T-05", "drop"),
            "action absente": {k: v for k, v in injection("x", "T-02", "drop").items() if k != "action"},
            "sélection absente": {k: v for k, v in injection("x", "T-02", "drop").items() if k != "selection"},
            "mode inconnu": injection("x", "T-02", "drop", selection={"mode": "some"}),
            "every n=1": injection("x", "T-02", "drop", selection={"mode": "every", "n": 1}),
            "every sans n": injection("x", "T-02", "drop", selection={"mode": "every"}),
            "p nulle": injection("x", "T-02", "drop", selection={"mode": "probability", "p": 0}),
            "p > 1": injection("x", "T-02", "drop", selection={"mode": "probability", "p": 1.5}),
            "p booléenne": injection("x", "T-02", "drop", selection={"mode": "probability", "p": True}),
            "clé de sélection inconnue": injection("x", "T-02", "drop", selection={"mode": "all", "n": 2}),
            "paramètre de drop": injection("x", "T-02", "drop", params={"copies": 1}),
            "copies absentes": injection("x", "T-01", "duplicate"),
            "copies = 0": injection("x", "T-01", "duplicate", params={"copies": 0}),
            "copies = 11": injection("x", "T-01", "duplicate", params={"copies": 11}),
            "retard nul": injection("x", "T-03", "delay", params={"ticks": 0}),
            "after nul": injection("x", "T-04", "reorder", params={"after": 0}),
            "paramètre inconnu": injection("x", "T-03", "delay", params={"ticks": 1, "jitter": 2}),
            "variante d'un autre identifiant": injection("x", "S-01", "alter", params={"variant": "add_field"}),
            "champ absent": injection("x", "S-02", "alter", params={"variant": "remove_field"}),
            "champ non admis": injection("x", "S-04", "alter", params={"variant": "wrong_type", "field": "device_id"}),
            "champ superflu": injection("x", "S-06", "alter", params={"variant": "unsupported_version", "field": "x"}),
            "fenêtre invalide": injection("x", "T-02", "drop", duration=0),
            "appareil mal formé": injection("x", "T-02", "drop", device="MON-5"),
        }
        for label, entry in cases.items():
            with self.subTest(label=label):
                with self.assertRaises(ScenarioError):
                    parse_scenario(definition(entry))

    def test_composition_rules(self):
        with self.assertRaisesRegex(ScenarioError, "une seule action technique"):
            parse_scenario(definition(injection("a", "T-02", "drop", start=2, duration=3),
                                      injection("b", "T-01", "duplicate", start=4, params={"copies": 1})))
        parse_scenario(definition(injection("a", "T-02", "drop", device="MON-501"),       # simultanées : permis
                                  injection("b", "T-01", "duplicate", device="MON-502", params={"copies": 1})))
        parse_scenario(definition(injection("a", "T-02", "drop", start=2),               # messages distincts
                                  injection("b", "T-01", "duplicate", start=3, params={"copies": 1})))

    def test_run_compatibility(self):
        scenario = parse_scenario(definition(injection("a", "T-02", "drop", device="MON-777")))
        with self.assertRaisesRegex(ScenarioError, "absent"):
            check_run_compatibility(scenario, mode="synthetic", replay_device_ids=[], synthetic_device_ids=["MON-501"])
        scenario = parse_scenario(definition(injection("a", "T-02", "drop", start=500)))
        with self.assertRaisesRegex(ScenarioError, "après la fin prévue"):
            check_run_compatibility(scenario, mode="synthetic", replay_device_ids=[], synthetic_device_ids=["MON-501"],
                                    end_tick=481)
        check_run_compatibility(scenario, mode="synthetic", replay_device_ids=[], synthetic_device_ids=["MON-501"],
                                end_tick=501)


class SelectionTest(unittest.TestCase):
    def test_modes(self):
        s = parse_scenario(definition(
            injection("all", "T-02", "drop", device="MON-501", start=10, duration=5),
            injection("every", "T-02", "drop", device="MON-502", start=10, duration=9, selection={"mode": "every", "n": 3}),
            injection("prob", "T-02", "drop", device="MON-503", start=0, duration=400,
                      selection={"mode": "probability", "p": 0.25})))
        a, e, p = s.injections
        self.assertEqual([t for t in range(20) if selects(s, a, "MON-501", t, t)], [10, 11, 12, 13, 14])
        self.assertEqual([t for t in range(25) if selects(s, e, "MON-502", t, t)], [10, 13, 16])
        self.assertFalse(selects(s, a, "MON-502", 10, 10))                     # autre appareil
        chosen = [t for t in range(400) if selects(s, p, "MON-503", t, t)]
        self.assertEqual(chosen, [t for t in range(400) if derive_unit("essai", "prob", 7, "MON-503", t) < 0.25])
        self.assertTrue(60 < len(chosen) < 140)
        other_seed = parse_scenario(definition(*[injection("prob", "T-02", "drop", device="MON-503", start=0,
                                                           duration=400, selection={"mode": "probability", "p": 0.25})],
                                               seed=8))
        self.assertNotEqual(chosen, [t for t in range(400)
                                     if selects(other_seed, other_seed.injections[0], "MON-503", t, t)])


class MechanismTest(unittest.TestCase):
    def test_drop(self):
        manifest, messages, docs, _ = run(definition(injection("p", "T-02", "drop", start=2)))
        published = ids(messages)
        self.assertNotIn(("MON-501", 2), published)
        self.assertEqual([s for d, s in published if d == "MON-501"], [0, 1, 3, 4, 5, 6, 7])   # aucune renumérotation
        self.assertEqual(manifest.scenario["counters"]["dropped"], 1)
        event = docs[-1]["events"][0]
        self.assertEqual((event["action"], event["sequence"], event["tick"], event["published"]), ("drop", 2, 2, []))
        self.assertEqual(event["expected"], {"edge_status": "not_received", "next_message_of_device": "sequence_gap"})
        original = base64.b64decode(event["original"]["payload_b64"])
        self.assertEqual(hashlib.sha256(original).hexdigest(), event["original"]["sha256"])
        self.assertEqual(json.loads(original)["sequence"], 2)

    def test_drop_of_last_message_is_not_detectable(self):
        _, _, docs, _ = run(definition(injection("p", "T-02", "drop", start=7)))
        self.assertEqual(docs[-1]["events"][0]["expected"]["next_message_of_device"], "not_detectable")

    def test_duplicate(self):
        manifest, messages, docs, _ = run(definition(injection("d", "T-01", "duplicate", params={"copies": 2})))
        target = [i for i, (d, s) in enumerate(ids(messages)) if (d, s) == ("MON-501", 2)]
        self.assertEqual(len(target), 3)
        self.assertEqual(target, [target[0], target[0] + 1, target[0] + 2])          # copies consécutives
        self.assertEqual(len({messages[i][1] for i in target}), 1)                 # octets identiques
        self.assertEqual(manifest.scenario["counters"]["duplicated"], 2)           # copies supplémentaires (D147)
        event = docs[-1]["events"][0]
        self.assertEqual([p["kind"] for p in event["published"]], ["original", "copy", "copy"])
        self.assertEqual([p["order"] for p in event["published"]], target)
        self.assertEqual({p["sha256"] for p in event["published"]}, {event["original"]["sha256"]})

    def test_delay_published_at_start_of_due_tick(self):
        _, messages, docs, _ = run(definition(injection("r", "T-03", "delay", start=2, params={"ticks": 3})))
        order = ids(messages)
        position = order.index(("MON-501", 2))
        self.assertEqual(order[position - 2:position + 3],
                         [("MON-501", 4), ("MON-502", 4), ("MON-501", 2), ("MON-501", 5), ("MON-502", 5)])
        event = docs[-1]["events"][0]
        self.assertEqual(event["held_until_tick"], 5)
        self.assertEqual(event["published"][0]["release"], {"reason": "tick", "tick": 5})
        self.assertEqual(event["expected"]["edge_events"], ["out_of_order", "recovered_gap"])

    def test_delay_of_one_tick_keeps_device_order(self):
        _, messages, docs, _ = run(definition(injection("r", "T-03", "delay", start=2, params={"ticks": 1})))
        device = [s for d, s in ids(messages) if d == "MON-501"]
        self.assertEqual(device, list(range(8)))                                   # publié avant la séquence 3
        self.assertEqual(docs[-1]["events"][0]["expected"]["edge_events"], [])

    def test_delay_beyond_end_of_run_is_released_before_flush(self):
        manifest, messages, docs, runner = run(definition(injection("r", "T-03", "delay", start=6, params={"ticks": 10})))
        self.assertEqual(ids(messages)[-1], ("MON-501", 6))                        # publié, pas perdu
        event = docs[-1]["events"][0]
        self.assertEqual(event["published"][0]["release"]["reason"], "end_of_run")
        self.assertEqual(runner.scenario_publisher.held, 0)
        self.assertTrue(docs[-1]["invariant"]["satisfied"])
        self.assertEqual(docs[-1]["invariant"]["unreleased"], 0)

    def test_reorder(self):
        _, messages, docs, _ = run(definition(injection("o", "T-04", "reorder", start=2, duration=3,
                                                        selection={"mode": "every", "n": 2}, params={"after": 1})))
        device = [s for d, s in ids(messages) if d == "MON-501"]
        self.assertEqual(device, [0, 1, 3, 2, 5, 4, 6, 7])                         # 2 et 4 après leur suivant
        self.assertEqual(sorted(device), list(range(8)))                           # séquences inchangées
        events = docs[-1]["events"]
        self.assertEqual([(e["sequence"], e["published"][0]["release"]["reason"]) for e in events],
                         [(2, "device_messages"), (4, "device_messages")])
        self.assertTrue(all(e["expected"]["edge_events"] == ["out_of_order", "recovered_gap"] for e in events))

    def test_reorder_window_limits_and_end_of_run(self):
        _, messages, docs, _ = run(definition(injection("o", "T-04", "reorder", start=7, duration=1, params={"after": 5})))
        self.assertEqual([e["sequence"] for e in docs[-1]["events"]], [7])        # seul le tick 7 de la fenêtre
        self.assertEqual(ids(messages)[-1], ("MON-501", 7))
        self.assertEqual(docs[-1]["events"][0]["published"][0]["release"]["reason"], "end_of_run")
        self.assertEqual(docs[-1]["events"][0]["expected"]["edge_events"], [])

    def test_alter_variants_bytes(self):
        _, messages, _, _ = run(definition(), max_ticks=1)
        original = next(p for t, p in messages if "MON-501" in t)
        message = json.loads(original)
        checks = {
            ("truncate", None): lambda b: b == original[: len(original) // 2],
            ("invalid_utf8", None): lambda b: b == b"\xff" + original,
            ("remove_field", "vitals"): lambda b: json.loads(b) == {k: v for k, v in message.items() if k != "vitals"},
            ("add_field", None): lambda b: json.loads(b) == dict(message, unexpected_field=True),
            ("wrong_type", "vitals.hr_bpm"): lambda b: json.loads(b)["vitals"]["hr_bpm"] == str(message["vitals"]["hr_bpm"]),
            ("malformed_field", "event_time"): lambda b: json.loads(b)["event_time"] == "malformed",
            ("device_mismatch", None): lambda b: json.loads(b)["device_id"] == "MON-000",
            ("unsupported_version", None): lambda b: json.loads(b)["schema_version"] == "1.0.0",
            ("source_mismatch", None): lambda b: json.loads(b)["source"] == dict(message["source"], dataset="BIDMC"),
        }
        for (variant, field), check in checks.items():
            with self.subTest(variant=variant):
                params = {"variant": variant} if field is None else {"variant": variant, "field": field}
                altered = alter_payload(original, params)
                self.assertTrue(check(altered))
                self.assertNotEqual(altered, original)
        self.assertEqual(json.loads(original), message)                            # octets d'origine intacts

    def test_alter_published_on_test_topic_and_original_kept(self):
        manifest, messages, docs, _ = run(definition(injection("a", "S-01", "alter", params={"variant": "truncate"})))
        event = docs[-1]["events"][0]
        topic, payload = messages[event["published"][0]["order"]]
        self.assertTrue(topic.startswith("smart-hospital-test/v2/devices/MON-501/"))
        self.assertEqual(payload, base64.b64decode(event["published"][0]["payload_b64"]))
        original = base64.b64decode(event["original"]["payload_b64"])
        self.assertEqual(payload, original[: len(original) // 2])
        self.assertEqual(json.loads(original)["sequence"], 2)
        self.assertEqual(event["expected"], {"edge_status": "rejected", "edge_reason": "invalid_json",
                                             "next_message_of_device": "sequence_gap"})
        self.assertEqual(manifest.scenario["counters"]["altered"], 1)
        self.assertTrue(all(t.startswith("smart-hospital-test/") for t, _ in messages))


class DeviceMismatchTest(unittest.TestCase):
    """D170 : device_mismatch relève de S-08 ; S-05 ne garde que malformed_field."""

    def test_catalog_mapping(self):
        self.assertEqual(ALTER_VARIANTS["S-05"], ("malformed_field",))
        self.assertEqual(ALTER_VARIANTS["S-08"], ("device_mismatch",))
        parse_scenario(definition(injection("a", "S-08", "alter", params={"variant": "device_mismatch"},
                                            expected={"edge_status": "rejected", "edge_reason": "topic_device_mismatch"})))
        parse_scenario(definition(injection("a", "S-05", "alter", params={"variant": "malformed_field",
                                                                        "field": "device_id"})))
        with self.assertRaisesRegex(ScenarioError, "variant"):
            parse_scenario(definition(injection("a", "S-05", "alter", params={"variant": "device_mismatch"})))
        with self.assertRaisesRegex(ScenarioError, "variant"):
            parse_scenario(definition(injection("a", "S-08", "alter", params={"variant": "malformed_field",
                                                                            "field": "device_id"})))

    def test_topic_payload_and_ground_truth(self):
        _, messages, docs, _ = run(definition(injection("a", "S-08", "alter", params={"variant": "device_mismatch"})))
        event = docs[-1]["events"][0]
        topic, payload = messages[event["published"][0]["order"]]
        self.assertEqual(topic, "smart-hospital-test/v2/devices/MON-501/vitals")    # topic de l'appareil d'origine
        self.assertEqual(json.loads(payload)["device_id"], "MON-000")              # charge utile contradictoire
        original = base64.b64decode(event["original"]["payload_b64"])
        self.assertEqual(json.loads(original)["device_id"], "MON-501")
        self.assertEqual({k: v for k, v in json.loads(payload).items() if k != "device_id"},
                         {k: v for k, v in json.loads(original).items() if k != "device_id"})
        self.assertEqual((event["catalog_id"], event["expected"]["edge_reason"]), ("S-08", "topic_device_mismatch"))

    def test_s05_malformed_device_id_is_a_schema_error(self):
        _, messages, docs, _ = run(definition(injection("a", "S-05", "alter", params={"variant": "malformed_field",
                                                                                    "field": "device_id"})))
        event = docs[-1]["events"][0]
        self.assertEqual(json.loads(messages[event["published"][0]["order"]][1])["device_id"], "malformed")
        self.assertEqual(event["expected"]["edge_reason"], "schema_validation_failed")


class GroundTruthAndCountersTest(unittest.TestCase):
    SCENARIO = definition(injection("p", "T-02", "drop", start=1),
                          injection("d", "T-01", "duplicate", device="MON-502", start=1, params={"copies": 2}),
                          injection("r", "T-03", "delay", start=3, params={"ticks": 2}),
                          injection("o", "T-04", "reorder", device="MON-502", start=3, params={"after": 1}),
                          injection("a", "S-06", "alter", start=6, params={"variant": "unsupported_version"}))

    def test_counters_consistent_everywhere(self):
        manifest, messages, docs, runner = run(self.SCENARIO)
        expected = {"dropped": 1, "duplicated": 2, "altered": 1, "delayed": 1, "reordered": 1, "data_injected": 0}
        self.assertEqual(runner.scenario_counters.to_dict(), expected)
        self.assertEqual(manifest.scenario["counters"], expected)
        self.assertEqual(docs[-1]["counters"], expected)
        invariant = docs[-1]["invariant"]
        self.assertEqual((invariant["constructed"], invariant["published"], invariant["satisfied"]), (16, 17, True))
        self.assertEqual(len(messages), 17)
        self.assertEqual([e["index"] for e in docs[-1]["events"]], list(range(5)))
        self.assertEqual(manifest.stats.messages_published_per_device, {"MON-501": 8, "MON-502": 8})   # construits

    def test_ground_truth_lifecycle_with_checkpoints(self):
        documents = []
        run(definition(injection("p", "T-02", "drop", start=100, duration=200, selection={"mode": "every", "n": 50})),
            patients=1, max_ticks=None, loops=2, documents=documents)
        statuses = [d["status"] for d in documents]
        self.assertEqual((statuses[0], statuses[-1]), ("running", "final"))
        self.assertGreater(statuses.count("running"), 2)                           # points de contrôle (D104)
        counts = [len(d["events"]) for d in documents]
        self.assertEqual(counts, sorted(counts))                                   # événements seulement ajoutés
        self.assertEqual(counts[-1], 4)                                            # ticks 100, 150, 200, 250
        self.assertEqual(documents[-1]["run_status"], "completed")

    def test_unreleased_messages_are_recorded(self):
        counters = __import__("simulator.scenario", fromlist=["ScenarioCounters"]).ScenarioCounters()
        scenario = parse_scenario(definition(injection("r", "T-03", "delay", start=0, params={"ticks": 5})))
        class Inner:                                       # protocole Publisher complet, sans réseau
            def __init__(self):
                self.messages = []

            def publish(self, topic, payload, *, qos, retain):
                self.messages.append((topic, payload))

            def flush(self, timeout_s):
                n = len(self.messages)
                return FlushResult(n, n, 0, 0)

            def pending(self):
                return 0

            def is_connected(self):
                return True

        pub = ScenarioPublisher(Inner(), scenario, counters)
        _, messages, _, _ = run(definition(), patients=1, max_ticks=1)
        pub.begin_tick(0)
        pub.publish(messages[0][0], messages[0][1], qos=1, retain=False)
        self.assertEqual((pub.held, pub.pending()), (1, 0))      # D171 : pending() ne compte pas les messages retenus
        pub.finalize_events()                                                      # arrêt forcé : jamais relâché
        event = pub.events[0]
        self.assertTrue(event["unreleased"])
        self.assertEqual(event["expected"]["edge_status"], "not_received")
        self.assertEqual(pub.flush(0).published, 0)                                # flush() ne relâche rien


class StopAndProtectionTest(unittest.TestCase):
    """Réserves 5 et 7 du rapport B : messages retenus et --max-pending, arrêts, invariant (D171)."""

    class Publisher:                                       # protocole complet, sans réseau ni message en attente
        def __init__(self, raise_at=None):
            self.messages, self.raise_at = [], raise_at

        def describe(self):
            return {"type": "test"}

        def connect(self):
            pass

        def publish(self, topic, payload, *, qos, retain):
            if self.raise_at is not None and len(self.messages) + 1 == self.raise_at:
                raise KeyboardInterrupt
            self.messages.append((topic, payload))

        def flush(self, timeout_s):
            n = len(self.messages)
            return FlushResult(n, n, 0, 0)

        def connection_stats(self):
            return {"disconnections": 0, "reconnections": 0, "failed_reconnect_attempts": 0}

        def pending(self):
            return 0

        def is_connected(self):
            return True

        def close(self):
            pass

    def runner(self, injections, publisher, *, patients, max_ticks, docs, **kwargs):
        return ReplayRunner({}, {}, publisher, None, speed=1.0, test_mode=True, clock=support.FakeClock(),
                            run_id_factory=lambda: RUN_ID, max_ticks=max_ticks, synthetic=SyntheticGenerator(patients, 42),
                            scenario=parse_scenario(definition(*injections)), on_ground_truth=docs.append, **kwargs)

    def test_held_messages_do_not_trigger_max_pending(self):
        delays = [injection(f"r{i}", "T-03", "delay", device=f"MON-{501 + i}", start=0, duration=30,
                            params={"ticks": 20}) for i in range(7)]
        docs = []
        runner = self.runner(delays, self.Publisher(), patients=7, max_ticks=60, docs=docs, max_pending=100)
        manifest = runner.run()
        self.assertEqual(manifest.incomplete_reasons, ["max_ticks_limit"])         # aucun arrêt protecteur à tort
        self.assertEqual(manifest.stats.ticks_completed, 60)
        self.assertEqual(manifest.scenario["counters"]["delayed"], 7 * 30)
        self.assertTrue(docs[-1]["invariant"]["satisfied"])

    def test_controlled_stop_with_held_messages(self):
        docs = []
        clock = support.FakeClock()
        holder = {}

        def stop_at_tick_5(c):
            if c.t - c.t_origin >= 5:
                holder["runner"].request_stop("SIGINT")
        clock.on_monotonic = stop_at_tick_5
        publisher = self.Publisher()
        runner = ReplayRunner({}, {}, publisher, None, speed=1.0, test_mode=True, clock=clock, run_id_factory=lambda: RUN_ID,
                              synthetic=SyntheticGenerator(2, 42), on_ground_truth=docs.append,
                              scenario=parse_scenario(definition(injection("r", "T-03", "delay", start=1, duration=3,
                                                                           params={"ticks": 50}))))
        holder["runner"] = runner
        manifest = runner.run()
        self.assertIn("interrupted", manifest.incomplete_reasons)
        final = docs[-1]
        self.assertEqual((final["status"], final["run_status"]), ("final", "incomplete"))
        self.assertEqual([e["published"][0]["release"]["reason"] for e in final["events"]], ["end_of_run"] * 3)
        self.assertTrue(final["invariant"]["satisfied"])
        self.assertEqual(final["invariant"]["unreleased"], 0)

    def test_forced_stop_during_release_all_loses_nothing(self):
        docs = []
        publisher = self.Publisher(raise_at=19)       # 20 messages, 2 retenus : le 19e appel est le premier relâché
        runner = self.runner([injection("r", "T-03", "delay", start=8, duration=2, params={"ticks": 10})], publisher,
                             patients=2, max_ticks=10, docs=docs)
        manifest = runner.run()
        self.assertEqual(manifest.incomplete_reasons, ["interrupted"])             # pas d'erreur interne
        invariant = docs[-1]["invariant"]
        self.assertEqual((invariant["published"], invariant["unreleased"], invariant["satisfied"]), (18, 2, True))
        self.assertTrue(all(e["unreleased"] and e["published"] == [] for e in docs[-1]["events"]))
        self.assertTrue(all(e["expected"]["edge_status"] == "not_received" for e in docs[-1]["events"]))

    def test_unsatisfied_invariant_is_never_reported_complete(self):
        docs = []
        runner = self.runner([injection("p", "T-02", "drop", start=1)], self.Publisher(), patients=1, max_ticks=3,
                             docs=docs)
        real = runner._scenario_invariant

        def broken(stats, result):                    # échec artificiel : le chemin n'est pas atteignable autrement
            return dict(real(stats, result), satisfied=False)
        runner._scenario_invariant = broken
        manifest = runner.run()
        self.assertEqual(manifest.status, "incomplete")
        self.assertIn("internal_error", manifest.incomplete_reasons)
        self.assertEqual((docs[-1]["status"], docs[-1]["run_status"], docs[-1]["invariant"]["satisfied"]),
                         ("final", "incomplete", False))


class DeterminismTest(unittest.TestCase):
    SCRIPT = r'''
import hashlib, json, sys
sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[1] + "/tests")
import support
from simulator.replay import ReplayRunner
from simulator.scenario import parse_scenario
from simulator.synthetic import SyntheticGenerator
scenario = parse_scenario(open(sys.argv[2], "rb").read(), "essai.json")
docs, pub = [], support.RecordingPublisher()
runner = ReplayRunner({}, {}, pub, None, speed=1.0, test_mode=True, clock=support.FakeClock(),
                      run_id_factory=lambda: "00000000-0000-4000-8000-000000000000", max_ticks=60,
                      synthetic=SyntheticGenerator(3, 42), scenario=scenario, on_ground_truth=docs.append)
runner.run()
print(json.dumps({"published": hashlib.sha256(b"\n".join(t.encode() + b"|" + p for t, p, *_ in pub.messages)).hexdigest(),
                  "events": hashlib.sha256(json.dumps(docs[-1]["events"], sort_keys=True).encode()).hexdigest(),
                  "counters": docs[-1]["counters"], "n_events": len(docs[-1]["events"])}))
'''

    def test_same_outputs_in_independent_processes(self):
        scenario = definition(
            injection("p", "T-02", "drop", device="MON-501", start=0, duration=60, selection={"mode": "probability", "p": 0.1}),
            injection("d", "T-01", "duplicate", device="MON-502", start=0, duration=60,
                      selection={"mode": "probability", "p": 0.1}, params={"copies": 1}),
            injection("o", "T-04", "reorder", device="MON-503", start=0, duration=30,
                      selection={"mode": "probability", "p": 0.2}, params={"after": 2}),
            injection("a", "S-01", "alter", device="MON-503", start=30, duration=30,
                      selection={"mode": "probability", "p": 0.2}, params={"variant": "truncate"}))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "essai.json"
            path.write_bytes(scenario)
            outputs = [subprocess.run([sys.executable, "-c", self.SCRIPT, str(support.PROJECT_ROOT), str(path)],
                                      capture_output=True, text=True, check=True,
                                      env=dict(os.environ, PYTHONHASHSEED=seed)).stdout for seed in ("1", "2")]
        self.assertEqual(outputs[0], outputs[1])
        result = json.loads(outputs[0])
        self.assertGreater(result["n_events"], 5)
        local = run(scenario, patients=3, max_ticks=60)
        self.assertEqual(result["counters"], local[2][-1]["counters"])


class EdgeExpectationTest(unittest.TestCase):
    """Cohérence des résultats attendus avec l'Edge 0.3.0 (racine de test remplacée par la production)."""

    @classmethod
    def setUpClass(cls):
        try:
            from edge.checker import MessageChecker
            from edge.processor import EdgeProcessor
        except ImportError as exc:                     # pragma: no cover
            raise unittest.SkipTest(f"edge indisponible : {exc}")
        cls.MessageChecker, cls.EdgeProcessor = MessageChecker, EdgeProcessor

    @staticmethod
    def production(topic):
        return topic.replace("smart-hospital-test/", "smart-hospital/", 1)

    def test_alter_reasons_match_edge(self):
        checker = self.MessageChecker()
        _, messages, _, _ = run(definition(), max_ticks=1)
        topic, original = next((t, p) for t, p in messages if "MON-501" in t)
        for catalog, variants in ALTER_VARIANTS.items():
            for variant in variants:
                field = {"remove_field": "vitals", "wrong_type": "sequence", "malformed_field": "run_id"}.get(variant)
                params = {"variant": variant} if field is None else {"variant": variant, "field": field}
                with self.subTest(catalog=catalog, variant=variant):
                    decision = checker.check(self.production(topic), alter_payload(original, params))
                    self.assertFalse(decision.accepted)
                    self.assertEqual(decision.reason.value, alter_expected_reason(variant, field))
        decision = checker.check(self.production(topic), alter_payload(original, {"variant": "remove_field",
                                                                                  "field": "schema_version"}))
        self.assertEqual(decision.reason.value, "unsupported_schema_version")

    def test_events_match_edge_processor(self):
        _, messages, docs, _ = run(GroundTruthAndCountersTest.SCENARIO)
        processor = self.EdgeProcessor()
        results = [processor.process(self.production(t), p) for t, p in messages]
        for event in docs[-1]["events"]:
            with self.subTest(injection=event["injection_id"]):
                expected = event["expected"]
                outcomes = [results[p["order"]] for p in event["published"]]
                if event["action"] == "drop":
                    self.assertEqual(outcomes, [])
                elif event["action"] == "duplicate":
                    self.assertEqual([r.status.value for r in outcomes], ["accepted", "duplicate", "duplicate"])
                    self.assertEqual({r.duplicate_check.value for r in outcomes[1:]}, {"identical_bytes"})
                elif event["action"] == "alter":
                    self.assertEqual((outcomes[0].status.value, outcomes[0].reason.value),
                                     ("rejected", expected["edge_reason"]))
                else:
                    self.assertEqual(outcomes[0].status.value, "accepted")
                    self.assertEqual([e.value for e in outcomes[0].events], expected["edge_events"])
                if expected.get("next_message_of_device") == "sequence_gap":
                    later = [r for r in results if r.device_id == event["device_id"] and r.gap is not None
                             and r.gap.first <= event["sequence"] <= r.gap.last]
                    self.assertTrue(later, "trou attendu non observé")


class ReferenceScenarioTest(unittest.TestCase):
    def test_sc_technique(self):
        data = (support.PROJECT_ROOT / "scenarios" / "sc-technique.json").read_bytes()
        manifest, messages, docs, _ = run(data, patients=3, max_ticks=40)
        self.assertEqual(manifest.scenario["counters"],
                         {"dropped": 2, "duplicated": 2, "altered": 2, "delayed": 1, "reordered": 1, "data_injected": 0})
        final = docs[-1]
        self.assertEqual([e["injection_id"] for e in final["events"]],
                         ["sc-t01-doublon", "sc-t02-perte", "sc-t03-retard", "sc-t01-doublon", "sc-t02-perte",
                          "sc-t04-desordre", "sc-s01-json-invalide", "sc-s02-schema"])
        self.assertTrue(final["invariant"]["satisfied"])
        self.assertTrue(all(t.startswith("smart-hospital-test/") for t, _ in messages))


class CliInjectionTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)

    def cli(self, runs, scenario_path, *extra):
        return main(["--runs-dir", str(runs), "--log-level", "ERROR", "--mode", "synthetic", "--synthetic-patients", "2",
                     "--synthetic-seed", "42", "--max-ticks", "8", "--scenario", str(scenario_path), *extra])

    def test_cli_run_with_injections(self):
        path = self.tmp / "s.json"
        path.write_bytes(GroundTruthAndCountersTest.SCENARIO)
        runs = self.tmp / "runs"
        self.assertEqual(self.cli(runs, path), EXIT_OK)
        manifest = json.loads(next(p for p in runs.glob("*.json") if not p.name.endswith(".scenario.json"))
                              .read_text(encoding="utf-8"))
        truth = json.loads((runs / f"{manifest['run_id']}.scenario.json").read_text(encoding="utf-8"))
        lines = (runs / f"{manifest['run_id']}.messages.jsonl").read_bytes().splitlines()
        self.assertEqual(len(lines), 17)
        self.assertEqual(manifest["scenario"]["counters"], truth["counters"])
        self.assertEqual((truth["status"], len(truth["events"]), truth["invariant"]["satisfied"]), ("final", 5, True))
        for event in truth["events"]:                                              # rang = ligne JSONL
            for entry in event["published"]:
                line = lines[entry["order"]]
                payload = line[line.index(b'"payload":') + len(b'"payload":'):-1]
                self.assertEqual(hashlib.sha256(payload).hexdigest(), entry["sha256"])

    def test_incompatible_scenarios_publish_nothing(self):
        for label, entry in {"appareil absent": injection("p", "T-02", "drop", device="MON-777"),
                             "fenêtre hors du run": injection("p", "T-02", "drop", start=50)}.items():
            with self.subTest(label=label):
                path = self.tmp / f"{label}.json"
                path.write_bytes(definition(entry))
                runs = self.tmp / f"runs-{label}"
                self.assertEqual(self.cli(runs, path), EXIT_INVALID)
                self.assertFalse(runs.exists() and any(runs.iterdir()))

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_device_mismatch_in_every_mode(self):
        path = self.tmp / "s08.json"
        for mode, device, extra in (("synthetic", "MON-501", []), ("replay", "MON-001", ["--replay-patients", "2"]),
                                    ("hybrid", "MON-501", ["--replay-patients", "2", "--synthetic-patients", "1",
                                                           "--synthetic-seed", "1"])):
            with self.subTest(mode=mode):
                path.write_bytes(definition(injection("a", "S-08", "alter", device=device, start=1,
                                                      params={"variant": "device_mismatch"})))
                runs = self.tmp / f"runs-s08-{mode}"
                args = ["--runs-dir", str(runs), "--log-level", "ERROR", "--mode", mode, "--max-ticks", "3",
                        "--scenario", str(path)]
                args += extra if mode != "synthetic" else ["--synthetic-patients", "1", "--synthetic-seed", "1"]
                self.assertEqual(main(args), EXIT_OK)
                manifest = json.loads(next(p for p in runs.glob("*.json") if not p.name.endswith(".scenario.json"))
                                      .read_text(encoding="utf-8"))
                truth = json.loads((runs / f"{manifest['run_id']}.scenario.json").read_text(encoding="utf-8"))
                event = truth["events"][0]
                line = (runs / f"{manifest['run_id']}.messages.jsonl").read_bytes().splitlines()[event["published"][0]["order"]]
                payload = line[line.index(b'"payload":') + len(b'"payload":'):-1]
                self.assertIn(f'"topic":"smart-hospital-test/v2/devices/{device}/vitals"'.encode(), line)
                self.assertEqual(json.loads(payload)["device_id"], "MON-000")
                self.assertEqual(hashlib.sha256(payload).hexdigest(), event["published"][0]["sha256"])

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_replay_and_hybrid_accept_technical_injections(self):
        path = self.tmp / "s.json"
        path.write_bytes(definition(injection("p", "T-02", "drop", device="MON-001", start=1),
                                    injection("d", "T-01", "duplicate", device="MON-002", start=1, params={"copies": 1})))
        for mode, extra in (("replay", ["--replay-patients", "2"]),
                            ("hybrid", ["--replay-patients", "2", "--synthetic-patients", "1", "--synthetic-seed", "1"])):
            with self.subTest(mode=mode):
                runs = self.tmp / f"runs-{mode}"
                code = main(["--runs-dir", str(runs), "--log-level", "ERROR", "--mode", mode, *extra, "--max-ticks", "4",
                             "--scenario", str(path)])
                self.assertEqual(code, EXIT_OK)
                manifest = json.loads(next(p for p in runs.glob("*.json") if not p.name.endswith(".scenario.json"))
                                      .read_text(encoding="utf-8"))
                self.assertEqual((manifest["scenario"]["counters"]["dropped"], manifest["scenario"]["counters"]["duplicated"]),
                                 (1, 1))
                self.assertTrue(manifest["isolation"]["test_mode"])


if __name__ == "__main__":
    unittest.main()
