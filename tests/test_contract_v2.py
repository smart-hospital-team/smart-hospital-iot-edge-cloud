"""Contrat JSON 2.0.0 (D89 à D96) : schéma, document, exemples, règles d'identifiants et de temps.

Validation officielle par jsonschema (Draft202012Validator, D64) sur le véritable fichier
schemas/vital_signs_v2.schema.json. Le schéma utilise oneOf, $ref et $defs, que le validateur
minimal de test_contract_v1.py (archive V1) ne prend pas en charge.
"""
from __future__ import annotations

import copy
import json
import re
import unittest
import uuid
from datetime import timedelta

import support
from simulator.contract import (MESSAGE_TYPE, NAMESPACE_MESSAGE_ID, SCHEMA_VERSION, SOURCE_KIND_REPLAY,
                                SOURCE_KIND_SYNTHETIC, SYNTHETIC_GENERATOR, RunContext, build_message, event_time,
                                message_id, parse_utc_ms, serialize, topic_for)
from simulator.source import SourceSample

ROOT_ORDER = ["schema_version", "message_type", "message_id", "run_id", "device_id", "patient_id", "sequence",
              "event_time", "sent_time", "vitals", "source", "simulation"]
VITAL_KEYS = ["hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct"]
REPLAY_SOURCE_ORDER = ["kind", "dataset", "file", "line", "time_s", "sample_index"]
SYNTHETIC_SOURCE_ORDER = ["kind", "generator", "generator_version"]
SIMULATION_ORDER = ["tick", "speed"]
SHARED_WITH_V1 = ["message_type", "message_id", "run_id", "device_id", "patient_id", "sequence", "event_time",
                  "sent_time", "vitals"]
RUN_ID = support.EXAMPLE_RUN_ID
REPLAY_START = support.EXAMPLE_REPLAY_START
# Échantillon construit en mémoire (aucune lecture de data/raw) : Patient_2, première ligne.
SAMPLE = SourceSample("Patient_2", 0, 0, 483, 80, 79, 15, 98)


def ecma_full_match(pattern: str, value: str) -> bool:
    """Sémantique ECMA-262 d'un motif ancré : en Python, '$' accepte aussi un saut de ligne final.

    jsonschema (Python) applique re.search tel quel : il accepte "MON-001\\n" ou un horodatage suivi
    de "\\n", comme pour le schéma V1 (même motif). Un validateur conforme ECMA-262 les refuse ; on
    vérifie donc cette sémantique explicitement, comme le fait test_contract_v1._ecma_pattern.
    """
    anchored = pattern[:-1] + r"\Z" if pattern.endswith("$") else pattern
    return re.search(anchored, value) is not None


def mutated(msg: dict, path: str, value) -> dict:
    """Copie de msg où le champ path (a.b.c) prend value, ou est supprimé si value is KeyError."""
    out = copy.deepcopy(msg)
    *parents, leaf = path.split(".")
    target = out
    for p in parents:
        target = target[p]
    if value is KeyError:
        del target[leaf]
    else:
        target[leaf] = value
    return out


def all_object_schemas(node, path="#"):
    """Parcourt le schéma et renvoie (chemin, sous-schéma) pour chaque objet décrit par "properties"."""
    if isinstance(node, dict):
        if "properties" in node:
            yield path, node
        for key, child in node.items():
            yield from all_object_schemas(child, f"{path}/{key}")
    elif isinstance(node, list):
        for i, child in enumerate(node):
            yield from all_object_schemas(child, f"{path}/{i}")


class SchemaFileTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = json.loads(support.SCHEMA_PATH.read_text(encoding="utf-8"))
        cls.v1 = json.loads(support.SCHEMA_V1_PATH.read_text(encoding="utf-8"))

    def test_header(self):
        from jsonschema import Draft202012Validator
        Draft202012Validator.check_schema(self.schema)
        self.assertEqual(self.schema["$schema"], "https://json-schema.org/draft/2020-12/schema")
        self.assertEqual(self.schema["$id"], "urn:smart-hospital:schema:vital-signs:2.0.0")
        self.assertEqual(self.schema["properties"]["schema_version"], {"const": "2.0.0"})
        self.assertEqual(SCHEMA_VERSION, "2.0.0")

    def test_required_root_fields(self):
        self.assertEqual(self.schema["required"], ROOT_ORDER)
        self.assertEqual(list(self.schema["properties"]), ROOT_ORDER)

    def test_additional_properties_false_everywhere(self):
        objects = list(all_object_schemas(self.schema))
        self.assertEqual(len(objects), 5)          # racine, vitals, simulation, replay_source, synthetic_source
        for path, node in objects:
            with self.subTest(path=path):
                self.assertIs(node.get("additionalProperties"), False)
                self.assertEqual(set(node["required"]), set(node["properties"]))   # tout est obligatoire

    def test_source_is_a_strict_discriminated_union(self):
        self.assertEqual(self.schema["properties"]["source"],
                         {"oneOf": [{"$ref": "#/$defs/replay_source"}, {"$ref": "#/$defs/synthetic_source"}]})
        replay, synthetic = self.schema["$defs"]["replay_source"], self.schema["$defs"]["synthetic_source"]
        self.assertEqual(replay["required"], REPLAY_SOURCE_ORDER)
        self.assertEqual(synthetic["required"], SYNTHETIC_SOURCE_ORDER)
        self.assertEqual(replay["properties"]["kind"], {"const": SOURCE_KIND_REPLAY})
        self.assertEqual(synthetic["properties"]["kind"], {"const": SOURCE_KIND_SYNTHETIC})
        self.assertEqual(synthetic["properties"]["generator"], {"const": SYNTHETIC_GENERATOR})
        self.assertTrue(set(replay["properties"]).isdisjoint(set(synthetic["properties"]) - {"kind"}))
        # Les champs BIDMC sont ceux du V1, à l'identique (D90).
        v1_source = self.v1["properties"]["source"]["properties"]
        self.assertEqual({k: v for k, v in replay["properties"].items() if k != "kind"}, v1_source)

    def test_simulation_block(self):
        self.assertEqual(self.schema["properties"]["simulation"]["required"], SIMULATION_ORDER)
        self.assertEqual(self.schema["properties"]["simulation"]["properties"],
                         {"tick": {"type": "integer", "minimum": 0},
                          "speed": {"type": "number", "exclusiveMinimum": 0}})
        self.assertEqual(self.schema["properties"]["simulation"]["properties"]["speed"],
                         self.v1["properties"]["replay"]["properties"]["speed"])     # D45 : même règle
        self.assertNotIn("replay", self.schema["properties"])

    def test_other_fields_identical_to_v1(self):
        for field in SHARED_WITH_V1:
            with self.subTest(field=field):
                self.assertEqual(self.schema["properties"][field], self.v1["properties"][field])


class ValidationTest(unittest.TestCase):
    """Cas acceptés et refusés par le validateur officiel, à partir des exemples du contrat."""

    @classmethod
    def setUpClass(cls):
        cls.validator = support.schema_validator()
        cls.v1_validator = support.schema_validator(support.SCHEMA_V1_PATH)
        examples = support.contract_examples()
        cls.replay = next(e for e in examples if e["source"]["kind"] == "replay")
        cls.synthetic = next(e for e in examples if e["source"]["kind"] == "synthetic")

    def errors(self, msg) -> list[str]:
        return [e.message for e in self.validator.iter_errors(msg)]

    def assert_rejected(self, msg, label):
        with self.subTest(rejected=label):
            self.assertNotEqual(self.errors(msg), [], label)

    def assert_accepted(self, msg, label):
        with self.subTest(accepted=label):
            self.assertEqual(self.errors(msg), [], label)

    def test_valid_replay_and_synthetic_messages(self):
        self.assert_accepted(self.replay, "Replay")
        self.assert_accepted(self.synthetic, "Synthetic")

    def test_wrong_version_rejected(self):
        for base in (self.replay, self.synthetic):
            for v in ("1.0.0", "2.0.1", "2.1.0", "2.0", 2, None):
                self.assert_rejected(mutated(base, "schema_version", v), f"schema_version={v!r}")
        self.assert_rejected(mutated(self.replay, "message_type", "vitals"), "message_type")

    def test_unknown_fields_rejected(self):
        for base in (self.replay, self.synthetic):
            for path in ("age", "vitals.temp_c", "simulation.loop", "source.extra"):
                self.assert_rejected(mutated(base, path, 1), f"champ inconnu {path}")
            self.assert_rejected(mutated(base, "replay", {"speed": 1.0}), "ancien bloc replay")

    def test_replay_fields_rejected_in_synthetic_source(self):
        for field, value in (("dataset", "BIDMC"), ("file", "Numerics.csv"), ("line", 2), ("time_s", 0),
                             ("sample_index", 0)):
            self.assert_rejected(mutated(self.synthetic, f"source.{field}", value), f"synthetic + {field}")
        self.assert_rejected(mutated(self.synthetic, "source.kind", "replay"), "kind replay sur source synthétique")

    def test_synthetic_fields_rejected_in_replay_source(self):
        for field, value in (("generator", SYNTHETIC_GENERATOR), ("generator_version", "1.0.0")):
            self.assert_rejected(mutated(self.replay, f"source.{field}", value), f"replay + {field}")
        self.assert_rejected(mutated(self.replay, "source.kind", "synthetic"), "kind synthetic sur source Replay")

    def test_kind_and_generator_values(self):
        for base in (self.replay, self.synthetic):
            for kind in (KeyError, "bidmc", "REPLAY", "", None):
                self.assert_rejected(mutated(base, "source.kind", kind), f"kind={kind!r}")
        for generator in ("other", "smart-hospital-synthetic ", ""):
            self.assert_rejected(mutated(self.synthetic, "source.generator", generator), f"generator={generator!r}")
        for version in ("1.0", "v1.0.0", "01.0.0", "1.0.0-beta", "1.0.0.0", 1):
            self.assert_rejected(mutated(self.synthetic, "source.generator_version", version), f"version={version!r}")
        for version in ("0.1.0", "1.0.0", "10.20.30"):
            self.assert_accepted(mutated(self.synthetic, "source.generator_version", version), f"version={version}")

    def test_missing_required_fields_rejected(self):
        for field in ROOT_ORDER:
            self.assert_rejected(mutated(self.replay, field, KeyError), f"racine sans {field}")
        for field in VITAL_KEYS:
            self.assert_rejected(mutated(self.replay, f"vitals.{field}", KeyError), f"vitals sans {field}")
        for field in SIMULATION_ORDER:
            self.assert_rejected(mutated(self.replay, f"simulation.{field}", KeyError), f"simulation sans {field}")
        for field in REPLAY_SOURCE_ORDER:
            self.assert_rejected(mutated(self.replay, f"source.{field}", KeyError), f"source Replay sans {field}")
        for field in SYNTHETIC_SOURCE_ORDER:
            self.assert_rejected(mutated(self.synthetic, f"source.{field}", KeyError), f"source Synthetic sans {field}")

    def test_timestamps(self):
        for field in ("event_time", "sent_time"):
            self.assert_accepted(mutated(self.replay, field, "2026-12-17T10:00:00.000Z"), field)
            for bad in ("2026-12-17T10:00:00Z", "2026-12-17T10:00:00.000+00:00", "2026-12-17T10:00:00.000000Z",
                        "2026-12-17 10:00:00.000Z", "2026-12-17T10:00:00.000z",
                        "٢٠٢٦-12-17T10:00:00.000Z", 1766052000):
                self.assert_rejected(mutated(self.replay, field, bad), f"{field}={bad!r}")

    def test_patterns_reject_trailing_newline_with_ecma_semantics(self):
        """Saut de ligne final : refusé selon ECMA-262 (limite de jsonschema en Python, § 11.2 du contrat)."""
        props = json.loads(support.SCHEMA_PATH.read_text(encoding="utf-8"))
        cases = [(props["properties"]["event_time"]["pattern"], "2026-12-17T10:00:00.000Z"),
                 (props["properties"]["sent_time"]["pattern"], "2026-12-17T10:00:00.000Z"),
                 (props["properties"]["device_id"]["pattern"], "MON-501"),
                 (props["properties"]["patient_id"]["pattern"], "Patient_1001"),
                 (props["$defs"]["synthetic_source"]["properties"]["generator_version"]["pattern"], "1.0.0")]
        for pattern, good in cases:
            with self.subTest(pattern=pattern):
                self.assertTrue(ecma_full_match(pattern, good))
                self.assertFalse(ecma_full_match(pattern, good + "\n"))
                self.assertFalse(ecma_full_match(pattern, " " + good))

    def test_vitals_are_integer_or_null_without_bounds(self):
        for base in (self.replay, self.synthetic):
            for value in (None, 0, -1, 250, 100):
                self.assert_accepted(mutated(base, "vitals.hr_bpm", value), f"hr_bpm={value!r}")
            for value in ("94", 94.5, True, [], {}):
                self.assert_rejected(mutated(base, "vitals.hr_bpm", value), f"hr_bpm={value!r}")

    def test_simulation_tick_and_speed(self):
        for tick in (0, 1, 481, 10**9):
            self.assert_accepted(mutated(self.replay, "simulation.tick", tick), f"tick={tick}")
        for tick in (-1, 1.5, "481", None, True):
            self.assert_rejected(mutated(self.replay, "simulation.tick", tick), f"tick={tick!r}")
        for speed in (0.5, 1.0, 10.0, 1000):
            self.assert_accepted(mutated(self.replay, "simulation.speed", speed), f"speed={speed}")
        for speed in (0, -1.0, "1.0", None, True):
            self.assert_rejected(mutated(self.replay, "simulation.speed", speed), f"speed={speed!r}")

    def test_integer_valued_float_is_accepted_by_schema_only(self):
        """Draft 2020-12 : 481.0 est un integer. La forme entière relève de la sérialisation (§ 11.2)."""
        self.assert_accepted(mutated(self.replay, "simulation.tick", 63.0), "tick=63.0 (schéma seul)")

    def test_identifier_patterns(self):
        for field, bad in (("device_id", "SYN-001"), ("device_id", "MON-1"), ("patient_id", "Patient_01"),
                           ("run_id", "86e55fe4-073c-5543-a424-66080b0c1c06"), ("message_id", str(uuid.uuid4()))):
            self.assert_rejected(mutated(self.synthetic, field, bad), f"{field}={bad}")

    def test_versions_are_mutually_exclusive(self):
        """Le schéma V1 refuse les messages 2.0.0, et le schéma 2.0.0 refuse les messages V1 (D89, D93)."""
        for msg in (self.replay, self.synthetic):
            self.assertNotEqual(list(self.v1_validator.iter_errors(msg)), [])
        for v1 in support.contract_examples(support.CONTRACT_V1_DOC):
            self.assertEqual(list(self.v1_validator.iter_errors(v1)), [])
            self.assertNotEqual(self.errors(v1), [])


class ContractDocTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc = support.CONTRACT_DOC.read_text(encoding="utf-8")
        cls.schema = json.loads(support.SCHEMA_PATH.read_text(encoding="utf-8"))
        cls.examples = support.contract_examples()
        cls.validator = support.schema_validator()
        cls.replay_start = parse_utc_ms(re.search(r"`replay_start = ([0-9T:.\-]+Z)`", cls.doc).group(1))

    def test_header_and_namespace(self):
        self.assertIn("| **Version du contrat** | `2.0.0` |", self.doc)
        self.assertIn(str(NAMESPACE_MESSAGE_ID), self.doc)
        self.assertIn("urn:smart-hospital:message-id", self.doc)
        self.assertEqual(self.replay_start, REPLAY_START)

    def test_doc_schema_copy_identical_to_file(self):
        start = self.doc.index("## 10. JSON Schema")
        section = self.doc[start:self.doc.index("## 11.", start)]
        blocks = re.findall(r"```json\n(.*?)\n```", section, flags=re.S)
        self.assertEqual(len(blocks), 1)
        self.assertEqual(json.loads(blocks[0]), self.schema)

    def test_examples_inventory(self):
        kinds = [e["source"]["kind"] for e in self.examples]
        self.assertEqual(kinds, ["replay"] * 4 + ["synthetic", "replay", "synthetic"])
        for e in self.examples:
            with self.subTest(device=e["device_id"], tick=e["simulation"]["tick"]):
                self.assertEqual(list(self.validator.iter_errors(e)), [])
                self.assertEqual(list(e), ROOT_ORDER)                                     # ordre d'émission
                self.assertEqual(list(e["vitals"]), VITAL_KEYS)
                self.assertEqual(list(e["simulation"]), SIMULATION_ORDER)
                order = REPLAY_SOURCE_ORDER if e["source"]["kind"] == "replay" else SYNTHETIC_SOURCE_ORDER
                self.assertEqual(list(e["source"]), order)

    def test_examples_follow_identifier_and_time_rules(self):
        for e in self.examples:
            with self.subTest(device=e["device_id"], tick=e["simulation"]["tick"]):
                tick, seq = e["simulation"]["tick"], e["sequence"]
                self.assertEqual(e["message_id"], str(uuid.uuid5(
                    NAMESPACE_MESSAGE_ID, f"{e['run_id']}:{e['device_id']}:{seq}")))                    # D42
                self.assertEqual(parse_utc_ms(e["event_time"]), self.replay_start + timedelta(seconds=tick))  # D91
                self.assertLessEqual(seq, tick)
                self.assertEqual(e["run_id"], RUN_ID)
                self.assertEqual(e["simulation"]["speed"], 1.0)
                n = int(e["patient_id"].split("_")[1])
                if e["source"]["kind"] == "replay":
                    src = e["source"]
                    self.assertEqual(e["device_id"], f"MON-{n:03d}")                       # sequential_v1
                    self.assertEqual(src["line"], 2 + (n - 1) * 481 + src["sample_index"])
                    self.assertEqual(src["sample_index"], tick % 481)                      # i = tick mod L
                else:
                    k_s = n - 1000                                                        # D94
                    self.assertGreaterEqual(k_s, 1)
                    self.assertEqual(e["device_id"], f"MON-{500 + k_s:03d}")
                    self.assertEqual(seq, tick)                                           # un message par tick
                    self.assertEqual(e["source"]["generator"], SYNTHETIC_GENERATOR)

    def test_single_pass_examples_have_equal_tick_sequence_and_sample_index(self):
        single = [e for e in self.examples if e["source"]["kind"] == "replay" and e["simulation"]["tick"] < 481]
        self.assertEqual(len(single), 4)
        for e in single:
            self.assertTrue(e["simulation"]["tick"] == e["sequence"] == e["source"]["sample_index"])

    def test_loop_example_distinguishes_tick_sequence_and_sample_index(self):
        (loop,) = [e for e in self.examples if e["simulation"]["tick"] >= 481]
        self.assertEqual((loop["simulation"]["tick"], loop["sequence"], loop["source"]["sample_index"]), (481, 481, 0))
        first = self.examples[0]
        self.assertEqual(loop["source"], first["source"])                  # même ligne rejouée
        self.assertNotEqual(loop["message_id"], first["message_id"])        # pas un doublon

    def test_hybrid_example_documents_coexistence(self):
        replay, synthetic = self.examples[-2:]
        self.assertEqual((replay["source"]["kind"], synthetic["source"]["kind"]), ("replay", "synthetic"))
        self.assertEqual(replay["run_id"], synthetic["run_id"])
        self.assertEqual(replay["simulation"], synthetic["simulation"])
        self.assertEqual(replay["event_time"], synthetic["event_time"])
        self.assertEqual(replay["schema_version"], synthetic["schema_version"])
        self.assertNotEqual(replay["device_id"], synthetic["device_id"])
        self.assertNotEqual(replay["message_id"], synthetic["message_id"])
        self.assertTrue({"dataset", "file", "line", "time_s", "sample_index"}.isdisjoint(synthetic["source"]))

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_replay_examples_match_source_lines(self):
        lines = support.NUMERICS_CSV.read_text(encoding="ascii").splitlines()
        for e in (x for x in self.examples if x["source"]["kind"] == "replay"):
            with self.subTest(line=e["source"]["line"]):
                pid, time_s, *values = lines[e["source"]["line"] - 1].split(",")
                self.assertEqual((pid, int(time_s)), (e["patient_id"], e["source"]["time_s"]))
                self.assertEqual([e["vitals"][k] for k in VITAL_KEYS], [int(float(v)) if v else None for v in values])

    def test_doc_uuid_test_vectors(self):
        vectors = re.findall(r"\| (MON-\d{3}) \| (\d+) \| `([0-9a-f-]{36})` \|", self.doc)
        self.assertGreaterEqual(len(vectors), 13)
        for device_id, seq, expected in vectors:
            self.assertEqual(message_id(RUN_ID, device_id, int(seq)), expected)

    def test_v1_examples_keep_their_message_id(self):
        v1 = support.contract_examples(support.CONTRACT_V1_DOC)
        self.assertEqual([e["message_id"] for e in v1], [e["message_id"] for e in self.examples[:3]])


class BuilderV2Test(unittest.TestCase):
    """Constructeur 2.0.0 : tick obligatoire, grandeurs distinctes, ordre et forme déterministes."""

    def setUp(self):
        self.ctx = RunContext(RUN_ID, REPLAY_START, 1.0)

    def build(self, sequence, tick, sample=SAMPLE, ctx=None):
        return build_message(ctx or self.ctx, "MON-002", sample, sequence, tick=tick,
                             sent_time=REPLAY_START + timedelta(milliseconds=4))

    def test_tick_is_mandatory_and_validated(self):
        with self.assertRaises(TypeError):
            build_message(self.ctx, "MON-002", SAMPLE, 0, sent_time=REPLAY_START)      # pas de tick
        with self.assertRaises(TypeError):
            build_message(self.ctx, "MON-002", SAMPLE, 0, 0, REPLAY_START)             # tick nommé obligatoire
        for bad in (None, -1, 1.0, "0", True):
            with self.subTest(tick=bad), self.assertRaises(ValueError):
                self.build(0, bad)
        for bad in (-1, 1.0, None, True):
            with self.subTest(sequence=bad), self.assertRaises(ValueError):
                self.build(bad, 0)

    def test_tick_sequence_and_sample_index_land_in_their_own_fields(self):
        """Cas d'un enregistrement court en boucle : tick 3, sequence 2, sample_index 0 (D91)."""
        msg = self.build(sequence=2, tick=3)
        self.assertEqual((msg["simulation"]["tick"], msg["sequence"], msg["source"]["sample_index"]), (3, 2, 0))
        self.assertEqual(msg["message_id"], message_id(RUN_ID, "MON-002", 2))              # sequence, pas tick
        self.assertNotEqual(msg["message_id"], message_id(RUN_ID, "MON-002", 3))
        self.assertEqual(parse_utc_ms(msg["event_time"]), REPLAY_START + timedelta(seconds=3))  # tick, pas sequence
        self.assertEqual((msg["source"]["line"], msg["source"]["time_s"]), (483, 0))        # ligne source intacte
        self.assertEqual(list(support.schema_validator().iter_errors(msg)), [])

    def test_event_time_depends_on_tick_only(self):
        for speed in (1.0, 10.0):
            ctx = RunContext(RUN_ID, REPLAY_START, speed)
            for tick in (0, 1, 481, 3600):
                msg = self.build(0, tick, ctx=ctx)
                self.assertEqual(parse_utc_ms(msg["event_time"]) - REPLAY_START, timedelta(seconds=tick))
                self.assertEqual(event_time(REPLAY_START, tick), parse_utc_ms(msg["event_time"]))
        late = SourceSample("Patient_23", -1, 0, 10584, 63, 63, 18, 97)                    # time_s ignoré
        self.assertEqual(self.build(0, 5, sample=late)["event_time"], "2026-12-17T10:00:05.000Z")

    def test_deterministic_key_order_and_integer_serialization(self):
        msg = self.build(sequence=481, tick=481)
        self.assertEqual(list(msg), ROOT_ORDER)
        self.assertEqual(list(msg["source"]), REPLAY_SOURCE_ORDER)
        self.assertEqual(list(msg["simulation"]), SIMULATION_ORDER)
        self.assertEqual((msg["schema_version"], msg["message_type"], msg["source"]["kind"]),
                         ("2.0.0", MESSAGE_TYPE, SOURCE_KIND_REPLAY))
        payload = serialize(msg)
        self.assertEqual(payload, serialize(self.build(sequence=481, tick=481)))           # octets stables
        self.assertIn(b'"sequence":481,', payload)
        self.assertIn(b'"simulation":{"tick":481,"speed":1.0}}', payload)                  # tick entier, fin du message
        self.assertNotIn(b"481.0", payload)
        vitals_segment = payload.split(b'"vitals":{', 1)[1].split(b"}", 1)[0]
        self.assertNotIn(b".", vitals_segment)

    def test_topics_v2(self):
        self.assertEqual(topic_for("MON-501", test_mode=False), "smart-hospital/v2/devices/MON-501/vitals")
        self.assertEqual(topic_for("MON-501", test_mode=True), "smart-hospital-test/v2/devices/MON-501/vitals")

    def test_message_ids_unique_across_replay_and_synthetic_devices(self):
        """Appareils disjoints (D94) : aucun message_id commun entre 53 flux Replay et 7 flux Synthetic."""
        replay = {message_id(RUN_ID, f"MON-{n:03d}", s) for n in range(1, 54) for s in range(481)}
        synthetic = {message_id(RUN_ID, f"MON-{500 + k:03d}", s) for k in range(1, 8) for s in range(481)}
        self.assertEqual((len(replay), len(synthetic)), (25_493, 3_367))
        self.assertTrue(replay.isdisjoint(synthetic))


class ProjectionV1Test(unittest.TestCase):
    """Conversion d'un message Replay 2.0.0 vers sa représentation V1 historique (D95)."""

    @classmethod
    def setUpClass(cls):
        cls.v2 = support.contract_examples()
        cls.v1 = support.contract_examples(support.CONTRACT_V1_DOC)
        cls.v1_validator = support.schema_validator(support.SCHEMA_V1_PATH)

    def test_v2_examples_project_exactly_to_v1_examples(self):
        for v2, v1 in zip(self.v2[:3], self.v1):
            with self.subTest(device=v2["device_id"]):
                topic, payload = support.project_v1(topic_for(v2["device_id"], test_mode=False), support.compact(v2))
                self.assertEqual(payload, support.compact(v1))
                self.assertEqual(topic, f"smart-hospital/v1/devices/{v1['device_id']}/vitals")
                self.assertEqual(list(self.v1_validator.iter_errors(json.loads(payload))), [])

    def test_projection_keeps_test_root(self):
        topic, _ = support.project_v1(topic_for("MON-023", test_mode=True), support.compact(self.v2[0]))
        self.assertEqual(topic, "smart-hospital-test/v1/devices/MON-023/vitals")

    def test_projection_refuses_messages_without_v1_equivalent(self):
        loop, synthetic = self.v2[3], self.v2[4]
        cases = [("boucle", topic_for(loop["device_id"], test_mode=False), loop),
                 ("synthetic", topic_for(synthetic["device_id"], test_mode=False), synthetic),
                 ("topic v1", "smart-hospital/v1/devices/MON-023/vitals", self.v2[0]),
                 ("topic d'un autre appareil", topic_for("MON-024", test_mode=False), self.v2[0]),
                 ("message V1", topic_for("MON-023", test_mode=False), self.v1[0])]
        for label, topic, msg in cases:
            with self.subTest(case=label), self.assertRaises((ValueError, KeyError)):
                support.project_v1(topic, support.compact(msg))


if __name__ == "__main__":
    unittest.main()
