"""Tests documentaires et de validation du contrat JSON V1 (J2.1).

Aucune dépendance externe : la validation repose sur un contrôle minimal, écrit avec
la bibliothèque standard, limité aux mots-clés JSON Schema réellement utilisés par
schemas/vital_signs_v1.schema.json. test_schema_uses_only_supported_keywords échoue
si le schéma utilise un mot-clé que ce contrôle ne sait pas vérifier. Ce contrôle ne
remplace pas un validateur complet pour le simulateur et l'Edge (choix non tranché).

Exécution :
    python -m unittest discover -s tests -v
"""
from __future__ import annotations

import csv
import json
import re
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_PATH = PROJECT_ROOT / "schemas" / "vital_signs_v1.schema.json"
CONTRACT_DOC = PROJECT_ROOT / "docs" / "contrat_json_v1.md"
DECISION_LOG = PROJECT_ROOT / "docs" / "DECISION_LOG.md"
AUDIT_DOC = PROJECT_ROOT / "reports" / "audit_contrat_json_v1.md"
NUMERICS_CSV = PROJECT_ROOT / "data" / "raw" / "bidmc" / "Numerics.csv"

NAMESPACE_MESSAGE_ID = uuid.UUID("ec3d2514-05b8-5d48-a09c-852cf02c9cf1")
NAMESPACE_NAME = "urn:smart-hospital:message-id"
ROOT_FIELDS = ["schema_version", "message_type", "message_id", "run_id", "device_id", "patient_id",
               "sequence", "event_time", "sent_time", "vitals", "source", "replay"]
VITAL_KEYS = ["hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct"]

SUPPORTED_KEYWORDS = {
    "$schema", "$id", "title", "description", "format",  # annotations
    "type", "const", "pattern", "required", "properties", "additionalProperties",
    "minimum", "exclusiveMinimum",
}


# --------------------------------------------------------------------------- #
# Validateur minimal (sous-ensemble Draft 2020-12)
# --------------------------------------------------------------------------- #
def _is_type(value, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "string":
        return isinstance(value, str)
    if expected == "object":
        return isinstance(value, dict)
    if expected == "integer":  # 2020-12 : nombre à partie fractionnaire nulle
        return (isinstance(value, int) and not isinstance(value, bool)) or (
            isinstance(value, float) and value.is_integer())
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    raise AssertionError(f"type non pris en charge : {expected}")


def _ecma_pattern(pattern: str) -> str:
    # En ECMA-262, '$' n'accepte pas de saut de ligne final, contrairement à Python.
    return pattern[:-1] + r"\Z" if pattern.endswith("$") else pattern


def validate(instance, schema, path="$") -> list[str]:
    """Renvoie la liste des erreurs (vide si l'instance est valide)."""
    errors: list[str] = []
    if "type" in schema:
        types = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(_is_type(instance, t) for t in types):
            return [f"{path}: type {type(instance).__name__} non conforme à {types}"]
    if "const" in schema and not (instance == schema["const"] and type(instance) is type(schema["const"])):
        errors.append(f"{path}: {instance!r} != const {schema['const']!r}")
    if "pattern" in schema and isinstance(instance, str):
        if not re.search(_ecma_pattern(schema["pattern"]), instance):
            errors.append(f"{path}: {instance!r} ne respecte pas {schema['pattern']}")
    if isinstance(instance, (int, float)) and not isinstance(instance, bool):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}: {instance} < minimum {schema['minimum']}")
        if "exclusiveMinimum" in schema and instance <= schema["exclusiveMinimum"]:
            errors.append(f"{path}: {instance} <= exclusiveMinimum {schema['exclusiveMinimum']}")
    if isinstance(instance, dict):
        for key in schema.get("required", []):
            if key not in instance:
                errors.append(f"{path}: clé obligatoire absente : {key}")
        props = schema.get("properties", {})
        for key, value in instance.items():
            if key in props:
                errors.extend(validate(value, props[key], f"{path}.{key}"))
            elif schema.get("additionalProperties") is False:
                errors.append(f"{path}: clé non autorisée : {key}")
    return errors


# --------------------------------------------------------------------------- #
# Utilitaires de lecture des documents
# --------------------------------------------------------------------------- #
def section(text: str, start_heading: str, next_heading_prefix: str) -> str:
    start = text.index(start_heading)
    end = text.index(next_heading_prefix, start + len(start_heading))
    return text[start:end]


def json_blocks(text: str) -> list:
    return [json.loads(b) for b in re.findall(r"```json\n(.*?)\n```", text, flags=re.S)]


def walk_schemas(schema):
    yield schema
    for sub in schema.get("properties", {}).values():
        yield from walk_schemas(sub)


def parse_ts(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


class ContractV1Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        cls.doc = CONTRACT_DOC.read_text(encoding="utf-8")
        cls.examples = json_blocks(section(cls.doc, "## 9. Exemples", "## 10."))
        cls.doc_schema = json_blocks(section(cls.doc, "## 10. JSON Schema", "## 11."))
        cls.valid = cls.examples[0]

    def assertValid(self, instance, schema=None):
        self.assertEqual(validate(instance, schema or self.schema), [])

    def assertInvalid(self, instance, schema=None):
        self.assertNotEqual(validate(instance, schema or self.schema), [])

    def mutated(self, **changes):
        msg = json.loads(json.dumps(self.valid))
        for dotted, value in changes.items():
            target = msg
            *parents, leaf = dotted.split("__")
            for p in parents:
                target = target[p]
            if value is KeyError:
                del target[leaf]
            else:
                target[leaf] = value
        return msg

    # -- Structure du schéma (D44, D50, D53, D57) -----------------------------
    def test_schema_header(self):
        self.assertEqual(self.schema["$schema"], "https://json-schema.org/draft/2020-12/schema")
        self.assertEqual(self.schema["$id"], "urn:smart-hospital:schema:vital-signs:1.0.0")
        self.assertRegex(self.schema["$id"], r"^[a-z][a-z0-9+.-]*:")  # URI absolu
        self.assertEqual(self.schema["properties"]["schema_version"], {"const": "1.0.0"})

    def test_schema_uses_only_supported_keywords(self):
        for sub in walk_schemas(self.schema):
            self.assertLessEqual(set(sub) - SUPPORTED_KEYWORDS, set(), sub)

    def test_additional_properties_false_everywhere(self):
        for sub in walk_schemas(self.schema):
            if sub.get("type") == "object":
                self.assertIs(sub.get("additionalProperties"), False, sub.get("required"))

    def test_root_fields(self):
        self.assertEqual(self.schema["required"], ROOT_FIELDS)
        self.assertEqual(list(self.schema["properties"]), ROOT_FIELDS)
        replay = self.schema["properties"]["replay"]
        self.assertEqual(replay["required"], ["speed"])
        self.assertEqual(list(replay["properties"]), ["speed"])
        self.assertNotIn("loop", json.dumps(self.schema))

    def test_vitals_integer_or_null_without_bounds(self):
        vitals = self.schema["properties"]["vitals"]
        self.assertEqual(vitals["required"], VITAL_KEYS)
        for key in VITAL_KEYS:
            self.assertEqual(vitals["properties"][key], {"type": ["integer", "null"]})

    def test_source_constraints(self):
        src = self.schema["properties"]["source"]["properties"]
        self.assertEqual(src["time_s"], {"type": "integer"})
        self.assertNotIn("maximum", src["sample_index"])
        self.assertEqual(src["sample_index"]["minimum"], 0)

    def test_doc_schema_copy_identical_to_file(self):
        self.assertEqual(len(self.doc_schema), 1)
        self.assertEqual(self.doc_schema[0], self.schema)

    # -- Motifs (D52) ---------------------------------------------------------
    def test_patterns(self):
        p = self.schema["properties"]
        cases = {
            "message_id": (["86e55fe4-073c-5543-a424-66080b0c1c06"],
                           ["86E55FE4-073C-5543-A424-66080B0C1C06", "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
                            "{86e55fe4-073c-5543-a424-66080b0c1c06}", "86e55fe4073c5543a42466080b0c1c06"]),
            "run_id": (["3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d"],
                       ["86e55fe4-073c-5543-a424-66080b0c1c06", "run-20261216-100000",
                        "3f2b8c1a-6d4e-4b7a-7c2d-1e5f7a9b0c3d"]),
            "event_time": (["2026-12-17T10:00:00.000Z"],
                           ["2026-12-17T10:00:00Z", "2026-12-17T10:00:00.000+00:00", "2026-12-17T10:00:00.000000Z",
                            "2026-12-17 10:00:00.000Z", "2026-12-17T10:00:00.000Z\n", "٢٠٢٦-12-17T10:00:00.000Z"]),
            "device_id": (["MON-001", "MON-053"], ["MON-1", "mon-001", "MON-0001"]),
            "patient_id": (["Patient_1", "Patient_53"], ["Patient_01", "Patient_0", "patient_1", "Patient_"]),
        }
        for field, (good, bad) in cases.items():
            for v in good:
                self.assertValid(v, p[field])
            for v in bad:
                self.assertInvalid(v, p[field])
        self.assertEqual(p["event_time"]["pattern"], p["sent_time"]["pattern"])

    # -- Exemples du contrat (§ 9) --------------------------------------------
    def test_doc_examples_are_valid_and_follow_rules(self):
        self.assertEqual(len(self.examples), 3)
        replay_start = parse_ts(re.search(r"`replay_start = ([0-9T:.\-]+Z)`", self.doc).group(1))
        for msg in self.examples:
            self.assertValid(msg)
            src = msg["source"]
            self.assertEqual(msg["sequence"], src["sample_index"])                      # D49
            self.assertEqual(msg["message_id"], str(uuid.uuid5(
                NAMESPACE_MESSAGE_ID, f"{msg['run_id']}:{msg['device_id']}:{msg['sequence']}")))  # D42
            self.assertEqual(parse_ts(msg["event_time"]),
                             replay_start + timedelta(seconds=src["sample_index"]))      # D46
            n = int(msg["patient_id"].split("_")[1])
            self.assertEqual(src["line"], 2 + (n - 1) * 481 + src["sample_index"])
            self.assertEqual(msg["device_id"], f"MON-{n:03d}")                         # sequential_v1

    @unittest.skipUnless(NUMERICS_CSV.exists(), "data/raw non disponible (non versionné)")
    def test_doc_examples_match_source_lines(self):
        lines = NUMERICS_CSV.read_text(encoding="ascii").splitlines()
        for msg in self.examples:
            pid, time_s, *values = lines[msg["source"]["line"] - 1].split(",")
            self.assertEqual(pid, msg["patient_id"])
            self.assertEqual(int(time_s), msg["source"]["time_s"])
            expected = [int(float(v)) if v else None for v in values]
            self.assertEqual([msg["vitals"][k] for k in VITAL_KEYS], expected)

    # -- Cas limites (D13, D41, D44, D50, D53) --------------------------------
    def test_accepts_original_anomalies(self):
        self.assertValid(self.mutated(source__time_s=-1))
        self.assertValid(self.mutated(vitals__resp_rpm=0))
        self.assertValid(self.mutated(vitals__hr_bpm=None, vitals__pulse_bpm=None,
                                      vitals__resp_rpm=None, vitals__spo2_pct=None))
        self.assertValid(self.mutated(vitals__pulse_bpm=37, vitals__spo2_pct=83))
        self.assertValid(self.mutated(vitals__spo2_pct=101))   # pas de borne clinique
        self.assertValid(self.mutated(source__sample_index=10_000))

    def test_rejects_contract_violations(self):
        violations = {
            "clé vitals absente": self.mutated(vitals__spo2_pct=KeyError),
            "patient_id absent": self.mutated(patient_id=KeyError),
            "run_id absent": self.mutated(run_id=KeyError),
            "replay.loop présent": self.mutated(replay__loop=0),
            "run_id sous replay": self.mutated(replay__run_id=self.valid["run_id"]),
            "clé racine en trop": self.mutated(age=88),
            "schema_version 1.0.1": self.mutated(schema_version="1.0.1"),
            "mesure en texte": self.mutated(vitals__hr_bpm="94"),
            "mesure décimale": self.mutated(vitals__hr_bpm=94.5),
            "mesure booléenne": self.mutated(vitals__hr_bpm=True),
            "sequence négative": self.mutated(sequence=-1),
            "speed nulle": self.mutated(replay__speed=0),
            "dataset inconnu": self.mutated(source__dataset="OTHER"),
            "line < 2": self.mutated(source__line=1),
        }
        for label, msg in violations.items():
            with self.subTest(label):
                self.assertInvalid(msg)

    # -- Données sources entièrement acceptées (D07, D10, D50) ---------------
    @unittest.skipUnless(NUMERICS_CSV.exists(), "data/raw non disponible (non versionné)")
    def test_all_source_rows_accepted_without_filtering(self):
        vitals_schema = self.schema["properties"]["vitals"]
        source_schema = self.schema["properties"]["source"]
        nulls = dict.fromkeys(VITAL_KEYS, 0)
        rank: dict[str, int] = {}
        with NUMERICS_CSV.open(newline="", encoding="ascii") as f:
            reader = csv.reader(f)
            next(reader)
            count = 0
            for line_no, (pid, time_s, *values) in enumerate(reader, start=2):
                self.assertTrue(all(v == "" or float(v).is_integer() for v in values), line_no)
                vitals = {k: (int(float(v)) if v != "" else None) for k, v in zip(VITAL_KEYS, values)}
                for k, v in vitals.items():
                    nulls[k] += v is None
                idx = rank.get(pid, 0)
                rank[pid] = idx + 1
                source = {"dataset": "BIDMC", "file": "Numerics.csv", "line": line_no,
                          "time_s": int(time_s), "sample_index": idx}
                self.assertEqual(validate(vitals, vitals_schema), [], line_no)
                self.assertEqual(validate(source, source_schema), [], line_no)
                self.assertValid(pid, self.schema["properties"]["patient_id"])
                count += 1
        self.assertEqual(count, 25_493)
        self.assertEqual(nulls, {"hr_bpm": 4, "pulse_bpm": 128, "resp_rpm": 153, "spo2_pct": 128})
        self.assertEqual(set(rank.values()), {481})

    # -- UUID v5 (D42) --------------------------------------------------------
    def test_namespace_constant_is_reproducible_and_documented(self):
        self.assertEqual(uuid.uuid5(uuid.NAMESPACE_URL, NAMESPACE_NAME), NAMESPACE_MESSAGE_ID)
        for path in (CONTRACT_DOC, DECISION_LOG, AUDIT_DOC):
            self.assertIn(str(NAMESPACE_MESSAGE_ID), path.read_text(encoding="utf-8"), path.name)
        self.assertIn(NAMESPACE_NAME, self.doc)

    def test_doc_uuid_test_vectors(self):
        run_id = "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d"
        vectors = re.findall(r"\| (MON-\d{3}) \| (\d+) \| `([0-9a-f-]{36})` \|", self.doc)
        self.assertGreaterEqual(len(vectors), 5)
        for device_id, seq, expected in vectors:
            self.assertEqual(str(uuid.uuid5(NAMESPACE_MESSAGE_ID, f"{run_id}:{device_id}:{seq}")), expected)

    # -- Journal des décisions ------------------------------------------------
    def test_decision_log_ids_unique_and_contiguous(self):
        # D100 et suivants ont trois chiffres (J2.4.1-B) : le motif accepte 2 ou 3 chiffres.
        ids = re.findall(r"^\| (D\d{2,3}) \|", DECISION_LOG.read_text(encoding="utf-8"), flags=re.M)
        self.assertEqual(ids, [f"D{n:02d}" for n in range(1, 117)])


if __name__ == "__main__":
    unittest.main()
