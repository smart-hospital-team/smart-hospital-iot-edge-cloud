"""Validation du contrat 2.0.0 (étape E2, D93, D150) : version, schéma, motifs stricts, aucun contrôle physiologique."""
from __future__ import annotations

import json
import unittest
from unittest import mock

from edge.config import SCHEMA_PATH
from edge.models import EdgeRejection, Reason, Stage
from edge.tests import fixtures
from edge.validator import ContractValidator, collect_strict_patterns, ecma_regex

VALIDATOR = ContractValidator()     # construit une fois pour tout le module, comme en exécution (D150)


class ContractValidatorTest(unittest.TestCase):
    def assert_valid(self, message: dict):
        VALIDATOR.validate(message)

    def assert_rejected(self, message: dict, reason: Reason, path: str | None = None):
        with self.assertRaises(EdgeRejection) as ctx:
            VALIDATOR.validate(message)
        rejection = ctx.exception.rejection
        self.assertEqual((rejection.reason, rejection.stage), (reason, Stage.CONTRACT), rejection.detail)
        if path is not None:
            self.assertEqual(rejection.path, path)
        return rejection

    # -- messages valides -----------------------------------------------------------------------
    def test_valid_replay_and_synthetic_messages(self):
        for message in (fixtures.replay(), fixtures.replay_partial(), fixtures.replay_time_negative(),
                        fixtures.synthetic()):
            with self.subTest(device=message["device_id"]):
                self.assert_valid(message)

    def test_unusual_physiological_values_are_not_rejected(self):
        """D149 : aucune règle physiologique à l'Edge (RESP = 0, SpO2 83, discordance, null, valeurs extrêmes)."""
        cases = [{"resp_rpm": 0}, {"spo2_pct": 83}, {"hr_bpm": 80, "pulse_bpm": 37},
                 {"hr_bpm": None, "pulse_bpm": None, "resp_rpm": None, "spo2_pct": None},
                 {"hr_bpm": 0, "spo2_pct": 0}, {"hr_bpm": 250, "spo2_pct": 101}, {"resp_rpm": -1}]
        for vitals in cases:
            with self.subTest(vitals=vitals):
                message = fixtures.synthetic()
                message["vitals"].update(vitals)
                self.assert_valid(message)

    # -- version ----------------------------------------------------------------------------------
    def test_wrong_schema_version(self):
        for version in ("1.0.0", "2.0.1", "2.1.0", "3.0.0", "2.0", 2, None, ""):
            with self.subTest(version=version):
                message = fixtures.replay()
                message["schema_version"] = version
                rejection = self.assert_rejected(message, Reason.UNSUPPORTED_SCHEMA_VERSION, "schema_version")
                self.assertIn("2.0.0", rejection.detail)

    def test_missing_schema_version(self):
        message = fixtures.synthetic()
        del message["schema_version"]
        rejection = self.assert_rejected(message, Reason.UNSUPPORTED_SCHEMA_VERSION, "schema_version")
        self.assertIn("absente", rejection.detail)

    # -- schéma ------------------------------------------------------------------------------------
    def test_missing_required_field(self):
        for field in ("message_type", "message_id", "run_id", "device_id", "patient_id", "sequence",
                      "event_time", "sent_time", "vitals", "source", "simulation"):
            with self.subTest(field=field):
                message = fixtures.replay()
                del message[field]
                rejection = self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED)
                self.assertIn(field, rejection.detail)

    def test_missing_nested_field(self):
        message = fixtures.synthetic()
        del message["vitals"]["spo2_pct"]
        self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED, "vitals")

    def test_additional_field_rejected(self):
        for location in ("root", "vitals", "simulation", "source"):
            with self.subTest(location=location):
                message = fixtures.replay()
                (message if location == "root" else message[location])["extra"] = 1
                self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED)

    def test_wrong_types(self):
        cases = [("sequence", "63"), ("sequence", 1.5), ("sequence", -1), ("vitals", None),
                 ("simulation", {"tick": 63, "speed": 0}), ("device_id", 501)]
        for field, value in cases:
            with self.subTest(field=field, value=value):
                message = fixtures.replay()
                message[field] = value
                self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED)
        message = fixtures.synthetic()
        message["vitals"]["hr_bpm"] = "78"
        self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED, "vitals/hr_bpm")
        message = fixtures.synthetic()
        message["vitals"]["hr_bpm"] = 78.5
        self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED, "vitals/hr_bpm")

    def test_invalid_uuid(self):
        cases = [("message_id", "not-a-uuid"), ("message_id", "3272e60f-4797-4ee5-b24b-6e2f4ebe5cb2"),  # v4, pas v5
                 ("run_id", "3f2b8c1a-6d4e-5b7a-9c2d-1e5f7a9b0c3d"),                                    # v5, pas v4
                 ("run_id", "3F2B8C1A-6D4E-4B7A-9C2D-1E5F7A9B0C3D")]                                    # majuscules
        for field, value in cases:
            with self.subTest(field=field, value=value):
                message = fixtures.synthetic()
                message[field] = value
                self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED, field)

    def test_invalid_patterns(self):
        cases = [("device_id", "MON-5011"), ("device_id", "mon-501"), ("patient_id", "Patient_0"),
                 ("patient_id", "patient_1001"), ("event_time", "2026-12-17T10:00:00Z"),
                 ("sent_time", "2026-12-17 10:00:00.005Z"), ("event_time", "2026-12-17T10:00:00.000+00:00")]
        for field, value in cases:
            with self.subTest(field=field, value=value):
                message = fixtures.synthetic()
                message[field] = value
                self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED, field)

    def test_replay_and_synthetic_sources_are_not_mixed(self):
        message = fixtures.synthetic()
        message["source"]["line"] = 2
        self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED)
        message = fixtures.replay()
        message["source"]["kind"] = "synthetic"
        self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED)

    # -- motifs stricts (sémantique ECMA-262) -------------------------------------------------------
    def test_device_id_with_trailing_newline_is_rejected(self):
        """Cas obligatoire du brief J2.5.1-A : jsonschema l'accepte, l'Edge le refuse."""
        message = fixtures.synthetic()
        message["device_id"] = "MON-501\n"
        self.assertTrue(VALIDATOR._validator.is_valid(message))        # limite observée de jsonschema (§ 11.2)
        rejection = self.assert_rejected(message, Reason.STRICT_PATTERN_VALIDATION_FAILED, "device_id")
        self.assertIn("ECMA-262", rejection.detail)

    def test_every_pattern_field_rejects_a_trailing_newline(self):
        """Tout champ à motif suivi d'un saut de ligne est rejeté. Pour message_id et run_id, le contrôle de format
        « uuid » (FormatChecker) le rejette déjà au schéma ; pour les autres champs, dont les horodatages (format
        « date-time » non vérifié sans rfc3339-validator), seul le contrôle strict le rejette."""
        rejected_by_uuid_format = {"message_id", "run_id"}
        for strict in VALIDATOR.strict_patterns:
            with self.subTest(field=strict.dotted):
                message = fixtures.synthetic()
                target = message
                for key in strict.path[:-1]:
                    target = target[key]
                target[strict.path[-1]] = target[strict.path[-1]] + "\n"
                expected = (Reason.SCHEMA_VALIDATION_FAILED if strict.dotted in rejected_by_uuid_format
                            else Reason.STRICT_PATTERN_VALIDATION_FAILED)
                self.assert_rejected(message, expected, "/".join(strict.path))
                if expected is Reason.STRICT_PATTERN_VALIDATION_FAILED:
                    self.assertTrue(VALIDATOR._validator.is_valid(message))   # accepté par jsonschema seul

    def test_strict_check_is_limited_to_pattern_fields(self):
        """Seuls les champs à motif du schéma sont revérifiés ; les autres chaînes relèvent du schéma seul."""
        self.assertEqual([p.dotted for p in VALIDATOR.strict_patterns],
                         ["message_id", "run_id", "device_id", "patient_id", "event_time", "sent_time",
                          "source.generator_version"])
        message = fixtures.replay()
        message["source"]["file"] = "Numerics.csv\n"                     # « const » : refusé par le schéma
        self.assert_rejected(message, Reason.SCHEMA_VALIDATION_FAILED, "source/file")

    def test_ecma_regex_anchors_the_end_of_string(self):
        regex = ecma_regex("^MON-[0-9]{3}$")
        self.assertTrue(regex.search("MON-501"))
        self.assertFalse(regex.search("MON-501\n"))
        self.assertFalse(regex.search(" MON-501"))
        self.assertEqual(ecma_regex(r"^a\$").pattern, r"^a\$")           # « $ » échappé : inchangé

    def test_collect_strict_patterns_follows_refs_and_variants(self):
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        patterns = {p.dotted: p.pattern for p in collect_strict_patterns(schema)}
        self.assertEqual(patterns["device_id"], schema["properties"]["device_id"]["pattern"])
        self.assertEqual(patterns["source.generator_version"],
                         schema["$defs"]["synthetic_source"]["properties"]["generator_version"]["pattern"])

    # -- construction unique ------------------------------------------------------------------------
    def test_validator_is_built_once_and_reused(self):
        with mock.patch("edge.validator.Draft202012Validator") as factory:
            validator = ContractValidator()
            self.assertEqual(factory.call_count, 1)
            for _ in range(10):
                try:
                    validator.validate(fixtures.synthetic())
                except EdgeRejection:
                    pass
            self.assertEqual(factory.call_count, 1)

    def test_shared_schema_file_is_used(self):
        self.assertEqual(VALIDATOR.schema_path, SCHEMA_PATH)
        self.assertEqual(SCHEMA_PATH.parent.name, "schemas")
        self.assertEqual(VALIDATOR.schema["$id"], "urn:smart-hospital:schema:vital-signs:2.0.0")


if __name__ == "__main__":
    unittest.main()
