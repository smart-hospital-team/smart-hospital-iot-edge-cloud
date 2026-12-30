"""Topics de production v2 et cohérence avec device_id (étapes E0 et E3), et enchaînement complet."""
from __future__ import annotations

import unittest

from edge.checker import MessageChecker
from edge.models import Reason, Stage
from edge.tests import fixtures
from edge.topics import production_topic_device

CHECKER = MessageChecker()


class TopicTest(unittest.TestCase):
    def test_valid_production_topic(self):
        self.assertEqual(production_topic_device("smart-hospital/v2/devices/MON-501/vitals"), "MON-501")

    def test_consistent_device_id_is_accepted(self):
        for message in (fixtures.replay(), fixtures.synthetic()):
            with self.subTest(device=message["device_id"]):
                decision = CHECKER.check(fixtures.topic_for(message), fixtures.payload(message))
                self.assertTrue(decision.accepted, decision.rejection)
                self.assertEqual(decision.message, message)
                self.assertIsNone(decision.reason)

    def test_inconsistent_device_id_is_rejected(self):
        message = fixtures.synthetic()
        decision = CHECKER.check(fixtures.topic_for("MON-502"), fixtures.payload(message))
        self.assertFalse(decision.accepted)
        self.assertEqual((decision.reason, decision.rejection.stage, decision.rejection.path),
                         (Reason.TOPIC_DEVICE_MISMATCH, Stage.CONSISTENCY, "device_id"))
        self.assertIsNone(decision.message)

    def test_invalid_topics(self):
        message = fixtures.synthetic()
        for topic in ("", "smart-hospital/v2/devices/MON-501", "smart-hospital/v1/devices/MON-501/vitals",
                      "smart-hospital/v3/devices/MON-501/vitals", "smart-hospital/v2/devices/+/vitals",
                      "smart-hospital/v2/devices/#", "smart-hospital/v2/devices/MON-501/vitals/extra",
                      "smart-hospital/v2/devices//vitals", "/smart-hospital/v2/devices/MON-501/vitals",
                      "smart-hospital/v2/devices/MON-501/vitals\n", "other/v2/devices/MON-501/vitals"):
            with self.subTest(topic=topic):
                decision = CHECKER.check(topic, fixtures.payload(message))
                self.assertEqual((decision.reason, decision.rejection.stage), (Reason.INVALID_TOPIC, Stage.TOPIC))

    def test_test_topic_presented_as_production(self):
        message = fixtures.synthetic()
        decision = CHECKER.check("smart-hospital-test/v2/devices/MON-501/vitals", fixtures.payload(message))
        self.assertEqual(decision.reason, Reason.INVALID_TOPIC)
        self.assertIn("topic de test", decision.rejection.detail)


class CheckerOrderTest(unittest.TestCase):
    """Le premier contrôle en échec donne le motif : topic, puis décodage, puis contrat, puis cohérence."""

    def test_topic_is_checked_before_decoding(self):
        decision = CHECKER.check("smart-hospital-test/v2/devices/MON-501/vitals", b"{")
        self.assertEqual(decision.reason, Reason.INVALID_TOPIC)

    def test_decoding_errors_are_distinct_from_contract_errors(self):
        topic = fixtures.topic_for("MON-501")
        self.assertEqual(CHECKER.check(topic, b"{").rejection.stage, Stage.DECODING)
        message = fixtures.synthetic()
        message["schema_version"] = "1.0.0"
        self.assertEqual(CHECKER.check(topic, fixtures.payload(message)).rejection.stage, Stage.CONTRACT)

    def test_contract_is_checked_before_topic_consistency(self):
        message = fixtures.synthetic()
        message["device_id"] = "MON-501\n"
        decision = CHECKER.check(fixtures.topic_for("MON-501"), fixtures.payload(message))
        self.assertEqual(decision.reason, Reason.STRICT_PATTERN_VALIDATION_FAILED)

    def test_all_reasons_have_stable_values(self):
        self.assertEqual({r.value for r in Reason},
                         {"invalid_topic", "invalid_encoding", "invalid_json", "not_a_json_object",
                          "unsupported_schema_version", "schema_validation_failed",
                          "strict_pattern_validation_failed", "topic_device_mismatch",
                          # J2.5.1-B (D152, D153) : ajouts, aucun motif de J2.5.1-A n'est retiré ni renommé.
                          "duplicate_json_key", "invalid_date_time", "message_id_mismatch",
                          # J2.5.3 (D177) : seconde barrière sur la vitesse en production.
                          "test_flow_on_production"})


if __name__ == "__main__":
    unittest.main()
