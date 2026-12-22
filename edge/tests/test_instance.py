"""Instance de test de l'Edge (J2.5.2-C, D70 point 4, D172) : configuration, topics, isolation, absence de Kafka.

L'instance de production, par défaut, doit rester exactement celle de J2.5.1 (D92, D160).
"""
from __future__ import annotations

import ast
import unittest
from pathlib import Path

from edge import EDGE_VERSION
from edge.checker import MessageChecker
from edge.cli import build_parser, config_from_args, main
from edge.config import INSTANCE_PRODUCTION, INSTANCE_TEST, PROJECT_ROOT
from edge.models import Reason, Stage, Status
from edge.mqtt_config import (DEFAULT_OUTPUT_ROOT, PRODUCTION_CLIENT_ID, PRODUCTION_SUBSCRIPTION, TEST_CLIENT_ID,
                              TEST_OUTPUT_ROOT, TEST_SUBSCRIPTION, ConfigError, EdgeMqttConfig, instance_defaults)
from edge.processor import EdgeProcessor
from edge.tests import fixtures
from edge.tests.streams import message, received

TEST_TOPIC = "smart-hospital-test/v2/devices/MON-501/vitals"
PROD_TOPIC = "smart-hospital/v2/devices/MON-501/vitals"


def test_config(**values) -> EdgeMqttConfig:
    base = dict(instance_defaults(INSTANCE_TEST), instance=INSTANCE_TEST)
    base.update(values)
    return EdgeMqttConfig(**base).validate()


test_config.__test__ = False


class VersionTest(unittest.TestCase):
    def test_edge_version_is_0_4_0(self):
        self.assertEqual(EDGE_VERSION, "0.4.0")


class ProductionUnchangedTest(unittest.TestCase):
    """L'instance par défaut est la production de J2.5.1 : abonnement, identifiant, sorties, contrôle E0."""

    def test_defaults(self):
        c = EdgeMqttConfig().validate()
        self.assertEqual((c.instance, c.subscription, c.client_id, c.output_root),
                         (INSTANCE_PRODUCTION, PRODUCTION_SUBSCRIPTION, PRODUCTION_CLIENT_ID, DEFAULT_OUTPUT_ROOT))
        self.assertEqual((PRODUCTION_SUBSCRIPTION, PRODUCTION_CLIENT_ID),
                         ("smart-hospital/v2/devices/+/vitals", "smart-hospital-edge"))
        self.assertEqual(MessageChecker().instance, INSTANCE_PRODUCTION)

    def test_cli_defaults(self):
        c = config_from_args(build_parser().parse_args([]), env={})
        self.assertEqual((c.instance, c.subscription, c.client_id, c.output_root),
                         (INSTANCE_PRODUCTION, PRODUCTION_SUBSCRIPTION, PRODUCTION_CLIENT_ID, DEFAULT_OUTPUT_ROOT))

    def test_production_refuses_test_subscription(self):
        with self.assertRaisesRegex(ConfigError, "abonnement"):
            EdgeMqttConfig(subscription=TEST_SUBSCRIPTION).validate()

    def test_production_rejects_test_topics(self):
        m = message(0)
        decision = MessageChecker().check(TEST_TOPIC, fixtures.payload(m))
        self.assertFalse(decision.accepted)
        self.assertEqual((decision.reason, decision.rejection.stage), (Reason.INVALID_TOPIC, Stage.TOPIC))


class TestInstanceConfigTest(unittest.TestCase):
    def test_defaults(self):
        c = test_config()
        self.assertEqual((c.instance, c.subscription, c.client_id, c.output_root),
                         (INSTANCE_TEST, TEST_SUBSCRIPTION, TEST_CLIENT_ID, TEST_OUTPUT_ROOT))
        self.assertEqual(TEST_SUBSCRIPTION, "smart-hospital-test/v2/devices/+/vitals")
        self.assertEqual(TEST_OUTPUT_ROOT.parts[-2:], ("runs", "edge-test"))
        self.assertEqual((c.qos, c.clean_session), (1, False))      # même traitement MQTT que la production (D159)
        self.assertEqual(c.describe()["instance"], INSTANCE_TEST)

    def test_cli(self):
        c = config_from_args(build_parser().parse_args(["--instance", "test"]), env={})
        self.assertEqual((c.instance, c.subscription, c.client_id, c.output_root),
                         (INSTANCE_TEST, TEST_SUBSCRIPTION, TEST_CLIENT_ID, TEST_OUTPUT_ROOT))
        c = config_from_args(build_parser().parse_args(["--instance", "test", "--client-id", "edge-t1",
                                                        "--output-root", "out"]), env={})
        self.assertEqual((c.client_id, c.output_root), ("edge-t1", Path("out")))

    def test_refusals(self):
        cases = [({"subscription": PRODUCTION_SUBSCRIPTION}, "abonnement"),
                 ({"subscription": "smart-hospital-test/#"}, "abonnement"),
                 ({"client_id": PRODUCTION_CLIENT_ID}, "session persistante de la production"),
                 ({"output_root": DEFAULT_OUTPUT_ROOT}, "sorties"),
                 ({"output_root": PROJECT_ROOT / "runs" / ".." / "runs" / "edge"}, "sorties"),
                 ({"qos": 0}, "QoS 1")]
        for values, pattern in cases:
            with self.subTest(values=values):
                with self.assertRaisesRegex(ConfigError, pattern):
                    test_config(**values)
        with self.assertRaisesRegex(ConfigError, "instance"):
            EdgeMqttConfig(instance="staging").validate()

    def test_cli_refuses_production_client_id_for_test_instance(self):
        argv = ["--instance", "test", "--client-id", PRODUCTION_CLIENT_ID, "--log-level", "ERROR"]
        self.assertEqual(main(argv, env={}), 2)

    def test_input_jsonl_is_refused_to_production(self):
        self.assertEqual(main(["--input-jsonl", str(PROJECT_ROOT / "README.md"), "--log-level", "ERROR"], env={}), 2)


class TestInstanceTopicsTest(unittest.TestCase):
    def setUp(self):
        self.checker = MessageChecker(instance=INSTANCE_TEST)

    def test_accepts_test_topic_only(self):
        m = message(0)
        self.assertTrue(self.checker.check(TEST_TOPIC, fixtures.payload(m)).accepted)
        for topic in (PROD_TOPIC, "smart-hospital-test/v1/devices/MON-501/vitals",
                      "smart-hospital-test/v2/devices/+/vitals", "other/v2/devices/MON-501/vitals"):
            with self.subTest(topic=topic):
                decision = self.checker.check(topic, fixtures.payload(m))
                self.assertEqual((decision.reason, decision.rejection.stage), (Reason.INVALID_TOPIC, Stage.TOPIC))
        self.assertIn("production", self.checker.check(PROD_TOPIC, fixtures.payload(m)).rejection.detail)

    def test_other_checks_are_identical(self):
        """E1 à E3 ne dépendent pas de l'instance : même motif pour la même charge utile."""
        production = MessageChecker()
        m = message(3)
        payloads = [b"", b"{", b'{"a":1,"a":1}', fixtures.payload(dict(m, schema_version="1.0.0")),
                    fixtures.payload(dict(m, device_id="MON-000")), fixtures.payload(dict(m, sequence=4))]
        for payload in payloads:
            with self.subTest(payload=payload[:30]):
                self.assertEqual(self.checker.check(TEST_TOPIC, payload).reason,
                                 production.check(PROD_TOPIC, payload).reason)
        self.assertEqual(self.checker.check(TEST_TOPIC, fixtures.payload(dict(m, device_id="MON-000"))).reason,
                         Reason.TOPIC_DEVICE_MISMATCH)

    def test_processor_with_test_instance(self):
        processor = EdgeProcessor(MessageChecker(instance=INSTANCE_TEST))
        statuses = []
        for s in (0, 1, 3, 2, 2):
            m = message(s)
            statuses.append(processor.process(TEST_TOPIC, fixtures.payload(m), received_at=received(m)).status)
        self.assertEqual(statuses, [Status.ACCEPTED] * 4 + [Status.DUPLICATE])
        self.assertEqual((processor.counters.gaps_detected, processor.counters.out_of_order), (1, 1))

    def test_unknown_instance_is_refused(self):
        with self.assertRaises(ValueError):
            MessageChecker(instance="staging")


class NoKafkaTest(unittest.TestCase):
    """Aucune sortie vers Kafka dans l'Edge 0.4.0 : aucun module n'importe de client Kafka (D172)."""

    def test_no_kafka_client_is_imported(self):
        forbidden = ("kafka", "confluent_kafka", "aiokafka")
        for path in sorted((PROJECT_ROOT / "edge").glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                names = []
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom) and node.module:
                    names = [node.module]
                for name in names:
                    with self.subTest(file=path.name, module=name):
                        self.assertNotIn(name.split(".")[0], forbidden)
        requirements = (PROJECT_ROOT / "edge" / "requirements.txt").read_text(encoding="utf-8").lower()
        self.assertNotIn("kafka", requirements)


if __name__ == "__main__":
    unittest.main()
