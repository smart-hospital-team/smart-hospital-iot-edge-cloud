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
    def test_edge_version_is_0_6_0(self):
        self.assertEqual(EDGE_VERSION, "0.6.0")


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
        self.assertFalse(c.use_kafka)                                # jamais de Kafka sur l'instance de test (D172)
        self.assertEqual(c.describe()["instance"], INSTANCE_TEST)
        self.assertFalse(c.describe()["kafka"]["enabled"])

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
                 ({"kafka_enabled": True}, "Kafka"),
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


class ProductionSpeedBarrierTest(unittest.TestCase):
    """D177 : seconde barrière sur simulation.speed != 1.0 sur l'instance de production uniquement."""

    def test_production_accepts_speed_1_int_and_float(self):
        checker = MessageChecker()
        for raw_speed in ("1.0", "1"):
            with self.subTest(speed=raw_speed):
                payload = fixtures.payload(message(0)).replace(b'"speed":1.0', f'"speed":{raw_speed}'.encode())
                decision = checker.check(PROD_TOPIC, payload)
                self.assertTrue(decision.accepted, decision.rejection)

    def test_production_rejects_non_unit_speed_at_e3(self):
        checker = MessageChecker()
        for raw_speed in ("10", "10.0", "0.5", "1.001", "1e400"):
            with self.subTest(speed=raw_speed):
                payload = fixtures.payload(message(0)).replace(b'"speed":1.0', f'"speed":{raw_speed}'.encode())
                decision = checker.check(PROD_TOPIC, payload)
                self.assertFalse(decision.accepted)
                self.assertEqual(
                    (decision.reason, decision.rejection.stage, decision.rejection.path),
                    (Reason.TEST_FLOW_ON_PRODUCTION, Stage.CONSISTENCY, "simulation/speed"),
                )

    def test_production_speed_rejection_leaves_processor_state_unchanged(self):
        processor = EdgeProcessor()
        m1 = message(1)
        m1["simulation"]["speed"] = 10.0
        r = processor.process(PROD_TOPIC, fixtures.payload(m1), received_at=received(m1))
        self.assertEqual((r.status, r.reason), (Status.REJECTED, Reason.TEST_FLOW_ON_PRODUCTION))
        self.assertEqual(processor.counters.rejected, 1)
        self.assertEqual(processor.missing_count(), 0)
        self.assertEqual(processor.process(PROD_TOPIC, fixtures.payload(message(0)),
                                           received_at=received(message(0))).status, Status.ACCEPTED)

    def test_prior_checks_take_precedence_over_speed_barrier(self):
        checker = MessageChecker()
        m = message(0)
        m["simulation"]["speed"] = 10.0
        self.assertEqual(checker.check(TEST_TOPIC, fixtures.payload(m)).reason, Reason.INVALID_TOPIC)
        bad_schema = message(0)
        bad_schema["simulation"]["speed"] = 0
        self.assertEqual(checker.check(PROD_TOPIC, fixtures.payload(bad_schema)).reason,
                         Reason.SCHEMA_VALIDATION_FAILED)
        self.assertEqual(checker.check("smart-hospital/v2/devices/MON-999/vitals", fixtures.payload(m)).reason,
                         Reason.TOPIC_DEVICE_MISMATCH)
        bad_id = dict(m, message_id="00000000-0000-5000-8000-000000000000")
        self.assertEqual(checker.check(PROD_TOPIC, fixtures.payload(bad_id)).reason, Reason.MESSAGE_ID_MISMATCH)

    def test_test_instance_accepts_any_valid_speed(self):
        checker = MessageChecker(instance=INSTANCE_TEST)
        for speed in (0.5, 1, 1.0, 10, 1000.0):
            with self.subTest(speed=speed):
                m = message(0)
                m["simulation"]["speed"] = speed
                self.assertTrue(checker.check(TEST_TOPIC, fixtures.payload(m)).accepted)


class KafkaIsolationTest(unittest.TestCase):
    """D172, D178 : confluent_kafka est cantonné à kafka_producer.py et jamais instancié en test."""

    def test_kafka_client_is_confined_to_kafka_producer(self):
        forbidden = ("kafka", "confluent_kafka", "aiokafka")
        for folder in ("edge", "simulator", "evaluator"):
            for path in sorted((PROJECT_ROOT / folder).glob("*.py")):
                if folder == "edge" and path.name == "kafka_producer.py":
                    continue
                tree = ast.parse(path.read_text(encoding="utf-8"))
                for node in ast.walk(tree):
                    names = []
                    if isinstance(node, ast.Import):
                        names = [a.name for a in node.names]
                    elif isinstance(node, ast.ImportFrom) and node.module:
                        names = [node.module]
                    for name in names:
                        with self.subTest(file=f"{folder}/{path.name}", module=name):
                            self.assertNotIn(name.split(".")[0], forbidden)

    def test_test_instance_never_instantiates_kafka(self):
        from edge.subscriber import EdgeSubscriber

        sub = EdgeSubscriber(test_config())
        self.assertIsNone(sub.kafka)


if __name__ == "__main__":
    unittest.main()
