"""Configuration de l'abonné MQTT (J2.5.1-C) : valeurs par défaut, validation, secrets, CLI."""
from __future__ import annotations

import unittest
from pathlib import Path

from edge.cli import build_parser, config_from_args
from edge.mqtt_config import (DEFAULT_OUTPUT_ROOT, ENV_PASSWORD, ENV_USERNAME, PRODUCTION_SUBSCRIPTION, ConfigError,
                              EdgeMqttConfig)


class ConfigTest(unittest.TestCase):
    def test_defaults_match_project_conventions(self):
        c = EdgeMqttConfig().validate()
        self.assertEqual((c.host, c.port, c.qos), ("127.0.0.1", 1883, 1))            # D76, D31
        self.assertEqual(c.subscription, "smart-hospital/v2/devices/+/vitals")         # D92
        self.assertFalse(c.clean_session)                                              # session persistante (D159)
        self.assertEqual((c.reconnect_min_delay_s, c.reconnect_max_delay_s), (1, 10))  # D74
        self.assertEqual(c.connect_timeout_s, 10.0)
        self.assertEqual(c.duplicate_window, 256)                                      # D155
        self.assertIsNone(c.late_threshold_ms)                                         # D158
        self.assertEqual(c.output_root, DEFAULT_OUTPUT_ROOT)
        self.assertEqual(DEFAULT_OUTPUT_ROOT.parts[-2:], ("runs", "edge"))

    def test_qos_and_subscription_are_fixed(self):
        with self.assertRaisesRegex(ConfigError, "QoS 1"):
            EdgeMqttConfig(qos=0).validate()
        for topic in ("smart-hospital-test/v2/devices/+/vitals", "smart-hospital/#", "smart-hospital/v1/devices/+/vitals"):
            with self.subTest(topic=topic):
                with self.assertRaisesRegex(ConfigError, "abonnement"):
                    EdgeMqttConfig(subscription=topic).validate()
        self.assertEqual(PRODUCTION_SUBSCRIPTION, "smart-hospital/v2/devices/+/vitals")

    def test_invalid_values(self):
        for kwargs in ({"port": 0}, {"port": 70000}, {"client_id": ""}, {"keepalive_s": 1},
                       {"connect_timeout_s": -1}, {"reconnect_min_delay_s": 5, "reconnect_max_delay_s": 2},
                       {"queue_max": 0}, {"batch_max": 0}, {"duplicate_window": -1}, {"late_threshold_ms": 0},
                       {"max_messages": 0}, {"host": ""}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ConfigError):
                    EdgeMqttConfig(**kwargs).validate()

    def test_credentials_come_from_environment_and_are_never_described(self):
        c = EdgeMqttConfig.from_env({ENV_USERNAME: "edge", ENV_PASSWORD: "s3cret"})
        self.assertEqual((c.username, c.password), ("edge", "s3cret"))
        described = c.describe()
        self.assertNotIn("password", described)
        self.assertTrue(described["password_set"])
        self.assertNotIn("s3cret", repr(c))
        self.assertNotIn("s3cret", str(described))
        self.assertIsNone(EdgeMqttConfig.from_env({}).username)
        with self.assertRaisesRegex(ConfigError, "mot de passe"):
            EdgeMqttConfig.from_env({ENV_PASSWORD: "x"})

    def test_cli_arguments(self):
        args = build_parser().parse_args(["--broker-port", "1999", "--client-id", "edge-x", "--connect-timeout", "0",
                                          "--output-root", "out", "--batch-max", "10", "--max-messages", "5",
                                          "--late-threshold-ms", "250"])
        c = config_from_args(args, env={})
        self.assertEqual((c.port, c.client_id, c.connect_timeout_s, c.output_root, c.batch_max, c.max_messages,
                          c.late_threshold_ms), (1999, "edge-x", 0.0, Path("out"), 10, 5, 250.0))
        self.assertFalse(hasattr(args, "password"))     # aucun secret en argument

    def test_describe_records_protocol(self):
        d = EdgeMqttConfig().describe()
        self.assertEqual((d["protocol"], d["manual_ack"], d["qos"], d["clean_session"]), ("MQTTv311", True, 1, False))


if __name__ == "__main__":
    unittest.main()
