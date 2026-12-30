"""Intégration réelle Edge → Kafka avec Mosquitto et Kafka (J2.5.3, D178 à D180).

DÉSACTIVÉS PAR DÉFAUT. Activation (brokers Mosquitto 1883 et Kafka 9092 démarrés via compose.yaml) :

    SMART_HOSPITAL_KAFKA_IT=1 .venv/bin/python -m unittest edge.tests.test_kafka_integration -v
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from edge.config import PROJECT_ROOT
from edge.mqtt_config import EdgeMqttConfig
from edge.subscriber import COMPLETED, FAILED, EdgeSubscriber
from edge.tests import fixtures
from edge.tests.streams import message
from edge.tests.test_mqtt_integration import HOST, PORT, Publisher, purge_session, wait_for

ENABLED = os.environ.get("SMART_HOSPITAL_KAFKA_IT") == "1"
SKIP = "tests d'intégration Kafka désactivés : définir SMART_HOSPITAL_KAFKA_IT=1 (Mosquitto + Kafka démarrés)"
KAFKA_BOOTSTRAP = "127.0.0.1:9092"


def setUpModule():
    if not ENABLED:
        return
    import paho.mqtt.client as mqtt
    from confluent_kafka.admin import AdminClient

    probe = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                        client_id=f"edge-kafka-it-probe-{uuid.uuid4().hex[:8]}", protocol=mqtt.MQTTv311)
    try:
        probe.connect(HOST, PORT, 10)
    except OSError as exc:
        raise RuntimeError(f"SMART_HOSPITAL_KAFKA_IT=1 mais Mosquitto est INACCESSIBLE ({exc})") from exc
    probe.disconnect()

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    try:
        meta = admin.list_topics(timeout=5.0)
    except Exception as exc:
        raise RuntimeError(f"SMART_HOSPITAL_KAFKA_IT=1 mais Kafka est INACCESSIBLE ({exc})") from exc
    required = {"smart-hospital.vitals.accepted", "smart-hospital.vitals.rejected",
                "smart-hospital.vitals.duplicates"}
    missing = required - set(meta.topics)
    if missing:
        raise RuntimeError(f"Topics Kafka manquants : {sorted(missing)}")


def consume_run_records(topics: list[str], run_id: str, expected_count: int, timeout_s: float = 15.0) -> list[tuple]:
    from confluent_kafka import Consumer

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"edge-kafka-it-{uuid.uuid4().hex[:10]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(topics)
    found = []
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline and len(found) < expected_count:
            msg = consumer.poll(0.25)
            if msg is None or msg.error():
                continue
            env = json.loads(msg.value())
            payload_run = env.get("run_id")
            if payload_run is None and env.get("payload_b64"):
                try:
                    payload_run = json.loads(base64.b64decode(env["payload_b64"])).get("run_id")
                except Exception:
                    payload_run = None
            if payload_run == run_id:
                found.append((msg.topic(), msg.key().decode("utf-8") if msg.key() else None, env))
    finally:
        consumer.close()
    return found


@unittest.skipUnless(ENABLED, SKIP)
class EdgeKafkaIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.client_id = f"edge-kafka-it-{uuid.uuid4().hex[:10]}"
        self.addCleanup(purge_session, self.client_id)

    def test_simulator_synthetic_via_mosquitto_to_kafka(self):
        edge_cfg = EdgeMqttConfig(client_id=self.client_id, output_root=Path(self.tmp.name) / "edge",
                                  connect_timeout_s=10, kafka_bootstrap_servers=KAFKA_BOOTSTRAP)
        sub = EdgeSubscriber(edge_cfg)
        self.addCleanup(sub.close)
        sub.start()
        self.assertTrue(sub.wait_ready(10))

        runs = Path(self.tmp.name) / "sim"
        proc = subprocess.run(
            [sys.executable, "-m", "simulator", "--mode", "synthetic", "--synthetic-patients", "2",
             "--synthetic-seed", "42", "--output-mode", "mqtt", "--speed", "1.0", "--max-ticks", "3",
             "--runs-dir", str(runs)],
            cwd=PROJECT_ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        sim_manifest = json.loads(next(runs.glob("*.json")).read_text(encoding="utf-8"))
        run_id = sim_manifest["run_id"]
        expected = sim_manifest["stats"]["messages_published"]
        self.assertEqual(expected, 6)

        self.assertTrue(wait_for(lambda: sub.receptions["processed"] >= expected))
        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)

        records = consume_run_records(["smart-hospital.vitals.accepted"], run_id, expected)
        self.assertEqual(len(records), expected)
        self.assertEqual({k for _, k, _ in records}, {"Patient_1001", "Patient_1002"})
        self.assertEqual({e["record_version"] for _, _, e in records}, {1})

    def test_rejections_duplicates_and_kafka_failure_recovery(self):
        run_id = str(uuid.uuid4())
        pub = Publisher()
        self.addCleanup(pub.close)

        # 1) Panne Kafka (port injoignable) : aucun PUBACK envoyé ; Mosquitto conserve le message.
        bad_edge = EdgeSubscriber(EdgeMqttConfig(
            client_id=self.client_id, output_root=Path(self.tmp.name) / "bad", connect_timeout_s=10,
            kafka_bootstrap_servers="127.0.0.1:19092", kafka_timeout_s=1.0,
        ))
        self.addCleanup(bad_edge.close)
        bad_edge.start()
        self.assertTrue(bad_edge.wait_ready(10))
        m0 = message(0, run_id=run_id)
        pub.message(m0)
        self.assertTrue(wait_for(lambda: bad_edge._worker_done.is_set(), timeout=15))
        self.assertEqual(bad_edge.close(), FAILED)
        self.assertEqual(bad_edge.termination["reason"], "kafka_error")
        self.assertEqual(bad_edge.acks["sent"], 0)

        # 2) Reprise avec Kafka sain et la même session persistante + envoi d'un rejet D177 et d'un doublon.
        good_edge = EdgeSubscriber(EdgeMqttConfig(
            client_id=self.client_id, output_root=Path(self.tmp.name) / "good", connect_timeout_s=10,
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
        ))
        self.addCleanup(good_edge.close)
        good_edge.start()
        self.assertTrue(good_edge.wait_ready(10))
        pub.message(m0)                                            # doublon
        fast = message(1, run_id=run_id)
        fast["simulation"]["speed"] = 10.0
        pub.message(fast)                                          # rejet D177

        self.assertTrue(wait_for(lambda: good_edge.receptions["processed"] >= 3))
        good_edge.request_stop("test")
        self.assertEqual(good_edge.close(), COMPLETED)

        records = consume_run_records(
            ["smart-hospital.vitals.accepted", "smart-hospital.vitals.duplicates", "smart-hospital.vitals.rejected"],
            run_id, 3,
        )
        by_topic = {t: (k, e) for t, k, e in records}
        self.assertEqual(len(records), 3)
        self.assertEqual(by_topic["smart-hospital.vitals.accepted"][0], "Patient_1001")
        self.assertEqual(by_topic["smart-hospital.vitals.duplicates"][0], "Patient_1001")
        self.assertIsNone(by_topic["smart-hospital.vitals.rejected"][0])
        self.assertEqual(by_topic["smart-hospital.vitals.rejected"][1]["rejection"]["reason"],
                         "test_flow_on_production")


if __name__ == "__main__":
    unittest.main()
