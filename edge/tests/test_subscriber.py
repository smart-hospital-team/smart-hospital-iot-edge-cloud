"""Abonné MQTT sans réseau (faux client paho) : accusé après écriture durable, erreurs, arrêt (J2.5.1-C, D159)."""
from __future__ import annotations

import base64
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from edge.cli import exit_code
from edge.mqtt_config import EdgeMqttConfig
from edge.subscriber import COMPLETED, FAILED, INCOMPLETE, EdgeSubscriber
from edge.tests import fixtures
from edge.tests.fake_mqtt import FakeClient
from edge.tests.streams import message

REAL_FSYNC = os.fsync


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


class DiskCheckingClient(FakeClient):
    """À chaque accusé, vérifie que la ligne du message est déjà sur le disque (relue depuis le fichier)."""

    def __init__(self, events, directory_getter):
        super().__init__(events)
        self.directory_getter = directory_getter
        self.ack_before_write = []

    def ack(self, mid, qos):
        directory = self.directory_getter()
        on_disk = set()
        for name in ("accepted.jsonl", "rejected.jsonl", "duplicates.jsonl"):
            for line in (directory / name).read_bytes().splitlines():
                on_disk.add(json.loads(line)["mqtt"]["mid"])
        if mid not in on_disk:
            self.ack_before_write.append(mid)
        return super().ack(mid, qos)


class SubscriberTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.events = []

    def make(self, client_cls=FakeClient, **overrides):
        overrides.setdefault("connect_timeout_s", 2)
        overrides.setdefault("kafka_enabled", False)
        config = EdgeMqttConfig(output_root=Path(self.tmp.name), **overrides)
        holder = {}

        def factory(cfg):
            if client_cls is DiskCheckingClient:
                holder["client"] = DiskCheckingClient(self.events, lambda: sub.directory)
            else:
                holder["client"] = client_cls(self.events)
            return holder["client"]

        sub = EdgeSubscriber(config, client_factory=factory)
        self.addCleanup(lambda: sub.close())
        return sub

    def connect(self, sub):
        sub.start()
        sub.client.broker_connect()
        sub.client.broker_suback(1)
        self.assertTrue(sub.wait_ready(1))

    def publish(self, sub, sequences, **kwargs):
        for i, s in enumerate(sequences):
            m = message(s)
            sub.client.broker_publish(fixtures.topic_for(m), fixtures.payload(m), mid=kwargs.get("mid0", 1) + i,
                                      qos=kwargs.get("qos", 1), dup=kwargs.get("dup", False))

    def read(self, sub, name):
        return [json.loads(x) for x in (sub.directory / f"{name}.jsonl").read_bytes().splitlines()]

    def manifest(self, sub):
        return json.loads((sub.directory / "manifest.json").read_text(encoding="utf-8"))


class AckOrderTest(SubscriberTestCase):
    def test_ack_only_after_line_is_on_disk(self):
        sub = self.make(DiskCheckingClient)
        self.connect(sub)
        with mock.patch("edge.outputs.os.fsync", side_effect=lambda fd: (self.events.append(("fsync",)), REAL_FSYNC(fd))):
            self.publish(sub, range(20))
            self.assertTrue(wait_for(lambda: len(sub.client.acks) == 20))
        self.assertEqual(sub.client.ack_before_write, [])
        self.assertEqual([mid for mid, _ in sub.client.acks], list(range(1, 21)))   # ordre de réception
        first_ack = next(i for i, e in enumerate(self.events) if e[0] == "ack")
        self.assertIn(("fsync",), self.events[:first_ack])
        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)
        self.assertEqual(self.events[-2:], [("disconnect",), ("loop_stop",)])   # DISCONNECT après les PUBACK

    def test_write_error_sends_no_ack_and_fails(self):
        sub = self.make()
        self.connect(sub)
        with mock.patch("edge.outputs.os.fsync", side_effect=OSError(28, "No space left on device")):
            self.publish(sub, [0, 1, 2])
            self.assertTrue(wait_for(lambda: sub.write_errors == 1))
            self.assertTrue(wait_for(lambda: sub._worker_done.is_set()))
        self.assertEqual(sub.close(), FAILED)
        self.assertEqual(sub.client.acks, [])
        m = self.manifest(sub)
        self.assertEqual((m["status"], m["termination"]["reason"]), ("failed", "write_error"))
        self.assertEqual(m["counters"]["acks"]["sent"], 0)
        self.assertEqual(m["counters"]["acks"]["pending"], 3)
        self.assertEqual(m["counters"]["receptions"]["processed"], 0)
        self.assertEqual(exit_code(sub), 1)

    def test_close_never_raises_when_disk_keeps_failing(self):
        sub = self.make()
        self.connect(sub)
        with mock.patch("edge.outputs.os.fsync", side_effect=OSError(5, "Input/output error")):
            self.publish(sub, [0])
            self.assertTrue(wait_for(lambda: sub.write_errors >= 1))
            self.assertEqual(sub.close(), FAILED)                     # fermeture menée à terme, sans exception
        self.assertEqual(sub.client.acks, [])
        self.assertIsNotNone(sub.finalization_error)
        self.assertTrue(sub.outputs.closed)
        self.assertEqual(self.manifest(sub)["status"], "running")      # manifeste final impossible : resté running

    def test_no_ack_on_a_later_connection(self):
        sub = self.make()
        self.connect(sub)

        def reconnect_during_write(fd):
            sub.client.broker_drop()
            sub.client.broker_connect(session_present=True)
            REAL_FSYNC(fd)

        with mock.patch("edge.outputs.os.fsync", side_effect=reconnect_during_write):
            self.publish(sub, [0])
            self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 1))
        self.assertEqual(sub.client.acks, [])
        self.assertEqual(sub.acks["skipped_stale_connection"], 1)
        self.assertEqual(sub.mqtt["reconnections"], 1)
        self.assertEqual(len(sub.client.subscriptions), 2)           # un réabonnement par connexion, même filtre
        self.assertEqual({t for t, _ in sub.client.subscriptions}, {"smart-hospital/v2/devices/+/vitals"})

    def test_qos0_needs_no_ack(self):
        sub = self.make()
        self.connect(sub)
        self.publish(sub, [0], qos=0)
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 1))
        self.assertEqual(sub.client.acks, [])
        self.assertEqual(sub.acks["not_required_qos0"], 1)


class LifecycleTest(SubscriberTestCase):
    def test_manifest_running_then_completed_and_metrics_consistent(self):
        sub = self.make()
        sub.start()
        self.assertEqual(self.manifest(sub)["status"], "running")
        sub.client.broker_connect()
        sub.client.broker_suback(1)
        self.publish(sub, [0, 1, 3])
        sub.client.broker_publish(fixtures.topic_for("MON-501"), b"{bad", mid=50)
        m0 = message(0)
        sub.client.broker_publish(fixtures.topic_for(m0), fixtures.payload(m0), mid=51, dup=True)
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 5))
        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)
        metrics = json.loads((sub.directory / "metrics.json").read_text(encoding="utf-8"))
        lines = {name: len(self.read(sub, name)) for name in ("accepted", "rejected", "duplicates")}
        self.assertEqual(lines, {"accepted": 3, "rejected": 1, "duplicates": 1})
        self.assertEqual(metrics["outputs"]["lines"], lines)
        p = metrics["processor"]
        self.assertEqual((p["accepted"], p["rejected"], p["duplicates"] + p["message_id_collisions"]), (3, 1, 1))
        self.assertEqual((metrics["acks"]["sent"], metrics["acks"]["pending"]), (5, 0))
        self.assertEqual(metrics["receptions"]["mqtt_dup_flag"], 1)
        self.assertEqual(p["gaps_detected"], 1)
        manifest = self.manifest(sub)
        self.assertEqual((manifest["status"], manifest["kind"], manifest["contract_version"]),
                         ("completed", "edge_run", "2.0.0"))
        self.assertNotIn("password", manifest["config"])
        self.assertEqual(manifest["subscription"], "smart-hospital/v2/devices/+/vitals")
        dup = self.read(sub, "duplicates")[0]
        self.assertEqual((dup["status"], dup["mqtt"]["dup"]), ("duplicate", True))
        self.assertEqual(base64.b64decode(self.read(sub, "rejected")[0]["payload_b64"]), b"{bad")

    def test_stop_drains_queue(self):
        sub = self.make(batch_max=7)
        self.connect(sub)
        self.publish(sub, range(60))
        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)
        self.assertEqual(sub.receptions["processed"], 60)
        self.assertEqual(len(self.read(sub, "accepted")), 60)
        self.assertLessEqual(json.loads((sub.directory / "metrics.json").read_text())["batch_size"]["max"], 7)

    def test_max_messages(self):
        sub = self.make(max_messages=3)
        self.connect(sub)
        gate = threading.Event()
        with mock.patch("edge.outputs.os.fsync", side_effect=lambda fd: (gate.wait(5), REAL_FSYNC(fd))):
            self.publish(sub, range(5))
            gate.set()
            self.assertTrue(wait_for(lambda: sub._worker_done.is_set()))
        self.assertEqual(sub.close(), INCOMPLETE)                       # 2 réceptions ni traitées ni acquittées
        self.assertEqual((sub.receptions["processed"], len(sub.client.acks)), (3, 3))
        self.assertEqual(self.manifest(sub)["counters"]["receptions"]["not_processed"], 2)
        self.assertEqual(sub.termination["reason"], "max_messages")

    def test_backpressure_loses_nothing(self):
        sub = self.make(queue_max=2, batch_max=1)
        self.connect(sub)
        gate = threading.Event()
        with mock.patch("edge.outputs.os.fsync", side_effect=lambda fd: (gate.wait(5), REAL_FSYNC(fd))):
            producer = threading.Thread(target=self.publish, args=(sub, range(10)))
            producer.start()
            self.assertTrue(wait_for(lambda: sub.receptions["queue_full_waits"] > 0))
            gate.set()
            producer.join(10)
            self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 10))
        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)
        self.assertEqual(len(sub.client.acks), 10)
        self.assertLessEqual(sub.receptions["max_queue_depth"], 2)

    def test_subscription_refused_or_downgraded(self):
        for granted, reason in ((0x80, "subscription_refused"), (0, "subscription_qos_downgraded")):
            with self.subTest(granted=granted):
                sub = self.make()
                sub.start()
                sub.client.broker_connect()
                sub.client.broker_suback(granted)
                self.assertEqual(sub.close(), FAILED)
                self.assertEqual(sub.termination["reason"], reason)

    def test_connect_timeout(self):
        sub = self.make(connect_timeout_s=0.3)
        self.assertEqual(sub.run(), FAILED)                              # aucun CONNACK
        self.assertEqual(sub.termination["reason"], "connect_failed")
        self.assertEqual(exit_code(sub), 2)
        self.assertEqual(self.manifest(sub)["status"], "failed")

    def test_deeply_nested_json_is_rejected_without_stopping_edge(self):
        sub = self.make()
        self.connect(sub)
        sub.client.broker_publish(fixtures.topic_for("MON-501"), b"[" * 100_000, mid=1)
        m0 = message(0)
        sub.client.broker_publish(fixtures.topic_for(m0), fixtures.payload(m0), mid=2)
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 2))
        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)
        rejected = self.read(sub, "rejected")
        accepted = self.read(sub, "accepted")
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]["rejection"]["reason"], "invalid_json")
        self.assertEqual(len(accepted), 1)
        self.assertEqual([mid for mid, _ in sub.client.acks], [1, 2])

    def test_refused_connection_is_counted(self):
        sub = self.make()
        sub.start()
        sub.client.broker_connect(rc=0x87)
        self.assertFalse(sub.wait_ready(0.1))
        self.assertEqual(sub.mqtt["connect_refused"], 1)

    def test_callback_errors_are_counted_not_raised(self):
        sub = self.make()
        self.connect(sub)
        sub.client.on_message(sub.client, None, SimpleNamespace(topic="x"))   # message incomplet
        self.assertEqual(sub.mqtt["callback_errors"], 1)

    def test_unexpected_disconnect_counted(self):
        sub = self.make()
        self.connect(sub)
        sub.client.broker_drop()
        self.assertEqual(sub.mqtt["unexpected_disconnections"], 1)
        sub.request_stop("test")
        sub.close()
        self.assertEqual(sub.mqtt["unexpected_disconnections"], 1)   # la fermeture volontaire n'est pas comptée


if __name__ == "__main__":
    unittest.main()
