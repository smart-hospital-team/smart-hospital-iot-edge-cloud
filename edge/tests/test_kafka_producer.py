"""Tests unitaires du producteur Kafka et de son intégration à EdgeSubscriber (J2.5.3, D178 à D180)."""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from edge.cli import build_parser, config_from_args, exit_code
from edge.config import INSTANCE_TEST
from edge.kafka_producer import (DEFAULT_KAFKA_BOOTSTRAP_SERVERS, DEFAULT_KAFKA_TOPIC_PREFIX, EdgeKafkaPublisher,
                                 KafkaDeliveryError, kafka_message_for)
from edge.mqtt_config import ConfigError, EdgeMqttConfig
from edge.outputs import RECORD_VERSION, encode_json
from edge.processor import EdgeProcessor
from edge.subscriber import COMPLETED, FAILED, EdgeSubscriber
from edge.tests import fixtures
from edge.tests.fake_mqtt import FakeClient
from edge.tests.streams import message, received
from edge.tests.test_subscriber import wait_for

REAL_FSYNC = os.fsync


class FakeProducer:
    """Producteur Kafka en mémoire simulant les callbacks, erreurs et délais."""

    def __init__(self, config: dict, events: list | None = None, *, error: str | None = None,
                 remaining: int = 0, raise_buffer_once: bool = False):
        self.config = config
        self.events = events if events is not None else []
        self.error = error
        self.remaining = remaining
        self.raise_buffer_once = raise_buffer_once
        self.produced: list[tuple[str, bytes | None, bytes]] = []
        self.pending: list = []
        self.polls: list[float] = []
        self.flushes: list[float] = []

    def produce(self, topic: str, *, value: bytes, key: bytes | None = None, on_delivery=None) -> None:
        if self.raise_buffer_once:
            self.raise_buffer_once = False
            raise BufferError("local queue full")
        self.produced.append((topic, key, value))
        self.pending.append(on_delivery)
        self.events.append(("kafka_produce", topic))

    def poll(self, timeout: float = 0) -> int:
        self.polls.append(timeout)
        return 0

    def flush(self, timeout: float = 10.0) -> int:
        self.flushes.append(timeout)
        self.events.append(("kafka_flush", timeout))
        callbacks = self.pending
        self.pending = []
        if self.remaining:
            return self.remaining
        for cb in callbacks:
            if cb is not None:
                cb(self.error, None)
        return 0


class KafkaProducerUnitTest(unittest.TestCase):
    def test_producer_config_enforces_acks_all_and_idempotence(self):
        pub = EdgeKafkaPublisher(timeout_s=5.5, compression_type="lz4")
        cfg = pub.producer_config()
        self.assertEqual(cfg["bootstrap.servers"], DEFAULT_KAFKA_BOOTSTRAP_SERVERS)
        self.assertEqual(cfg["acks"], "all")
        self.assertTrue(cfg["enable.idempotence"])
        self.assertEqual(cfg["delivery.timeout.ms"], 5500)
        self.assertEqual(cfg["compression.type"], "lz4")

    def test_routing_and_partition_keys_match_d179_and_d180(self):
        p = EdgeProcessor()
        m_acc = message(0)
        m_dup = message(0)
        m_col = message(0)
        m_col["vitals"]["spo2_pct"] = 90
        r_acc = p.process(fixtures.topic_for(m_acc), fixtures.payload(m_acc), received_at=received(m_acc))
        r_dup = p.process(fixtures.topic_for(m_dup), fixtures.payload(m_dup), received_at=received(m_dup))
        r_col = p.process(fixtures.topic_for(m_col), fixtures.payload(m_col), received_at=received(m_col))
        r_rej = p.process(fixtures.topic_for("MON-501"), b"{bad", received_at=received(m_acc))

        expected = [
            (r_acc, f"{DEFAULT_KAFKA_TOPIC_PREFIX}.accepted", b"Patient_1001"),
            (r_dup, f"{DEFAULT_KAFKA_TOPIC_PREFIX}.duplicates", b"Patient_1001"),
            (r_col, f"{DEFAULT_KAFKA_TOPIC_PREFIX}.duplicates", b"Patient_1001"),
            (r_rej, f"{DEFAULT_KAFKA_TOPIC_PREFIX}.rejected", None),
        ]
        for res, exp_topic, exp_key in expected:
            rec = {"record_version": RECORD_VERSION, "status": res.status.value}
            topic, key, value = kafka_message_for(res, rec, DEFAULT_KAFKA_TOPIC_PREFIX)
            self.assertEqual((topic, key, value), (exp_topic, exp_key, encode_json(rec)))

    def test_buffer_error_polls_and_retries(self):
        holder = {}

        def factory(cfg):
            holder["p"] = FakeProducer(cfg, raise_buffer_once=True)
            return holder["p"]

        pub = EdgeKafkaPublisher(producer_factory=factory)
        pub.publish_batch([("smart-hospital.vitals.accepted", b"Patient_1", b"{}")])
        self.assertEqual(holder["p"].polls, [0.1])
        self.assertEqual(pub.published, 1)

    def test_delivery_error_and_timeout_raise(self):
        pub_err = EdgeKafkaPublisher(producer_factory=lambda cfg: FakeProducer(cfg, error="broker_down"))
        with self.assertRaisesRegex(KafkaDeliveryError, "broker_down"):
            pub_err.publish_batch([("t", None, b"{}")])
        self.assertEqual((pub_err.errors, pub_err.published), (1, 0))

        pub_to = EdgeKafkaPublisher(producer_factory=lambda cfg: FakeProducer(cfg, remaining=1))
        with self.assertRaisesRegex(KafkaDeliveryError, "expiré"):
            pub_to.publish_batch([("t", None, b"{}")])
        self.assertEqual((pub_to.flush_timeouts, pub_to.errors, pub_to.published), (1, 1, 0))


class KafkaConfigTest(unittest.TestCase):
    def test_production_defaults_and_no_kafka_flag(self):
        prod = config_from_args(build_parser().parse_args([]), env={})
        self.assertTrue(prod.use_kafka)
        self.assertEqual(prod.describe()["kafka"]["topic_prefix"], DEFAULT_KAFKA_TOPIC_PREFIX)

        disabled = config_from_args(build_parser().parse_args(["--no-kafka"]), env={})
        self.assertFalse(disabled.use_kafka)
        self.assertFalse(disabled.describe()["kafka"]["enabled"])

        test_cfg = config_from_args(build_parser().parse_args(["--instance", INSTANCE_TEST]), env={})
        self.assertFalse(test_cfg.use_kafka)

    def test_invalid_kafka_options_rejected(self):
        for kwargs in ({"kafka_bootstrap_servers": " "}, {"kafka_topic_prefix": ""},
                       {"kafka_timeout_s": 0}, {"kafka_compression": "brotli"}):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ConfigError):
                    EdgeMqttConfig(**kwargs).validate()


class SubscriberKafkaTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.events = []

    def make(self, *, producer_kwargs=None, **config_overrides):
        producer_kwargs = producer_kwargs or {}
        holder = {}
        config = EdgeMqttConfig(output_root=Path(self.tmp.name), connect_timeout_s=2, **config_overrides)

        def client_factory(_cfg):
            holder["mqtt"] = FakeClient(self.events)
            return holder["mqtt"]

        def kafka_factory(cfg):
            holder["kafka"] = FakeProducer(cfg, self.events, **producer_kwargs)
            return holder["kafka"]

        sub = EdgeSubscriber(config, client_factory=client_factory, kafka_factory=kafka_factory)
        self.addCleanup(sub.close)
        return sub, holder

    def connect(self, sub, holder):
        sub.start()
        holder["mqtt"].broker_connect()
        holder["mqtt"].broker_suback(1)
        self.assertTrue(sub.wait_ready(1))

    def test_order_is_fsync_then_kafka_flush_then_mqtt_ack(self):
        sub, holder = self.make()
        self.connect(sub, holder)
        m_rep = fixtures.replay()
        m_syn = message(0)
        m_dup = message(0)
        m_fast = message(1)
        m_fast["simulation"]["speed"] = 10.0   # rejeté par D177 (test_flow_on_production)

        with mock.patch("edge.outputs.os.fsync",
                        side_effect=lambda fd: (self.events.append(("fsync",)), REAL_FSYNC(fd))):
            for i, (topic, payload) in enumerate((
                (fixtures.topic_for(m_rep), fixtures.payload(m_rep)),
                (fixtures.topic_for(m_syn), fixtures.payload(m_syn)),
                (fixtures.topic_for(m_dup), fixtures.payload(m_dup)),
                (fixtures.topic_for(m_fast), fixtures.payload(m_fast)),
            ), 1):
                holder["mqtt"].broker_publish(topic, payload, mid=i)
            self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 4))

        sub.request_stop("test")
        self.assertEqual(sub.close(), COMPLETED)

        fsync_idx = next(i for i, e in enumerate(self.events) if e[0] == "fsync")
        flush_idx = next(i for i, e in enumerate(self.events) if e[0] == "kafka_flush")
        ack_idx = next(i for i, e in enumerate(self.events) if e[0] == "ack")
        self.assertLess(fsync_idx, flush_idx)
        self.assertLess(flush_idx, ack_idx)

        produced = holder["kafka"].produced
        self.assertEqual(len(produced), 4)
        self.assertEqual([t for t, _, _ in produced], [
            "smart-hospital.vitals.accepted",
            "smart-hospital.vitals.accepted",
            "smart-hospital.vitals.duplicates",
            "smart-hospital.vitals.rejected",
        ])
        self.assertEqual([k for _, k, _ in produced], [b"Patient_13", b"Patient_1001", b"Patient_1001", None])

        accepted_envs = [json.loads(v) for t, _, v in produced if t.endswith(".accepted")]
        self.assertEqual([e["record_version"] for e in accepted_envs], [RECORD_VERSION, RECORD_VERSION])
        rejected_env = json.loads(produced[3][2])
        self.assertEqual(rejected_env["rejection"]["reason"], "test_flow_on_production")

        metrics = json.loads((sub.directory / "metrics.json").read_text(encoding="utf-8"))
        self.assertTrue(metrics["kafka"]["enabled"])
        self.assertEqual(metrics["kafka"]["published"], 4)
        self.assertEqual(metrics["acks"]["sent"], 4)

    def test_kafka_error_sends_no_mqtt_ack_and_fails(self):
        sub, holder = self.make(producer_kwargs={"error": "broker_unavailable"})
        self.connect(sub, holder)
        m = message(0)
        holder["mqtt"].broker_publish(fixtures.topic_for(m), fixtures.payload(m), mid=1)
        self.assertTrue(wait_for(lambda: sub._worker_done.is_set()))
        self.assertEqual(sub.close(), FAILED)
        self.assertEqual(holder["mqtt"].acks, [])
        self.assertEqual(sub.termination["reason"], "kafka_error")
        self.assertEqual(exit_code(sub), 1)
        manifest = json.loads((sub.directory / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["counters"]["acks"]["sent"], 0)
        self.assertEqual(manifest["counters"]["acks"]["pending"], 1)
        self.assertEqual(manifest["counters"]["kafka"]["errors"], 1)

    def test_write_error_skips_kafka_and_mqtt_ack(self):
        sub, holder = self.make()
        self.connect(sub, holder)
        with mock.patch("edge.outputs.os.fsync", side_effect=OSError(28, "No space left on device")):
            holder["mqtt"].broker_publish(fixtures.topic_for(message(0)), fixtures.payload(message(0)), mid=1)
            self.assertTrue(wait_for(lambda: sub._worker_done.is_set()))
        self.assertEqual(sub.close(), FAILED)
        self.assertEqual(sub.termination["reason"], "write_error")
        self.assertEqual(holder["kafka"].produced, [])
        self.assertEqual(holder["mqtt"].acks, [])


if __name__ == "__main__":
    unittest.main()
