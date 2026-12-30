"""Producteur Kafka de l'Edge (J2.5.3, D178 à D180).

Publication par lot sur l'instance de production uniquement (l'instance de test et --input-jsonl n'instancient
jamais de producteur Kafka, D172). Les enveloppes JSONL (record_version=1) sont routées selon TARGET_BY_STATUS
vers <préfixe>.{accepted,rejected,duplicates}, avec la clé patient_id sur .accepted/.duplicates (D32, D179).
"""
from __future__ import annotations

from collections import Counter

from edge.models import EdgeResult, Status
from edge.outputs import ACCEPTED, DUPLICATES, REJECTED, TARGET_BY_STATUS, encode_json

DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"   # D76 : IPv4 explicite
DEFAULT_KAFKA_TOPIC_PREFIX = "smart-hospital.vitals"   # D179
DEFAULT_KAFKA_TIMEOUT_S = 10.0                         # D180
DEFAULT_KAFKA_COMPRESSION = "none"                     # K-Q5
KAFKA_COMPRESSIONS = ("none", "lz4", "snappy", "gzip", "zstd")
KAFKA_TOPIC_SUFFIXES = (ACCEPTED, REJECTED, DUPLICATES)


class KafkaDeliveryError(RuntimeError):
    """Erreur ou délai dépassé lors de la livraison d'un lot vers Kafka."""


def default_producer_factory(config: dict):
    """Fabrique par défaut utilisant confluent-kafka (import différé, D151)."""
    import confluent_kafka

    return confluent_kafka.Producer(config)


def kafka_message_for(result: EdgeResult, record: dict, topic_prefix: str) -> tuple[str, bytes | None, bytes]:
    """Construit (topic, key, value) pour Kafka à partir d'un EdgeResult et de son enveloppe."""
    topic = f"{topic_prefix}.{TARGET_BY_STATUS[result.status]}"
    key = None if result.status is Status.REJECTED else result.message["patient_id"].encode("utf-8")
    return topic, key, encode_json(record)


class EdgeKafkaPublisher:
    """Producteur Kafka synchrone par lot (acks=all, idempotence active, D180)."""

    def __init__(self, *, bootstrap_servers: str = DEFAULT_KAFKA_BOOTSTRAP_SERVERS,
                 client_id: str = "smart-hospital-edge", topic_prefix: str = DEFAULT_KAFKA_TOPIC_PREFIX,
                 timeout_s: float = DEFAULT_KAFKA_TIMEOUT_S, compression_type: str = DEFAULT_KAFKA_COMPRESSION,
                 producer_factory=None):
        self.bootstrap_servers = bootstrap_servers
        self.client_id = client_id
        self.topic_prefix = topic_prefix
        self.timeout_s = timeout_s
        self.compression_type = compression_type
        self._producer_factory = producer_factory or default_producer_factory
        self._producer = None
        self.published = 0
        self.published_by_topic: Counter[str] = Counter()
        self.errors = 0
        self.flush_timeouts = 0
        self.last_error: str | None = None

    def producer_config(self) -> dict:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "acks": "all",
            "enable.idempotence": True,
            "delivery.timeout.ms": max(1, int(round(self.timeout_s * 1000))),
            "compression.type": self.compression_type,
        }

    def start(self) -> None:
        if self._producer is None:
            self._producer = self._producer_factory(self.producer_config())

    def publish_batch(self, items: list[tuple[str, bytes | None, bytes]]) -> None:
        """Produit tout le lot puis attend 100 % des acquittements Kafka ; lève KafkaDeliveryError sinon."""
        if not items:
            return
        if self._producer is None:
            self.start()
        errors: list[str] = []
        delivered = 0

        def on_delivery(err, _msg) -> None:
            nonlocal delivered
            if err is not None:
                errors.append(str(err))
            else:
                delivered += 1

        for topic, key, value in items:
            try:
                self._producer.produce(topic, value=value, key=key, on_delivery=on_delivery)
            except BufferError:
                self._producer.poll(0.1)
                self._producer.produce(topic, value=value, key=key, on_delivery=on_delivery)

        remaining = self._producer.flush(self.timeout_s)
        if errors:
            detail = f"{len(errors)} erreur(s) de livraison Kafka : {errors[0]}"
            self._record_error(detail)
            raise KafkaDeliveryError(detail)
        if remaining or delivered != len(items):
            self.flush_timeouts += 1
            detail = (f"délai Kafka expiré ({self.timeout_s:g} s) : {delivered}/{len(items)} livré(s), "
                      f"{remaining} en file")
            self._record_error(detail)
            raise KafkaDeliveryError(detail)

        self.published += len(items)
        for topic, _, _ in items:
            self.published_by_topic[topic] += 1

    def close(self) -> None:
        if self._producer is not None:
            self._producer.flush(self.timeout_s)

    def _record_error(self, detail: str) -> None:
        self.errors += 1
        self.last_error = detail

    def topics(self) -> dict[str, str]:
        return {suffix: f"{self.topic_prefix}.{suffix}" for suffix in KAFKA_TOPIC_SUFFIXES}

    def metrics(self) -> dict:
        return {
            "enabled": True,
            "bootstrap_servers": self.bootstrap_servers,
            "topics": self.topics(),
            "published": self.published,
            "published_by_topic": dict(sorted(self.published_by_topic.items())),
            "errors": self.errors,
            "flush_timeouts": self.flush_timeouts,
            "last_error": self.last_error,
        }
