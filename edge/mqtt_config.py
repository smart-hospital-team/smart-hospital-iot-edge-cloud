"""Configuration de l'abonné MQTT de l'Edge (J2.5.1-C, D92, D157, D159).

Configuration explicite, enregistrée dans le manifeste de l'Edge sans aucun secret. Les identifiants MQTT ne
sont jamais lus depuis le dépôt : ils viennent des variables d'environnement SMART_HOSPITAL_EDGE_MQTT_USERNAME
et SMART_HOSPITAL_EDGE_MQTT_PASSWORD. Le broker de développement (compose.yaml, D73) est anonyme.

QoS et abonnement sont explicites, mais **fixés** : QoS 1 (D31, D159) et le seul topic v2 de l'instance.
- Instance de production (défaut, inchangée depuis J2.5.1) : smart-hospital/v2/devices/+/vitals (D92).
- Instance de test (J2.5.2-C, D70 point 4, D172) : smart-hospital-test/v2/devices/+/vitals, identifiant client et
  sorties propres (smart-hospital-edge-test, runs/edge-test). L'identifiant client et le répertoire de sorties de
  la production lui sont refusés : elle ne reprend jamais la session persistante ni les sorties de la production.
Toute autre valeur est refusée au démarrage.
"""
from __future__ import annotations

import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Mapping

from edge.config import (DEFAULT_DUPLICATE_WINDOW, DEFAULT_LATE_THRESHOLD_MS, INSTANCE_PRODUCTION, INSTANCE_TEST,
                         INSTANCES, PRODUCTION_TOPIC_ROOT, PROJECT_ROOT, TEST_TOPIC_ROOT, TOPIC_VERSION_SEGMENT)
from edge.kafka_producer import (DEFAULT_KAFKA_BOOTSTRAP_SERVERS, DEFAULT_KAFKA_COMPRESSION, DEFAULT_KAFKA_TIMEOUT_S,
                                 DEFAULT_KAFKA_TOPIC_PREFIX, KAFKA_COMPRESSIONS)

PRODUCTION_SUBSCRIPTION = f"{PRODUCTION_TOPIC_ROOT}/{TOPIC_VERSION_SEGMENT}/devices/+/vitals"   # D92
TEST_SUBSCRIPTION = f"{TEST_TOPIC_ROOT}/{TOPIC_VERSION_SEGMENT}/devices/+/vitals"               # D146, D172
ENV_USERNAME = "SMART_HOSPITAL_EDGE_MQTT_USERNAME"
ENV_PASSWORD = "SMART_HOSPITAL_EDGE_MQTT_PASSWORD"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "runs" / "edge"   # runs/ est exclu de git (D62)
TEST_OUTPUT_ROOT = PROJECT_ROOT / "runs" / "edge-test"   # instance de test (D172)
PRODUCTION_CLIENT_ID = "smart-hospital-edge"
TEST_CLIENT_ID = "smart-hospital-edge-test"


def instance_defaults(instance: str) -> dict:
    """Abonnement, identifiant client, sorties et Kafka par défaut de l'instance (D160, D172, D178)."""
    if instance == INSTANCE_TEST:
        return {"subscription": TEST_SUBSCRIPTION, "client_id": TEST_CLIENT_ID, "output_root": TEST_OUTPUT_ROOT,
                "kafka_enabled": False}
    return {"subscription": PRODUCTION_SUBSCRIPTION, "client_id": PRODUCTION_CLIENT_ID,
            "output_root": DEFAULT_OUTPUT_ROOT, "kafka_enabled": True}


class ConfigError(ValueError):
    """Configuration invalide : rien n'est démarré."""


@dataclass(frozen=True)
class EdgeMqttConfig:
    host: str = "127.0.0.1"                    # D76 : 127.0.0.1 et non localhost (broker publié sur 127.0.0.1)
    port: int = 1883
    client_id: str = PRODUCTION_CLIENT_ID      # identifiant stable : la session persistante lui est attachée
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    keepalive_s: int = 60
    qos: int = 1                               # D31, D159 : fixé
    subscription: str = PRODUCTION_SUBSCRIPTION  # D92 : fixé
    clean_session: bool = False                # session persistante : renvoi des messages non acquittés (D159)
    connect_timeout_s: float = 10.0            # connexion initiale (D74) ; 0 = attente sans limite
    reconnect_min_delay_s: int = 1             # D74
    reconnect_max_delay_s: int = 10            # D74
    output_root: Path = DEFAULT_OUTPUT_ROOT
    queue_max: int = 1000                      # file bornée entre le thread réseau et le traitement
    batch_max: int = 100                       # réceptions par lot d'écriture (un fsync par fichier et par lot)
    duplicate_window: int = DEFAULT_DUPLICATE_WINDOW   # 256, D155 : inchangé pendant C
    late_threshold_ms: float | None = DEFAULT_LATE_THRESHOLD_MS   # désactivé, D158
    max_messages: int | None = None            # essais : arrêt après N réceptions traitées
    instance: str = INSTANCE_PRODUCTION        # D172 : production (défaut, inchangée) ou test
    kafka_enabled: bool | None = None          # D178 : défaut True en production, False en test (D172)
    kafka_bootstrap_servers: str = DEFAULT_KAFKA_BOOTSTRAP_SERVERS
    kafka_topic_prefix: str = DEFAULT_KAFKA_TOPIC_PREFIX
    kafka_timeout_s: float = DEFAULT_KAFKA_TIMEOUT_S
    kafka_compression: str = DEFAULT_KAFKA_COMPRESSION

    @property
    def use_kafka(self) -> bool:
        return self.instance == INSTANCE_PRODUCTION and self.kafka_enabled is not False

    def validate(self) -> "EdgeMqttConfig":
        problems = []
        if self.qos != 1:
            problems.append(f"qos {self.qos} refusé : seul QoS 1 est pris en charge (D31, D159)")
        if self.instance not in INSTANCES:
            problems.append(f"instance {self.instance!r} inconnue : {', '.join(INSTANCES)}")
        elif self.instance == INSTANCE_PRODUCTION:
            if self.subscription != PRODUCTION_SUBSCRIPTION:
                problems.append(f"abonnement {self.subscription!r} refusé : seul {PRODUCTION_SUBSCRIPTION} est permis "
                                "à l'instance de production (D92)")
        else:
            if self.subscription != TEST_SUBSCRIPTION:
                problems.append(f"abonnement {self.subscription!r} refusé : l'instance de test ne s'abonne qu'à "
                                f"{TEST_SUBSCRIPTION} (D146, D172)")
            if self.client_id == PRODUCTION_CLIENT_ID:
                problems.append(f"identifiant client {PRODUCTION_CLIENT_ID!r} refusé à l'instance de test : il porte "
                                "la session persistante de la production (D160, D172)")
            if Path(self.output_root).resolve() == DEFAULT_OUTPUT_ROOT.resolve():
                problems.append(f"sorties {DEFAULT_OUTPUT_ROOT} refusées à l'instance de test : ce sont celles de la "
                                "production (D157, D172)")
            if self.kafka_enabled is True:
                problems.append("sortie Kafka interdite sur l'instance de test (D172, D178)")
        if not self.kafka_bootstrap_servers.strip():
            problems.append("kafka_bootstrap_servers vide")
        if not self.kafka_topic_prefix.strip():
            problems.append("kafka_topic_prefix vide")
        if self.kafka_timeout_s <= 0:
            problems.append("kafka_timeout_s doit être > 0")
        if self.kafka_compression not in KAFKA_COMPRESSIONS:
            problems.append(f"kafka_compression invalide : {self.kafka_compression!r}")
        if not self.host:
            problems.append("hôte vide")
        if not 1 <= self.port <= 65535:
            problems.append(f"port {self.port} hors de 1..65535")
        if not self.client_id or len(self.client_id.encode("utf-8")) > 65535:
            problems.append("client_id vide ou trop long")
        if self.password is not None and self.username is None:
            problems.append(f"mot de passe sans nom d'utilisateur ({ENV_PASSWORD} sans {ENV_USERNAME})")
        if self.keepalive_s < 5:
            problems.append("keepalive_s doit être >= 5")
        if self.connect_timeout_s < 0:
            problems.append("connect_timeout_s doit être >= 0 (0 = sans limite)")
        if not 1 <= self.reconnect_min_delay_s <= self.reconnect_max_delay_s:
            problems.append("délais de reconnexion : 1 <= min <= max")
        if self.queue_max < 1 or self.batch_max < 1:
            problems.append("queue_max et batch_max doivent être >= 1")
        if self.duplicate_window < 0:
            problems.append("duplicate_window doit être >= 0")
        if self.late_threshold_ms is not None and not self.late_threshold_ms > 0:
            problems.append("late_threshold_ms doit être > 0 s'il est défini")
        if self.max_messages is not None and self.max_messages < 1:
            problems.append("max_messages doit être >= 1 s'il est défini")
        if problems:
            raise ConfigError(" ; ".join(problems))
        return self

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, **values) -> "EdgeMqttConfig":
        """Configuration avec les identifiants lus dans l'environnement (jamais dans le dépôt)."""
        env = os.environ if env is None else env
        username = env.get(ENV_USERNAME) or None
        password = env.get(ENV_PASSWORD) or None
        return cls(username=username, password=password, **values).validate()

    def describe(self) -> dict:
        """Configuration enregistrée dans le manifeste : sans mot de passe."""
        data = asdict(self)
        data.pop("password")
        for key in ("kafka_enabled", "kafka_bootstrap_servers", "kafka_topic_prefix",
                    "kafka_timeout_s", "kafka_compression"):
            data.pop(key)
        data["password_set"] = self.password is not None
        data["output_root"] = str(self.output_root)
        data["protocol"] = "MQTTv311"
        data["manual_ack"] = True
        enabled = self.use_kafka
        data["kafka"] = {
            "enabled": enabled,
            "bootstrap_servers": self.kafka_bootstrap_servers if enabled else None,
            "topic_prefix": self.kafka_topic_prefix if enabled else None,
            "timeout_s": self.kafka_timeout_s if enabled else None,
            "compression": self.kafka_compression if enabled else None,
        }
        return data
