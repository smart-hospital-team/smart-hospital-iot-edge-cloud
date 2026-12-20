"""Publication des messages : JSONL (essais, D67) ou MQTT (paho-mqtt, D61).

Les octets reçus sont publiés tels quels : un message est sérialisé une seule fois, donc une
retransmission QoS 1 renvoie exactement le même contenu, sent_time compris (D47).
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Protocol

from simulator.config import DEFAULT_CONNECT_TIMEOUT_S

log = logging.getLogger(__name__)


class PublishError(Exception):
    """Échec de connexion ou de publication."""


@dataclass(frozen=True)
class FlushResult:
    published: int
    acknowledged: int
    pending: int
    failed: int


class Publisher(Protocol):
    """Protocole de publication. Un décorateur doit transmettre TOUTES les méthodes (D101)."""

    def describe(self) -> dict: ...
    def connect(self) -> None: ...
    def publish(self, topic: str, payload: bytes, *, qos: int, retain: bool) -> None: ...
    def flush(self, timeout_s: float) -> FlushResult: ...
    def connection_stats(self) -> dict | None: ...
    def pending(self) -> int: ...          # D101 : messages non acquittés (0 en JSONL)
    def is_connected(self) -> bool: ...    # D101 : toujours vrai en JSONL
    def close(self) -> None: ...


class JsonlPublisher:
    """Écrit une ligne par message : {"topic":...,"qos":...,"retain":...,"payload":<octets exacts>}.

    Le payload est inséré tel quel (JSON compact valide) : la ligne reste un JSON valide et
    conserve exactement les octets qui seraient publiés. Aucun accusé réseau : un message écrit
    est considéré comme acquitté.
    """

    def __init__(self, path: Path):
        self.path = path
        self._file = None
        self._published = 0

    def describe(self) -> dict:
        return {"type": "jsonl", "path": self.path.name}

    def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("wb")

    def publish(self, topic: str, payload: bytes, *, qos: int, retain: bool) -> None:
        if self._file is None:
            raise PublishError("JsonlPublisher non connecté")
        header = (f'{{"topic":"{topic}","qos":{qos},"retain":{"true" if retain else "false"},"payload":'
                  ).encode("utf-8")
        self._file.write(header + payload + b"}\n")
        self._published += 1

    def flush(self, timeout_s: float) -> FlushResult:
        if self._file is not None:
            self._file.flush()
        return FlushResult(self._published, self._published, 0, 0)

    def connection_stats(self) -> None:
        return None  # aucune connexion réseau : stats.mqtt = null

    def pending(self) -> int:
        return 0     # un message écrit est considéré comme acquitté

    def is_connected(self) -> bool:
        return True  # aucune connexion réseau à perdre

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


def _default_client_factory(client_id: str):
    import paho.mqtt.client as mqtt  # import différé : inutile en mode JSONL et dans les tests

    client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                         protocol=mqtt.MQTTv311, clean_session=True)
    return client


class MqttPublisher:
    """Un seul client MQTT partagé par les 53 appareils (D61), QoS 1, retain false (D31).

    Suivi des accusés : un message est « en attente » entre publish() et la réception du PUBACK
    (callback on_publish). Le PUBACK peut arriver avant le retour de publish() : il est mémorisé.

    Connexion (D74) :
    - connexion initiale (TCP puis CONNACK) bornée par connect_timeout_s. En cas d'échec, le client
      est fermé (thread réseau arrêté) avant de lever PublishError : aucune tentative ne continue
      en arrière-plan ;
    - reconnexion automatique par le thread réseau de paho : délai de 1 s, doublé à chaque échec,
      plafonné à 10 s (120 s par défaut dans paho) ;
    - les messages QoS 1 non acquittés restent dans la file de paho et sont renvoyés après la
      reconnexion, avec des octets identiques (sent_time compris, D47). Un abonné peut alors recevoir
      des doublons : la déduplication revient à l'Edge, sur message_id (D56) ;
    - connection_stats() compte les déconnexions, reconnexions et tentatives échouées (stats.mqtt).
    """

    MAX_INFLIGHT = 100  # > 53 messages par top (la valeur par défaut de paho est 20)
    SUCCESS = 0         # paho.mqtt.enums.MQTTErrorCode.MQTT_ERR_SUCCESS
    NO_CONN = 4         # paho.mqtt.enums.MQTTErrorCode.MQTT_ERR_NO_CONN : message mis en file
    RECONNECT_MIN_DELAY_S = 1
    RECONNECT_MAX_DELAY_S = 10  # D74
    REFUSAL_REPORT_INTERVAL_S = 60.0  # D101 : au plus un bilan des refus par minute

    def __init__(self, host: str, port: int, client_id: str, *,
                 connect_timeout_s: float = DEFAULT_CONNECT_TIMEOUT_S, keepalive_s: int = 60,
                 client_factory: Callable[[str], object] | None = None):
        if not connect_timeout_s > 0:
            raise ValueError("connect_timeout_s doit être > 0")
        self.host, self.port, self.client_id = host, port, client_id
        self.connect_timeout_s, self.keepalive_s = float(connect_timeout_s), keepalive_s
        self._client = (client_factory or _default_client_factory)(client_id)
        self._client.max_inflight_messages_set(self.MAX_INFLIGHT)
        self._client.reconnect_delay_set(min_delay=self.RECONNECT_MIN_DELAY_S,
                                         max_delay=self.RECONNECT_MAX_DELAY_S)
        self._client.connect_timeout = self.connect_timeout_s  # phase TCP (paho : 5 s par défaut)
        self._client.on_connect = self._on_connect
        self._client.on_connect_fail = self._on_connect_fail
        self._client.on_publish = self._on_publish
        self._client.on_disconnect = self._on_disconnect
        self._connected = threading.Event()  # issue de la connexion initiale (succès ou échec)
        self._connect_failure: str | None = None
        self._cond = threading.Condition()
        self._inflight: set[int] = set()
        self._early_acks: set[int] = set()
        self._published = self._acknowledged = self._failed = 0
        self._last_refusal_report: float | None = None  # D101 : journalisation limitée des refus
        # État et statistiques de connexion (protégés par self._cond).
        self._ever_connected = self._link_up = self._closing = False
        self._disconnections = self._reconnections = self._failed_reconnect_attempts = 0
        self._loop_started = False

    def describe(self) -> dict:
        return {"type": "mqtt", "host": self.host, "port": self.port, "client_id": self.client_id,
                "protocol": "MQTTv311", "clean_session": True, "max_inflight": self.MAX_INFLIGHT,
                "connect_timeout_s": self.connect_timeout_s, "keepalive_s": self.keepalive_s,
                "reconnect_delay_s": {"min": self.RECONNECT_MIN_DELAY_S, "max": self.RECONNECT_MAX_DELAY_S}}

    def connection_stats(self) -> dict:
        """Compteurs repris dans stats.mqtt du manifeste.

        disconnections : pertes d'une connexion établie (la déconnexion volontaire de close() n'est
        pas comptée) ; reconnections : connexions réussies après la première ;
        failed_reconnect_attempts : tentatives de reconnexion échouées (TCP refusé, connexion
        fermée ou refusée avant CONNACK).
        """
        with self._cond:
            return {"disconnections": self._disconnections, "reconnections": self._reconnections,
                    "failed_reconnect_attempts": self._failed_reconnect_attempts}

    # -- callbacks (thread réseau de paho) --------------------------------------------
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        failure = getattr(reason_code, "is_failure", reason_code != 0)
        reconnected = refused = False
        with self._cond:
            if failure:
                if self._ever_connected:
                    self._failed_reconnect_attempts += 1
                    refused = True
                else:
                    self._connect_failure = f"connexion MQTT refusée : {reason_code}"
            else:
                reconnected = self._ever_connected
                if reconnected:
                    self._reconnections += 1
                self._ever_connected = self._link_up = True
            count = self._reconnections
        if reconnected:
            log.warning("reconnexion MQTT n° %d à %s:%d : renvoi des messages QoS 1 non acquittés",
                        count, self.host, self.port)
        elif refused:
            log.warning("reconnexion MQTT refusée par le broker : %s", reason_code)
        self._connected.set()

    def _on_connect_fail(self, client, userdata):
        """Tentative de connexion TCP échouée dans le thread réseau (reconnexion)."""
        with self._cond:
            if self._closing or not self._ever_connected:
                return
            self._failed_reconnect_attempts += 1
        log.warning("tentative de reconnexion MQTT à %s:%d échouée ; nouvel essai dans au plus %d s",
                    self.host, self.port, self.RECONNECT_MAX_DELAY_S)

    def _on_disconnect(self, client, userdata, flags, reason_code, properties=None):
        lost = early_failure = False
        with self._cond:
            if self._closing:
                pass  # déconnexion demandée par close()
            elif self._link_up:
                self._disconnections += 1
                lost = True
            elif self._ever_connected:
                self._failed_reconnect_attempts += 1  # connexion fermée avant CONNACK
            elif self._connect_failure is None:
                self._connect_failure = f"connexion fermée par le broker avant CONNACK : {reason_code}"
                early_failure = True
            self._link_up = False
        if lost:
            log.warning("connexion MQTT perdue (%s) : reconnexion automatique, délai de %d à %d s ; "
                        "les messages QoS 1 non acquittés sont conservés", reason_code,
                        self.RECONNECT_MIN_DELAY_S, self.RECONNECT_MAX_DELAY_S)
        elif early_failure:
            self._connected.set()  # réveille connect() sans attendre la fin du délai

    def _on_publish(self, client, userdata, mid, reason_code=None, properties=None):
        with self._cond:
            if mid in self._inflight:
                self._inflight.discard(mid)
                self._acknowledged += 1
            else:
                self._early_acks.add(mid)
            self._cond.notify_all()

    # -- API Publisher ------------------------------------------------------------------
    def connect(self) -> None:
        """Connexion initiale : TCP puis CONNACK, le tout en connect_timeout_s au plus (D74).

        En cas d'échec, le client est fermé avant de lever PublishError.
        """
        deadline = time.monotonic() + self.connect_timeout_s
        try:
            self._client.connect(self.host, self.port, self.keepalive_s)
        except OSError as exc:
            self.close()
            raise PublishError(f"connexion MQTT impossible à {self.host}:{self.port} : {exc}") from exc
        self._client.loop_start()
        self._loop_started = True
        if not self._connected.wait(max(0.0, deadline - time.monotonic())):
            self.close()
            raise PublishError(f"pas de CONNACK de {self.host}:{self.port} en {self.connect_timeout_s:g} s")
        if self._connect_failure:
            self.close()
            raise PublishError(f"{self._connect_failure} ({self.host}:{self.port})")

    def publish(self, topic: str, payload: bytes, *, qos: int, retain: bool) -> None:
        info = self._client.publish(topic, payload, qos=qos, retain=retain)
        rc = int(info.rc)
        report = None
        with self._cond:
            if rc not in (self.SUCCESS, self.NO_CONN):
                # D101 : chaque refus est compté ; la journalisation est limitée au premier refus,
                # puis à un bilan au plus toutes les REFUSAL_REPORT_INTERVAL_S (bilan final : ReplayRunner).
                self._failed += 1
                now = time.monotonic()
                if self._last_refusal_report is None:
                    report = "first"
                    self._last_refusal_report = now
                elif now - self._last_refusal_report >= self.REFUSAL_REPORT_INTERVAL_S:
                    report = "summary"
                    self._last_refusal_report = now
                failed = self._failed
            else:
                self._published += 1
                if info.mid in self._early_acks:
                    self._early_acks.discard(info.mid)
                    self._acknowledged += 1
                else:
                    self._inflight.add(info.mid)
                return
        if report == "first":
            log.error("publication refusée par paho (rc=%s) sur %s ; les refus suivants sont comptés et "
                      "résumés au plus toutes les %.0f s", rc, topic, self.REFUSAL_REPORT_INTERVAL_S)
        elif report == "summary":
            log.error("%d publication(s) refusée(s) par paho depuis le début du run (dernier rc=%s)", failed, rc)

    def pending(self) -> int:
        """D101 : messages publiés sans PUBACK (en vol, en file chez paho, conservés pendant une coupure)."""
        with self._cond:
            return len(self._inflight)

    def is_connected(self) -> bool:
        """D101 : vrai si la connexion au broker est établie (fausse pendant une coupure)."""
        with self._cond:
            return self._link_up

    def flush(self, timeout_s: float) -> FlushResult:
        """Attend les accusés QoS 1 (au plus timeout_s). À appeler AVANT close()."""
        deadline = time.monotonic() + timeout_s
        with self._cond:
            while self._inflight:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._cond.wait(min(remaining, 0.1))
            return FlushResult(self._published, self._acknowledged, len(self._inflight), self._failed)

    def close(self) -> None:
        """Déconnexion volontaire (DISCONNECT) puis arrêt du thread réseau. Idempotent.

        N'attend aucun accusé : les messages encore en attente à cet instant sont abandonnés, d'où
        l'appel préalable à flush() (fin de run, D68).
        """
        with self._cond:
            self._closing = True
        if self._loop_started:
            self._client.disconnect()
            self._client.loop_stop()
            self._loop_started = False
