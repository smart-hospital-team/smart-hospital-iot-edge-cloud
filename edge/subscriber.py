"""Abonné MQTT de l'Edge (J2.5.1-C, D92, D156 à D159).

Flux : thread réseau de paho → file bornée → fil de traitement (EdgeProcessor) → sorties JSONL (flush + fsync)
→ accusé MQTT (PUBACK).

- Abonnement : seul le topic v2 de l'instance, QoS 1 : production (D92, défaut) ou test (D172) ; session
  persistante (clean_session = False). Le broker garde ainsi l'abonnement et les messages non acquittés pendant
  une coupure ou un arrêt de l'Edge. Les deux instances ont le même traitement, les mêmes sorties et les mêmes
  accusés ; seuls l'abonnement, la racine de topic acceptée (E0), l'identifiant client et les sorties diffèrent.
- Accusé manuel (paho-mqtt 2.2.0, manual_ack=True) : le PUBACK d'une réception n'est demandé qu'après le fsync de
  sa ligne (D159). Il n'est envoyé que sur la connexion qui a reçu le message (numéro de connexion « epoch ») :
  après une reconnexion, paho vide sa file d'envoi, et le broker renvoie de lui-même les messages non acquittés.
  « Accusé envoyé » signifie « remis à paho sur la connexion vivante » : MQTT ne confirme pas la réception d'un
  PUBACK. Un accusé perdu provoque une nouvelle livraison, caractérisée par la déduplication (D155).
- Le callback réseau ne fait que dater et mettre en file : le traitement, l'écriture et l'accusé sont faits par
  le fil de traitement. Si la file est pleine, le thread réseau attend (contre-pression), et rien n'est perdu ni
  acquitté. Le broker limite d'ailleurs les messages QoS 1 en vol vers un abonné (20 par défaut pour Mosquitto).
- Erreur d'écriture : aucun accusé pour le lot, puis arrêt (statut « failed »). Les messages non acquittés
  restent au broker, qui les renverra à la prochaine session.
- Arrêt demandé (signal, max_messages) : la file est vidée (traitement, écriture, accusé), puis DISCONNECT. Une
  réception arrivée après la dernière vidange n'est ni traitée ni acquittée : elle est comptée
  (receptions.not_processed), et le broker la renverra.
- État de l'Edge en mémoire seulement (D156) : un redémarrage peut accepter de nouveau un message déjà écrit.
"""
from __future__ import annotations

import logging
import platform
import queue
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from importlib import metadata

from edge import EDGE_VERSION
from edge.config import SUPPORTED_SCHEMA_VERSION
from edge.checker import MessageChecker
from edge.kafka_producer import EdgeKafkaPublisher, KafkaDeliveryError, kafka_message_for
from edge.measures import Timing, peak_rss_bytes
from edge.models import Status
from edge.mqtt_config import EdgeMqttConfig
from edge.outputs import TARGET_BY_STATUS, EdgeOutputs, iso_utc, reception_record, write_json_atomic
from edge.processor import EdgeProcessor

log = logging.getLogger("edge.subscriber")

RUNNING, COMPLETED, INCOMPLETE, FAILED = "running", "completed", "incomplete", "failed"
MANIFEST_VERSION = 1


@dataclass(frozen=True)
class Reception:
    """Une réception MQTT, datée par le thread réseau, avant tout traitement."""

    seq: int               # rang de la réception dans le run de l'Edge (1, 2, ...)
    topic: str
    payload: bytes
    qos: int
    retain: bool
    dup: bool              # drapeau DUP du PUBLISH : renvoi par le broker
    mid: int
    epoch: int             # numéro de la connexion qui a reçu le message
    received_at: datetime  # horloge de l'Edge (UTC)
    t_received: float      # time.perf_counter() à la réception


def _default_client_factory(config: EdgeMqttConfig):
    import paho.mqtt.client as mqtt   # import différé : inutile aux tests sans réseau

    return mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=config.client_id,
                       protocol=mqtt.MQTTv311, clean_session=config.clean_session, manual_ack=True)


def _version(package: str) -> str | None:
    try:
        return metadata.version(package)
    except metadata.PackageNotFoundError:
        return None


class EdgeSubscriber:
    def __init__(self, config: EdgeMqttConfig, *, processor: EdgeProcessor | None = None, client_factory=None,
                 kafka_factory=None, clock=None, edge_run_id: str | None = None):
        self.config = config.validate()
        self.edge_run_id = edge_run_id or str(uuid.uuid4())
        self.directory = self.config.output_root / self.edge_run_id
        self.processor = processor or EdgeProcessor(MessageChecker(instance=self.config.instance),
                                                    duplicate_window=self.config.duplicate_window,
                                                    late_threshold_ms=self.config.late_threshold_ms)
        self._client_factory = client_factory or _default_client_factory
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self.kafka = (EdgeKafkaPublisher(
            bootstrap_servers=self.config.kafka_bootstrap_servers, client_id=self.config.client_id,
            topic_prefix=self.config.kafka_topic_prefix, timeout_s=self.config.kafka_timeout_s,
            compression_type=self.config.kafka_compression, producer_factory=kafka_factory,
        ) if self.config.use_kafka else None)
        self._queue: queue.Queue[Reception] = queue.Queue(maxsize=self.config.queue_max)
        self._lock = threading.Lock()
        self._ready = threading.Event()        # connecté et abonné avec le QoS demandé
        self._stop = threading.Event()
        self._worker_done = threading.Event()
        self._force = False
        self._closing = False
        self._closed = False
        self._fatal: tuple[str, str] | None = None
        self.termination = {"reason": None, "signal": None, "detail": None}
        self.status = "created"
        self.client = None
        self.outputs: EdgeOutputs | None = None
        self.started_at: datetime | None = None
        self.ended_at: datetime | None = None
        # Compteurs (protégés par self._lock).
        self._epoch = 0
        self._connected = False
        self.receptions = {"received": 0, "processed": 0, "not_written": 0, "not_enqueued": 0,
                           "mqtt_dup_flag": 0, "retained": 0, "qos0": 0, "queue_full_waits": 0,
                           "max_queue_depth": 0}
        self.acks = {"sent": 0, "errors": 0, "skipped_stale_connection": 0, "not_required_qos0": 0}
        self.mqtt = {"connections": 0, "reconnections": 0, "session_present_last": None, "session_lost": 0,
                     "subscribe_requests": 0, "granted_qos": None, "connect_failures": 0, "connect_refused": 0,
                     "last_connect_refusal": None, "unexpected_disconnections": 0, "callback_errors": 0}
        self.write_errors = 0
        self.finalization_error: str | None = None
        self.timings = {name: Timing() for name in ("reception_to_processing", "processing", "write_batch",
                                                    "kafka_batch", "ack_batch", "reception_to_ack")}
        self.batch_sizes = Timing()
        self.latency = Timing()                # received_at − sent_time, en secondes

    # -- cycle de vie ---------------------------------------------------------------------------
    def start(self) -> None:
        self.started_at = self._clock()
        self.outputs = EdgeOutputs(self.directory)
        self.status = RUNNING
        self._write_manifest()
        c = self.config
        if self.kafka is not None:
            self.kafka.start()
        self.client = self._client_factory(c)
        self.client.on_connect = self._on_connect
        self.client.on_connect_fail = self._on_connect_fail
        self.client.on_disconnect = self._on_disconnect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(min_delay=c.reconnect_min_delay_s, max_delay=c.reconnect_max_delay_s)
        if c.username is not None:
            self.client.username_pw_set(c.username, c.password)
        self._worker = threading.Thread(target=self._work, name="edge-worker", daemon=True)
        self._worker.start()
        self.client.connect_async(c.host, c.port, c.keepalive_s)
        self.client.loop_start()   # le thread réseau de paho retente la première connexion lui-même
        log.info("Edge %s : run %s, connexion à %s:%d, sorties %s", EDGE_VERSION, self.edge_run_id, c.host, c.port,
                 self.directory)

    def wait_ready(self, timeout: float | None) -> bool:
        return self._ready.wait(timeout)

    def run(self) -> str:
        """Démarre, attend la connexion (connect_timeout_s), traite jusqu'à l'arrêt, puis finalise."""
        self.start()
        try:
            timeout = self.config.connect_timeout_s or None
            deadline = None if timeout is None else time.monotonic() + timeout
            while not self._ready.wait(0.2):           # attente par pas courts : signaux traités entre deux
                if self._stop.is_set():
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    self.fail("connect_failed", f"pas de connexion ni d'abonnement à {self.config.host}:"
                                                f"{self.config.port} en {timeout:g} s")
                    break
            while not self._worker_done.wait(0.2):
                pass
        finally:
            status = self.close()
        return status

    def request_stop(self, reason: str, *, signal_name: str | None = None, force: bool = False) -> None:
        """Arrêt demandé : vidange de la file, puis fermeture ; force=True arrête après le lot en cours."""
        with self._lock:
            if self.termination["reason"] is None:
                self.termination.update(reason=reason, signal=signal_name)
            if force:
                self._force = True
        self._stop.set()

    def fail(self, reason: str, detail: str) -> None:
        """Arrêt sur erreur : plus aucun traitement ni accusé après le lot en cours."""
        with self._lock:
            if self._fatal is None:
                self._fatal = (reason, detail)
                self.termination.update(reason=reason, detail=detail)
            self._force = True
        log.error("Edge : arrêt sur erreur %s : %s", reason, detail)
        self._stop.set()

    def close(self) -> str:
        """Attend le fil de traitement, se déconnecte, ferme les fichiers, écrit métriques et manifeste."""
        if self._closed:
            return self.status
        self._stop.set()
        if self.client is None:      # start() n'a pas abouti
            self._closed = True
            return self.status
        self._worker.join()
        with self._lock:
            self._closing = True
        try:
            self.client.disconnect()   # DISCONNECT après les PUBACK déjà en file (ordre de la file de paho)
        except Exception:              # noqa: BLE001 : la fermeture doit aller à son terme
            log.exception("Edge : déconnexion MQTT")
        self.client.loop_stop()
        if self.kafka is not None:
            try:
                self.kafka.close()
            except Exception:          # noqa: BLE001 : la fermeture doit aller à son terme
                log.exception("Edge : fermeture du producteur Kafka")
        try:
            self.outputs.close()
        except OSError as exc:
            with self._lock:
                self.write_errors += 1
            self.fail("write_error", f"fermeture des sorties JSONL impossible : {exc!r}")
        self.ended_at = self._clock()
        with self._lock:
            not_processed = self._not_processed()
            if self._fatal is not None:
                self.status = FAILED
            elif not_processed:
                self.status = INCOMPLETE
                self.termination["detail"] = (f"{not_processed} réception(s) ni traitée(s) ni acquittée(s) à "
                                              "l'arrêt : le broker les renverra")
            else:
                self.status = COMPLETED
        self._closed = True
        try:
            write_json_atomic(self.directory / "metrics.json", self.metrics())
            self._write_manifest()
        except OSError as exc:   # disque défaillant : le manifeste reste « running », l'erreur est journalisée
            self.finalization_error = repr(exc)
            log.error("Edge : métriques ou manifeste final non écrits : %r", exc)
        log.info("Edge : run %s terminé, statut %s", self.edge_run_id, self.status)
        return self.status

    # -- callbacks du thread réseau de paho -----------------------------------------------------
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        try:
            if getattr(reason_code, "is_failure", reason_code != 0):
                with self._lock:
                    self.mqtt["connect_refused"] += 1
                    self.mqtt["last_connect_refusal"] = str(reason_code)
                log.error("Edge : connexion refusée par le broker : %s", reason_code)
                return
            session_present = bool(getattr(flags, "session_present", False))
            with self._lock:
                self._epoch += 1
                self._connected = True
                self.mqtt["connections"] += 1
                if self.mqtt["connections"] > 1:
                    self.mqtt["reconnections"] += 1
                    if not session_present:
                        self.mqtt["session_lost"] += 1   # broker sans la session : messages en file perdus
                self.mqtt["session_present_last"] = session_present
                self.mqtt["subscribe_requests"] += 1
            # Réabonnement à chaque connexion : un même filtre remplace l'abonnement existant (un seul consommateur).
            client.subscribe(self.config.subscription, qos=self.config.qos)
            log.info("Edge : connecté (session présente : %s), abonnement à %s", session_present,
                     self.config.subscription)
        except Exception:   # noqa: BLE001 : un callback ne doit jamais lever
            self._callback_error()

    def _on_subscribe(self, client, userdata, mid, reason_code_list, properties=None):
        try:
            code = reason_code_list[0]
            granted = int(getattr(code, "value", code))
            with self._lock:
                self.mqtt["granted_qos"] = granted
            if granted >= 0x80:
                self.fail("subscription_refused", f"abonnement à {self.config.subscription} refusé ({code})")
            elif granted != self.config.qos:
                self.fail("subscription_qos_downgraded", f"QoS accordé {granted} au lieu de {self.config.qos}")
            else:
                self._ready.set()
                log.info("Edge : abonné à %s (QoS %d)", self.config.subscription, granted)
        except Exception:   # noqa: BLE001
            self._callback_error()

    def _on_disconnect(self, client, userdata, flags, reason_code, properties=None):
        with self._lock:
            was_connected, self._connected = self._connected, False
            unexpected = was_connected and not self._closing
            if unexpected:
                self.mqtt["unexpected_disconnections"] += 1
        if unexpected:
            log.warning("Edge : connexion MQTT perdue (%s) ; reconnexion automatique (%d à %d s)", reason_code,
                        self.config.reconnect_min_delay_s, self.config.reconnect_max_delay_s)

    def _on_connect_fail(self, client, userdata):
        with self._lock:
            self.mqtt["connect_failures"] += 1

    def _on_message(self, client, userdata, msg):
        try:
            received_at, t_received = self._clock(), time.perf_counter()
            try:
                topic = msg.topic
            except UnicodeDecodeError:   # Mosquitto refuse les topics non UTF-8 ; par prudence, rien n'est perdu
                topic = bytes(msg._topic).decode("utf-8", "backslashreplace")
            with self._lock:
                self.receptions["received"] += 1
                seq, epoch = self.receptions["received"], self._epoch
                self.receptions["mqtt_dup_flag"] += bool(msg.dup)
                self.receptions["retained"] += bool(msg.retain)
                self.receptions["qos0"] += msg.qos == 0
            reception = Reception(seq, topic, bytes(msg.payload), msg.qos, bool(msg.retain), bool(msg.dup), msg.mid,
                                  epoch, received_at, t_received)
            while True:
                try:
                    self._queue.put(reception, timeout=0.2)
                    break
                except queue.Full:   # contre-pression : le thread réseau attend, rien n'est perdu
                    if self._force or self._worker_done.is_set():
                        with self._lock:
                            self.receptions["not_enqueued"] += 1   # ni traitée ni acquittée : renvoyée plus tard
                        return
                    with self._lock:
                        self.receptions["queue_full_waits"] += 1
            depth = self._queue.qsize()
            with self._lock:
                self.receptions["max_queue_depth"] = max(self.receptions["max_queue_depth"], depth)
        except Exception:   # noqa: BLE001
            self._callback_error()

    def _callback_error(self) -> None:
        with self._lock:
            self.mqtt["callback_errors"] += 1
        log.exception("Edge : erreur dans un callback MQTT")

    # -- fil de traitement ---------------------------------------------------------------------
    def _work(self) -> None:
        try:
            limit = self.config.max_messages
            while not self._force:
                if limit is not None and self.receptions["processed"] >= limit:
                    break       # max_messages atteint : les réceptions restantes ne sont ni traitées ni acquittées
                try:
                    first = self._queue.get(timeout=0.1)
                except queue.Empty:
                    if self._stop.is_set():
                        break
                    continue
                batch = [first]
                size = self.config.batch_max
                if limit is not None:
                    size = min(size, limit - self.receptions["processed"])
                while len(batch) < size:
                    try:
                        batch.append(self._queue.get_nowait())
                    except queue.Empty:
                        break
                self._handle_batch(batch)
                if limit is not None and self.receptions["processed"] >= limit:
                    self.request_stop("max_messages")
        except BaseException as exc:   # noqa: BLE001 : toute erreur inattendue arrête l'Edge proprement
            self.fail("processing_error", repr(exc))
        finally:
            self._worker_done.set()

    def _handle_batch(self, batch: list[Reception]) -> None:
        records = []
        kafka_items = []
        for reception in batch:
            t0 = time.perf_counter()
            result = self.processor.process(reception.topic, reception.payload, received_at=reception.received_at)
            t1 = time.perf_counter()
            self.timings["reception_to_processing"].add(t0 - reception.t_received)
            self.timings["processing"].add(t1 - t0)
            if result.latency_ms is not None and result.status is not Status.REJECTED:
                self.latency.add(result.latency_ms / 1000.0)
            record = reception_record(self.edge_run_id, reception, result)
            records.append((TARGET_BY_STATUS[result.status], record))
            if self.kafka is not None:
                kafka_items.append(kafka_message_for(result, record, self.config.kafka_topic_prefix))
        t_write = time.perf_counter()
        try:
            self.outputs.write_batch(records)
        except OSError as exc:
            with self._lock:
                self.write_errors += 1
                self.receptions["not_written"] += len(batch)
            self.fail("write_error", f"écriture du lot de {len(batch)} réception(s) impossible : {exc!r} ; "
                                     "aucun accusé envoyé pour ce lot (D159)")
            return
        t_written = time.perf_counter()
        self.timings["write_batch"].add(t_written - t_write)
        if self.kafka is not None:
            t_kafka = time.perf_counter()
            try:
                self.kafka.publish_batch(kafka_items)
            except KafkaDeliveryError as exc:
                self.timings["kafka_batch"].add(time.perf_counter() - t_kafka)
                self.fail("kafka_error", f"publication Kafka du lot de {len(batch)} réception(s) impossible : "
                                         f"{exc} ; aucun accusé envoyé pour ce lot (D159, D180)")
                return
            t_written = time.perf_counter()
            self.timings["kafka_batch"].add(t_written - t_kafka)
        self.batch_sizes.add(len(batch))
        with self._lock:
            self.receptions["processed"] += len(batch)
        for reception in batch:     # PUBACK dans l'ordre de réception, après fsync + Kafka (D159, D180)
            self._ack(reception)
        t_acked = time.perf_counter()
        self.timings["ack_batch"].add(t_acked - t_written)
        for reception in batch:
            self.timings["reception_to_ack"].add(t_acked - reception.t_received)

    def _ack(self, reception: Reception) -> None:
        if reception.qos == 0:
            with self._lock:
                self.acks["not_required_qos0"] += 1
            return
        with self._lock:
            live = self._connected and reception.epoch == self._epoch
            if not live:
                self.acks["skipped_stale_connection"] += 1   # le broker renverra le message
                return
        rc = self.client.ack(reception.mid, reception.qos)
        with self._lock:
            self.acks["sent" if int(rc) == 0 else "errors"] += 1

    # -- bilans --------------------------------------------------------------------------------
    def _not_processed(self) -> int:
        r = self.receptions
        return r["received"] - r["processed"] - r["not_written"]

    def metrics(self) -> dict:
        counters = self.processor.counters.as_dict()
        with self._lock:
            receptions = dict(self.receptions, not_processed=self._not_processed())
            acks = dict(self.acks)
            acks["pending"] = (receptions["received"] - receptions["qos0"]) - acks["sent"]
            mqtt = dict(self.mqtt)
            mqtt["errors_total"] = (mqtt["connect_failures"] + mqtt["connect_refused"]
                                    + mqtt["unexpected_disconnections"] + mqtt["callback_errors"])
        return {
            "edge_run_id": self.edge_run_id,
            "generated_at": iso_utc(self._clock()),
            "receptions": receptions,
            "processor": dict(counters, open_missing_sequences=self.processor.missing_count(),
                              contexts=len(self.processor.sequences.contexts())),
            "outputs": dict(self.outputs.describe() if self.outputs else {}, write_errors=self.write_errors),
            "kafka": (self.kafka.metrics() if self.kafka is not None else
                      {"enabled": False, "published": 0, "published_by_topic": {}, "errors": 0,
                       "flush_timeouts": 0, "last_error": None}),
            "acks": acks,
            "mqtt": mqtt,
            "timings_ms": {name: t.summary() for name, t in self.timings.items()},
            "batch_size": self.batch_sizes.summary(scale=1.0),
            "latency_sent_to_received_ms": self.latency.summary(),
            "process": {"peak_rss_bytes": peak_rss_bytes()},
        }

    def _write_manifest(self) -> None:
        duration = None
        if self.started_at and self.ended_at:
            duration = round((self.ended_at - self.started_at).total_seconds(), 3)
        manifest = {
            "manifest_version": MANIFEST_VERSION,
            "kind": "edge_run",          # distinct du manifeste du simulateur (D62, D157)
            "edge_run_id": self.edge_run_id,
            "edge_version": EDGE_VERSION,
            "contract_version": SUPPORTED_SCHEMA_VERSION,
            "status": self.status,
            "started_at": iso_utc(self.started_at) if self.started_at else None,
            "ended_at": iso_utc(self.ended_at) if self.ended_at else None,
            "duration_s": duration,
            "subscription": self.config.subscription,
            "config": self.config.describe(),
            "outputs": self.outputs.describe() if self.outputs else None,
            "runtime": {"python": platform.python_version(), "platform": platform.platform(),
                        "paho_mqtt": _version("paho-mqtt"), "jsonschema": _version("jsonschema"),
                        "confluent_kafka": _version("confluent-kafka")},
            "state": "mémoire seulement (D156) : perdu au redémarrage ; déduplication aval sur message_id",
            "termination": dict(self.termination),
        }
        if self.status != RUNNING:
            m = self.metrics()
            manifest["counters"] = {"receptions": m["receptions"], "processor": m["processor"],
                                    "outputs": m["outputs"]["lines"], "write_errors": m["outputs"]["write_errors"],
                                    "kafka": m["kafka"], "acks": m["acks"],
                                    "mqtt_errors_total": m["mqtt"]["errors_total"]}
        write_json_atomic(self.directory / "manifest.json", manifest)
