"""Tests d'intégration MQTT avec le broker Mosquitto réel de compose.yaml (J2.3, D75).

DÉSACTIVÉS PAR DÉFAUT. Activation (broker démarré au préalable) :

    docker compose up -d --wait
    SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest discover -s tests -p "test_mqtt_integration.py" -v

Si SMART_HOSPITAL_MQTT_IT=1 et que Mosquitto est injoignable sur 127.0.0.1:1883, le module ÉCHOUE
(setUpModule) : il n'est pas ignoré.

- Les rejeux publient UNIQUEMENT à une vitesse différente de 1.0, donc sous smart-hospital-test/
  (D69, D72). Un abonné de contrôle vérifie que rien n'arrive sous smart-hospital/.
- Les octets reçus sont comparés aux octets réellement publiés : la classe MqttPublisher de la ligne
  de commande est enveloppée par TeePublisher, qui en garde une copie sans rien modifier.
- Certains tests pilotent le broker avec docker compose (arrêt, redémarrage) : docker est alors requis.
- Ordre d'exécution (load_tests) : tests courts d'abord, puis rejeu complet, puis redémarrage du broker.
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from collections import Counter, defaultdict
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parents[1]
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import paho.mqtt.client as mqtt  # noqa: E402

import support  # noqa: E402
from simulator.cli import EXIT_INVALID, EXIT_OK, main  # noqa: E402
from simulator.contract import MQTT_QOS, MQTT_RETAIN  # noqa: E402
from simulator.publisher import MqttPublisher, PublishError  # noqa: E402

ENABLED = os.environ.get("SMART_HOSPITAL_MQTT_IT") == "1"
SKIP_REASON = ("tests d'intégration MQTT désactivés : définir SMART_HOSPITAL_MQTT_IT=1 "
               "(broker : docker compose up -d --wait)")

HOST, PORT = "127.0.0.1", 1883
COMPOSE_FILE = support.PROJECT_ROOT / "compose.yaml"
TEST_FILTER = "smart-hospital-test/v1/devices/+/vitals"
EDGE_FILTER = "smart-hospital/v1/devices/+/vitals"      # D72 : seul abonnement de l'Edge de production
PRODUCTION_ROOT_FILTER = "smart-hospital/#"
TOTAL = 25_493
NO_RECONNECT = {"disconnections": 0, "reconnections": 0, "failed_reconnect_attempts": 0}


def setUpModule():
    if not ENABLED:
        return
    probe = MqttPublisher(HOST, PORT, f"it-probe-{uuid.uuid4()}", connect_timeout_s=5)
    try:
        probe.connect()
    except PublishError as exc:
        raise RuntimeError(f"SMART_HOSPITAL_MQTT_IT=1 mais Mosquitto est INACCESSIBLE sur {HOST}:{PORT} ({exc}). "
                           "Démarrer le broker : docker compose up -d --wait") from exc
    finally:
        probe.close()


def report(name: str, data: dict) -> None:
    """Bilan lisible dans la sortie des tests (repris dans le rapport de J2.3)."""
    sys.stderr.write(f"\n[IT] {name} : {json.dumps(data, ensure_ascii=False, sort_keys=True)}\n")


# -- Docker ---------------------------------------------------------------------------------
def compose(*args: str, timeout: float = 120) -> str:
    try:
        proc = subprocess.run(["docker", "compose", "-f", str(COMPOSE_FILE), *args], capture_output=True,
                              text=True, encoding="utf-8", errors="replace", timeout=timeout)
    except FileNotFoundError as exc:
        raise AssertionError("docker introuvable : requis pour piloter le broker dans ce test") from exc
    if proc.returncode != 0:
        raise AssertionError(f"docker compose {' '.join(args)} a échoué : {proc.stderr.strip()}")
    return proc.stdout


def wait_healthy(timeout: float = 60) -> float:
    """Attend l'état healthy du conteneur ; renvoie la durée d'attente."""
    t0 = time.monotonic()
    container = compose("ps", "-q", "mosquitto").strip()
    while time.monotonic() - t0 < timeout:
        status = subprocess.run(["docker", "inspect", "--format", "{{.State.Health.Status}}", container],
                                capture_output=True, text=True).stdout.strip()
        if status == "healthy":
            return time.monotonic() - t0
        time.sleep(0.5)
    raise AssertionError(f"Mosquitto n'est pas redevenu healthy en {timeout} s")


def ensure_broker_up() -> None:
    compose("up", "-d", "--wait", "mosquitto")


def paho_threads() -> set[str]:
    return {t.name for t in threading.enumerate() if t.name.startswith("paho-mqtt-client-")}


# -- Abonné de test --------------------------------------------------------------------------
class Subscriber:
    """Abonné paho (QoS 1) : enregistre (topic, payload, qos, retain, dup) de chaque message reçu.

    persistent=True : session persistante (clean_session=False). Le broker conserve l'abonnement et
    met les messages en file pendant une déconnexion, y compris à travers un redémarrage (persistance).
    stop() supprime ensuite cette session.
    """

    def __init__(self, filters: list[str], *, persistent: bool = False):
        self.filters, self.persistent = list(filters), persistent
        self.client_id = f"it-sub-{uuid.uuid4()}"
        self.lock = threading.Lock()
        self.messages: list[tuple[str, bytes, int, bool, bool]] = []
        self.subscribed = threading.Event()
        self.granted: list[int] | None = None
        self.connections = 0
        self.client = self._new_client(clean_session=not persistent)

    def _new_client(self, *, clean_session: bool):
        client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=self.client_id,
                             protocol=mqtt.MQTTv311, clean_session=clean_session)
        client.reconnect_delay_set(1, 2)
        return client

    def start(self, timeout: float = 10) -> "Subscriber":
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message
        self.client.connect(HOST, PORT, 30)
        self.client.loop_start()
        if not self.subscribed.wait(timeout):
            raise AssertionError(f"abonnement {self.filters} non confirmé en {timeout} s")
        return self

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if not reason_code.is_failure:
            with self.lock:
                self.connections += 1
            client.subscribe([(f, MQTT_QOS) for f in self.filters])  # (ré)abonnement après reconnexion

    def _on_subscribe(self, client, userdata, mid, reason_codes, properties=None):
        self.granted = [rc.value for rc in reason_codes]
        self.subscribed.set()

    def _on_message(self, client, userdata, msg):
        with self.lock:
            self.messages.append((msg.topic, bytes(msg.payload), msg.qos, bool(msg.retain), bool(msg.dup)))

    def count(self) -> int:
        with self.lock:
            return len(self.messages)

    def snapshot(self) -> list[tuple[str, bytes, int, bool, bool]]:
        with self.lock:
            return list(self.messages)

    def wait_quiet(self, minimum: int, timeout: float, quiet_s: float = 1.5) -> int:
        """Attend au moins `minimum` messages, puis `quiet_s` secondes sans nouveau message."""
        deadline = time.monotonic() + timeout
        last, last_change = -1, time.monotonic()
        while time.monotonic() < deadline:
            n = self.count()
            if n != last:
                last, last_change = n, time.monotonic()
            elif n >= minimum and time.monotonic() - last_change >= quiet_s:
                break
            time.sleep(0.05)
        return self.count()

    def stop(self) -> None:
        self.client.disconnect()
        self.client.loop_stop()
        if self.persistent:  # supprime la session persistante côté broker
            cleaner, done = self._new_client(clean_session=True), threading.Event()
            cleaner.on_connect = lambda *args: done.set()
            cleaner.connect(HOST, PORT, 30)
            cleaner.loop_start()
            done.wait(10)
            cleaner.disconnect()
            cleaner.loop_stop()


# -- Publication -----------------------------------------------------------------------------
class TeePublisher:
    """Enveloppe MqttPublisher : copie des octets publiés et trace de la fin de run.

    Ne modifie rien : chaque appel est délégué tel quel au véritable publieur MQTT.
    """

    def __init__(self, inner: MqttPublisher):
        self.inner = inner
        self.lock = threading.Lock()
        self.sent: list[tuple[str, bytes, int, bool]] = []
        self.events: list[tuple[str, object]] = []

    def describe(self):
        return self.inner.describe()

    def connect(self):
        self.inner.connect()

    def publish(self, topic, payload, *, qos, retain):
        with self.lock:
            self.sent.append((topic, payload, qos, retain))
        self.inner.publish(topic, payload, qos=qos, retain=retain)

    def sent_count(self) -> int:
        with self.lock:
            return len(self.sent)

    def flush(self, timeout_s):
        result = self.inner.flush(timeout_s)
        self.events.append(("flush", result))
        return result

    def connection_stats(self):
        return self.inner.connection_stats()

    def close(self):
        self.events.append(("close", self.inner.flush(0)))  # état des accusés au moment de la déconnexion
        self.inner.close()


def run_cli(runs_dir: Path, *args: str, created: list | None = None) -> tuple[int, dict | None, TeePublisher | None]:
    """python -m simulator --output-mode mqtt, avec le véritable client paho enveloppé par TeePublisher."""
    created = [] if created is None else created

    def factory(*a, **kw):
        tee = TeePublisher(MqttPublisher(*a, **kw))
        created.append(tee)
        return tee

    with mock.patch("simulator.cli.MqttPublisher", side_effect=factory):
        code = main(["--runs-dir", str(runs_dir), "--log-level", "WARNING", "--output-mode", "mqtt",
                     "--broker-host", HOST, "--broker-port", str(PORT), *args])
    manifests = list(runs_dir.glob("*.json")) if runs_dir.exists() else []
    manifest = json.loads(manifests[0].read_text(encoding="utf-8")) if manifests else None
    return code, manifest, (created[0] if created else None)


def analyse(received, sent, run_id: str) -> dict:
    """Compare les messages reçus d'un run aux octets publiés (par message_id)."""
    sent_by_id = {json.loads(p)["message_id"]: (t, p) for t, p, _, _ in sent}
    copies, foreign = defaultdict(list), 0
    for topic, payload, qos, retain, dup in received:
        try:
            msg = json.loads(payload)
        except ValueError:
            foreign += 1
            continue
        if not isinstance(msg, dict) or msg.get("run_id") != run_id:
            foreign += 1
            continue
        copies[msg["message_id"]].append((topic, payload, qos, retain, dup))
    flat = [c for cs in copies.values() for c in cs]
    return {
        "sent": len(sent_by_id),
        "received": len(flat),
        "unique": len(copies),
        "duplicates": len(flat) - len(copies),
        "missing": len(set(sent_by_id) - set(copies)),
        "unexpected": len(set(copies) - set(sent_by_id)),
        "bytes_mismatch": sum(1 for mid, cs in copies.items() for t, p, *_ in cs if sent_by_id.get(mid) != (t, p)),
        "qos": sorted({c[2] for c in flat}),
        "retain": sorted({c[3] for c in flat}),
        "dup_flag": sum(1 for c in flat if c[4]),
        "topic_roots": dict(Counter(c[0].split("/")[0] for c in flat)),
        "foreign": foreign,
    }


class IntegrationCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.runs = Path(self._tmp.name) / "runs"
        self.addCleanup(self._tmp.cleanup)

    def subscriber(self, filters, **kwargs) -> Subscriber:
        sub = Subscriber(filters, **kwargs).start()
        self.addCleanup(sub.stop)
        self.assertEqual(sub.granted, [MQTT_QOS] * len(filters))  # abonnement accordé en QoS 1
        return sub

    def assert_clean_end_of_run(self, tee: TeePublisher, total: int):
        """Fin de run : attente des accusés (flush) PUIS déconnexion, sans message en attente."""
        self.assertEqual([e[0] for e in tee.events], ["flush", "close"])
        flushed, at_close = tee.events[0][1], tee.events[1][1]
        self.assertEqual((flushed.published, flushed.acknowledged, flushed.pending, flushed.failed),
                         (total, total, 0, 0))
        self.assertEqual(at_close.pending, 0)


# =============================================================================================
@unittest.skipUnless(ENABLED, SKIP_REASON)
class BrokerConnectionTest(IntegrationCase):
    def test_connect_and_disconnect(self):
        cid = f"it-conn-{uuid.uuid4()}"
        pub = MqttPublisher(HOST, PORT, cid, connect_timeout_s=5)
        t0 = time.monotonic()
        pub.connect()
        connect_ms = (time.monotonic() - t0) * 1000
        self.assertTrue(pub._client.is_connected())
        self.assertIn(f"paho-mqtt-client-{cid}", paho_threads())
        pub.close()
        self.assertFalse(pub._client.is_connected())
        self.assertNotIn(f"paho-mqtt-client-{cid}", paho_threads())   # thread réseau arrêté
        self.assertEqual(pub.connection_stats(), NO_RECONNECT)        # déconnexion volontaire non comptée
        report("connexion", {"host": HOST, "connect_ms": round(connect_ms, 1)})


@unittest.skipUnless(ENABLED, SKIP_REASON)
class PublishReceiveTest(IntegrationCase):
    def publisher(self) -> MqttPublisher:
        pub = MqttPublisher(HOST, PORT, f"it-pub-{uuid.uuid4()}", connect_timeout_s=5)
        pub.connect()
        self.addCleanup(pub.close)
        return pub

    def test_publish_receive_exact_bytes_qos1(self):
        topic = f"smart-hospital-test/it/{uuid.uuid4()}/bytes"
        sub = self.subscriber([topic])
        payloads = [support.compact(support.contract_examples()[0]),     # message V1 du contrat
                    bytes(range(256)),                                    # tous les octets possibles
                    "spécial € àéîöû".encode("utf-8"),
                    os.urandom(65_536)]                                   # 64 Kio aléatoires
        pub = self.publisher()
        for payload in payloads:
            pub.publish(topic, payload, qos=MQTT_QOS, retain=MQTT_RETAIN)
        r = pub.flush(10)
        self.assertEqual((r.published, r.acknowledged, r.pending, r.failed), (4, 4, 0, 0))
        self.assertEqual(sub.wait_quiet(4, timeout=10, quiet_s=0.5), 4)
        got = sub.snapshot()
        self.assertEqual([m[1] for m in got], payloads)                   # octets identiques, dans l'ordre
        self.assertEqual({(m[0], m[2], m[3], m[4]) for m in got}, {(topic, 1, False, False)})

    def test_retain_false_late_subscriber_receives_nothing(self):
        base = f"smart-hospital-test/it/{uuid.uuid4()}"
        pub = self.publisher()
        for i in range(3):
            pub.publish(f"{base}/no-retain", b"msg-%d" % i, qos=MQTT_QOS, retain=MQTT_RETAIN)
        pub.publish(f"{base}/control", b"retenu", qos=MQTT_QOS, retain=True)   # témoin : retain=True
        self.assertEqual(pub.flush(10).pending, 0)
        late = self.subscriber([f"{base}/no-retain", f"{base}/control"])
        late.wait_quiet(1, timeout=3, quiet_s=1.0)
        got = late.snapshot()
        pub.publish(f"{base}/control", b"", qos=MQTT_QOS, retain=True)          # efface le témoin
        self.assertEqual(pub.flush(10).pending, 0)
        self.assertEqual([(m[0], m[1], m[3]) for m in got], [(f"{base}/control", b"retenu", True)])

    def test_flush_waits_for_acks_before_disconnect(self):
        topic = f"smart-hospital-test/it/{uuid.uuid4()}/flush"
        sub = self.subscriber([topic])
        pub = MqttPublisher(HOST, PORT, f"it-pub-{uuid.uuid4()}", connect_timeout_s=5)
        pub.connect()
        n = 5_000                                              # > max_inflight (100) : file côté paho
        for i in range(n):
            pub.publish(topic, b"%06d" % i, qos=MQTT_QOS, retain=MQTT_RETAIN)
        pending_right_after = pub.flush(0).pending
        t0 = time.monotonic()
        r = pub.flush(30)
        waited_ms = (time.monotonic() - t0) * 1000
        pub.close()
        self.assertEqual((r.published, r.acknowledged, r.pending, r.failed), (n, n, 0, 0))
        self.assertEqual(sub.wait_quiet(n, timeout=30, quiet_s=0.5), n)
        self.assertEqual([m[1] for m in sub.snapshot()], [b"%06d" % i for i in range(n)])
        report("attente des accusés", {"published": n, "pending_right_after_publish": pending_right_after,
                                       "flush_wait_ms": round(waited_ms, 1), "acknowledged_before_close": r.acknowledged})


@unittest.skipUnless(ENABLED, SKIP_REASON)
@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class ShortReplayTest(IntegrationCase):
    def test_short_accelerated_replay_on_test_topics(self):
        test_sub = self.subscriber([TEST_FILTER])
        prod_sub = self.subscriber([EDGE_FILTER, PRODUCTION_ROOT_FILTER])
        code, manifest, tee = run_cli(self.runs, "--speed", "10", "--max-ticks", "5")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(manifest["incomplete_reasons"], ["max_ticks_limit"])
        self.assertEqual(manifest["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})
        self.assertEqual(manifest["publisher"]["type"], "mqtt")
        st = manifest["stats"]
        self.assertEqual((st["messages_published"], st["messages_acknowledged"], st["messages_pending"],
                          st["messages_failed"]), (265, 265, 0, 0))
        self.assertEqual(st["mqtt"], NO_RECONNECT)
        self.assert_clean_end_of_run(tee, 265)

        test_sub.wait_quiet(265, timeout=15, quiet_s=0.5)
        a = analyse(test_sub.snapshot(), tee.sent, manifest["run_id"])
        self.assertEqual((a["unique"], a["duplicates"], a["missing"], a["bytes_mismatch"]), (265, 0, 0, 0))
        self.assertEqual((a["qos"], a["retain"], a["topic_roots"]), ([1], [False], {"smart-hospital-test": 265}))
        validator = support.schema_validator()
        for topic, payload, *_ in test_sub.snapshot():
            msg = json.loads(payload)
            self.assertEqual(list(validator.iter_errors(msg)), [])
            self.assertEqual(topic, f"smart-hospital-test/v1/devices/{msg['device_id']}/vitals")
        time.sleep(0.5)
        self.assertEqual(prod_sub.count(), 0)                    # rien sous smart-hospital/ (D69, D72)
        report("rejeu court", a)


@unittest.skipUnless(ENABLED, SKIP_REASON)
@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class BrokerUnavailableTest(IntegrationCase):
    def assert_nothing_published(self, code, manifest, tee, threads_before):
        self.assertEqual(code, EXIT_INVALID)
        self.assertIsNone(manifest)                               # aucun run démarré
        self.assertEqual(tee.sent, [])
        self.assertEqual(paho_threads() - threads_before, set())  # L1 : aucun thread réseau résiduel

    def test_connection_refused(self):
        with socket.socket() as s:                                # port local libre : rien n'y écoute
            s.bind((HOST, 0))
            port = s.getsockname()[1]
        threads = paho_threads()
        t0 = time.monotonic()
        code, manifest, tee = run_cli(self.runs, "--broker-port", str(port), "--speed", "10",
                                      "--max-ticks", "1", "--connect-timeout", "5")
        elapsed = time.monotonic() - t0
        self.assert_nothing_published(code, manifest, tee, threads)
        self.assertLess(elapsed, 6)
        report("broker injoignable (port fermé)", {"exit": code, "elapsed_s": round(elapsed, 2)})

    def test_silent_server_hits_connect_timeout_and_client_is_closed(self):
        server = socket.socket()
        server.bind((HOST, 0))
        server.listen(1)
        self.addCleanup(server.close)
        received, closed = bytearray(), threading.Event()

        def serve():
            conn, _ = server.accept()
            conn.settimeout(30)
            with conn:
                while True:
                    try:
                        data = conn.recv(4096)
                    except OSError:
                        break
                    if not data:
                        break
                    received.extend(data)
            closed.set()

        threading.Thread(target=serve, daemon=True).start()
        threads = paho_threads()
        t0 = time.monotonic()
        code, manifest, tee = run_cli(self.runs, "--broker-port", str(server.getsockname()[1]), "--speed", "10",
                                      "--max-ticks", "1", "--connect-timeout", "1")
        elapsed = time.monotonic() - t0
        self.assert_nothing_published(code, manifest, tee, threads)
        self.assertGreaterEqual(elapsed, 1.0)
        self.assertLess(elapsed, 4)
        self.assertTrue(closed.wait(5), "la socket du client n'a pas été fermée")
        self.assertEqual(received[0], 0x10)                       # CONNECT envoyé...
        self.assertEqual(bytes(received[-2:]), b"\xe0\x00")       # ...puis DISCONNECT avant fermeture
        report("serveur muet (pas de CONNACK)", {"exit": code, "elapsed_s": round(elapsed, 2),
                                                "connect_timeout_s": 1})

    def test_broker_stopped_at_start(self):
        compose("stop", "mosquitto")
        self.addCleanup(ensure_broker_up)
        threads = paho_threads()
        t0 = time.monotonic()
        code, manifest, tee = run_cli(self.runs, "--speed", "10", "--max-ticks", "1", "--connect-timeout", "5")
        elapsed = time.monotonic() - t0
        self.assert_nothing_published(code, manifest, tee, threads)
        self.assertLess(elapsed, 6)
        ensure_broker_up()
        report("broker arrêté au démarrage", {"exit": code, "elapsed_s": round(elapsed, 2)})


@unittest.skipUnless(ENABLED, SKIP_REASON)
@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class FullReplayTest(IntegrationCase):
    def test_full_accelerated_replay_25493_messages(self):
        test_sub = self.subscriber([TEST_FILTER])
        all_sub = self.subscriber(["#"])
        prod_sub = self.subscriber([EDGE_FILTER, PRODUCTION_ROOT_FILTER])
        t0 = time.monotonic()
        code, manifest, tee = run_cli(self.runs, "--speed", "100", "--flush-timeout", "60")
        run_s = time.monotonic() - t0
        self.assertEqual(code, EXIT_OK)
        self.assertEqual((manifest["status"], manifest["incomplete_reasons"]), ("completed", []))
        self.assertEqual(manifest["expected_messages_total"], TOTAL)
        self.assertEqual(manifest["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})
        st = manifest["stats"]
        self.assertEqual((st["messages_published"], st["messages_acknowledged"], st["messages_pending"],
                          st["messages_failed"]), (TOTAL, TOTAL, 0, 0))
        self.assertEqual(st["mqtt"], NO_RECONNECT)
        self.assert_clean_end_of_run(tee, TOTAL)

        test_sub.wait_quiet(TOTAL, timeout=60)
        all_sub.wait_quiet(TOTAL, timeout=60)
        received = test_sub.snapshot()
        a = analyse(received, tee.sent, manifest["run_id"])
        self.assertEqual((a["sent"], a["unique"], a["missing"], a["unexpected"], a["bytes_mismatch"]),
                         (TOTAL, TOTAL, 0, 0, 0))
        self.assertEqual((a["duplicates"], a["qos"], a["retain"]), (0, [1], [False]))
        # Ordre conservé par appareil (un seul client, QoS 1, aucune reconnexion).
        sequences = defaultdict(list)
        validator = support.schema_validator()
        for topic, payload, *_ in received:
            msg = json.loads(payload)
            self.assertEqual(list(validator.iter_errors(msg)), [])
            self.assertEqual(topic, f"smart-hospital-test/v1/devices/{msg['device_id']}/vitals")
            sequences[msg["device_id"]].append(msg["sequence"])
        self.assertEqual(len(sequences), 53)
        self.assertTrue(all(s == list(range(481)) for s in sequences.values()))
        # Isolation (D69, D72) : tout le run est sous smart-hospital-test/, rien sous smart-hospital/.
        a_all = analyse(all_sub.snapshot(), tee.sent, manifest["run_id"])
        self.assertEqual(a_all["topic_roots"], {"smart-hospital-test": TOTAL})
        self.assertEqual(prod_sub.count(), 0)
        report("rejeu complet (vitesse 100)", {**a, "run_s": round(run_s, 2), "manifest_stats_mqtt": st["mqtt"],
                                              "acknowledged": st["messages_acknowledged"],
                                              "production_topic_messages": prod_sub.count()})


@unittest.skipUnless(ENABLED, SKIP_REASON)
@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class BrokerRestartTest(IntegrationCase):
    RESTART_AFTER = 5_000  # messages publiés avant le redémarrage

    def test_broker_restart_during_replay(self):
        self.addCleanup(ensure_broker_up)
        sub = self.subscriber([TEST_FILTER], persistent=True)   # la file survit au redémarrage
        prod_sub = self.subscriber([EDGE_FILTER, PRODUCTION_ROOT_FILTER])
        created, outcome = [], {}

        def worker():
            try:
                outcome["result"] = run_cli(self.runs, "--speed", "20", "--flush-timeout", "60", created=created)
            except BaseException as exc:  # remonté au thread principal
                outcome["error"] = exc

        thread = threading.Thread(target=worker, name="it-replay")
        thread.start()
        deadline = time.monotonic() + 60
        while not (created and created[0].sent_count() >= self.RESTART_AFTER):
            self.assertLess(time.monotonic(), deadline, "le rejeu n'a pas démarré")
            self.assertTrue(thread.is_alive() or created, outcome)
            time.sleep(0.05)
        published_before_restart = created[0].sent_count()
        t_restart = time.monotonic()
        compose("restart", "mosquitto")                         # SIGTERM : la persistance est sauvegardée
        restart_s = time.monotonic() - t_restart
        healthy_s = wait_healthy()
        thread.join(240)
        self.assertFalse(thread.is_alive(), "le rejeu ne s'est pas terminé")
        self.assertNotIn("error", outcome, outcome.get("error"))
        code, manifest, tee = outcome["result"]

        self.assertEqual(code, EXIT_OK)
        self.assertEqual((manifest["status"], manifest["incomplete_reasons"]), ("completed", []))
        st = manifest["stats"]
        self.assertEqual((st["messages_published"], st["messages_acknowledged"], st["messages_pending"],
                          st["messages_failed"]), (TOTAL, TOTAL, 0, 0))
        mqtt_stats = st["mqtt"]
        self.assertGreaterEqual(mqtt_stats["disconnections"], 1)
        self.assertEqual(mqtt_stats["reconnections"], mqtt_stats["disconnections"])
        self.assert_clean_end_of_run(tee, TOTAL)

        sub.wait_quiet(TOTAL, timeout=90, quiet_s=2.0)
        a = analyse(sub.snapshot(), tee.sent, manifest["run_id"])
        self.assertEqual((a["sent"], a["unique"], a["missing"], a["unexpected"], a["bytes_mismatch"]),
                         (TOTAL, TOTAL, 0, 0, 0))                # doublons possibles, octets toujours identiques
        self.assertEqual((a["qos"], a["retain"]), ([1], [False]))
        self.assertEqual(prod_sub.count(), 0)
        self.assertGreaterEqual(sub.connections, 2)               # l'abonné s'est reconnecté lui aussi
        report("redémarrage du broker (vitesse 20)", {
            **a, "published_before_restart": published_before_restart, "restart_cmd_s": round(restart_s, 2),
            "healthy_after_s": round(healthy_s, 2), "manifest_stats_mqtt": mqtt_stats,
            "acknowledged": st["messages_acknowledged"], "subscriber_connections": sub.connections,
            "production_topic_messages": prod_sub.count()})


ORDER = (BrokerConnectionTest, PublishReceiveTest, ShortReplayTest, BrokerUnavailableTest, FullReplayTest,
         BrokerRestartTest)


def load_tests(loader, standard_tests, pattern):
    """Tests courts d'abord ; rejeu complet et redémarrage du broker en dernier."""
    suite = unittest.TestSuite()
    for case in ORDER:
        suite.addTests(loader.loadTestsFromTestCase(case))
    return suite


if __name__ == "__main__":
    unittest.main()
