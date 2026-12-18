"""Publieurs JSONL et MQTT. MQTT est testé avec un faux client : aucune connexion réseau."""
from __future__ import annotations

import importlib.util
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import support  # noqa: F401  (ajoute la racine du projet au chemin d'import)
from simulator.cli import EXIT_INCOMPLETE, EXIT_INVALID, EXIT_OK, main
from simulator.publisher import JsonlPublisher, MqttPublisher, PublishError, _default_client_factory

PAYLOAD = b'{"schema_version":"1.0.0","vitals":{"hr_bpm":94,"pulse_bpm":null}}'


class JsonlPublisherTest(unittest.TestCase):
    def test_envelope_keeps_exact_payload_bytes(self):
        with tempfile.TemporaryDirectory() as t:
            path = Path(t) / "out" / "run.messages.jsonl"
            pub = JsonlPublisher(path)
            with self.assertRaises(PublishError):
                pub.publish("x", PAYLOAD, qos=1, retain=False)
            pub.connect()
            pub.publish("smart-hospital/v1/devices/MON-001/vitals", PAYLOAD, qos=1, retain=False)
            pub.publish("smart-hospital/v1/devices/MON-002/vitals", PAYLOAD, qos=1, retain=False)
            result = pub.flush(1.0)
            pub.close()
            lines = path.read_bytes().splitlines()
        self.assertEqual((result.published, result.acknowledged, result.pending, result.failed), (2, 2, 0, 0))
        self.assertEqual(lines[0], b'{"topic":"smart-hospital/v1/devices/MON-001/vitals","qos":1,"retain":false,'
                                   b'"payload":' + PAYLOAD + b"}")
        env = json.loads(lines[1])
        self.assertEqual((env["topic"], env["qos"], env["retain"]),
                         ("smart-hospital/v1/devices/MON-002/vitals", 1, False))
        self.assertEqual(env["payload"], json.loads(PAYLOAD))
        self.assertIsNone(pub.connection_stats())  # aucune connexion réseau : stats.mqtt = null


class FakeClient:
    """Sous-ensemble de paho.mqtt.client.Client (API de callbacks VERSION2).

    Les méthodes drop(), reconnect_ok() et fail_reconnect() simulent ce que fait le thread réseau
    de paho lors d'une coupure, d'une reconnexion réussie ou d'une tentative échouée.
    """

    def __init__(self, *, connack_failure=False, send_connack=True, rc=0, early_ack=False, connect_error=None,
                 close_before_connack=False):
        self.connack_failure, self.send_connack = connack_failure, send_connack
        self.rc, self.early_ack, self.connect_error = rc, early_ack, connect_error
        self.close_before_connack = close_before_connack
        self.calls, self.published, self.max_inflight = [], [], None
        self.reconnect_delay = None
        self.connect_timeout = 5.0  # valeur par défaut de paho (phase TCP)
        self.on_connect = self.on_publish = self.on_disconnect = self.on_connect_fail = None
        self._mid = 0

    def max_inflight_messages_set(self, n):
        self.max_inflight = n

    def reconnect_delay_set(self, min_delay=1, max_delay=120):
        self.reconnect_delay = (min_delay, max_delay)

    def connect(self, host, port, keepalive):
        self.calls.append(("connect", host, port, keepalive))
        if self.connect_error:
            raise self.connect_error

    def loop_start(self):
        self.calls.append(("loop_start",))
        if self.close_before_connack:  # le broker ferme la connexion sans CONNACK
            self.drop("connexion fermée par le pair")
        elif self.send_connack:
            self.on_connect(self, None, {}, SimpleNamespace(is_failure=self.connack_failure), None)

    def publish(self, topic, payload, qos, retain):
        self._mid += 1
        self.published.append((topic, payload, qos, retain, self._mid))
        if self.early_ack:  # PUBACK reçu avant le retour de publish() (thread réseau)
            self.on_publish(self, None, self._mid, SimpleNamespace(is_failure=False), None)
        return SimpleNamespace(mid=self._mid, rc=self.rc)

    def ack(self, mid):
        self.on_publish(self, None, mid, SimpleNamespace(is_failure=False), None)

    # -- événements du thread réseau ----------------------------------------------------
    def drop(self, reason="perte de connexion"):
        self.on_disconnect(self, None, SimpleNamespace(is_disconnect_packet_from_server=False),
                           SimpleNamespace(is_failure=True, value=reason), None)

    def reconnect_ok(self):
        self.on_connect(self, None, {}, SimpleNamespace(is_failure=False), None)

    def fail_reconnect(self):
        self.on_connect_fail(self, None)

    def disconnect(self):
        self.calls.append(("disconnect",))
        if self.on_disconnect:  # paho appelle on_disconnect après l'envoi de DISCONNECT
            self.on_disconnect(self, None, SimpleNamespace(is_disconnect_packet_from_server=False),
                               SimpleNamespace(is_failure=False, value=0), None)

    def loop_stop(self):
        self.calls.append(("loop_stop",))


class MqttPublisherTest(unittest.TestCase):
    def make(self, **client_kwargs):
        client = FakeClient(**client_kwargs)
        pub = MqttPublisher("localhost", 1883, "simulator-test", connect_timeout_s=0.05,
                            client_factory=lambda cid: client)
        return pub, client

    def test_configuration(self):
        pub, client = self.make()
        self.assertGreaterEqual(client.max_inflight, 53)
        self.assertEqual(pub.describe()["max_inflight"], client.max_inflight)

    def test_publish_qos1_exact_bytes_and_acks(self):
        pub, client = self.make()
        pub.connect()
        for i in range(3):
            pub.publish(f"t/{i}", PAYLOAD, qos=1, retain=False)
        self.assertTrue(all(q == 1 and r is False and p is PAYLOAD for _, p, q, r, _ in client.published))
        client.ack(1)
        client.ack(2)
        r = pub.flush(0.05)
        self.assertEqual((r.published, r.acknowledged, r.pending, r.failed), (3, 2, 1, 0))
        client.ack(3)
        r = pub.flush(1.0)
        self.assertEqual((r.acknowledged, r.pending), (3, 0))
        pub.close()
        self.assertEqual(client.calls[-2:], [("disconnect",), ("loop_stop",)])

    def test_early_ack_is_counted(self):
        pub, client = self.make(early_ack=True)
        pub.connect()
        pub.publish("t", PAYLOAD, qos=1, retain=False)
        r = pub.flush(0)
        self.assertEqual((r.published, r.acknowledged, r.pending), (1, 1, 0))

    def test_not_connected_is_pending_other_errors_fail(self):
        pub, _ = self.make(rc=4)       # MQTT_ERR_NO_CONN : paho garde le message QoS 1 en file
        pub.connect()
        pub.publish("t", PAYLOAD, qos=1, retain=False)
        self.assertEqual(pub.flush(0).pending, 1)
        pub, _ = self.make(rc=15)      # MQTT_ERR_QUEUE_SIZE
        pub.connect()
        pub.publish("t", PAYLOAD, qos=1, retain=False)
        r = pub.flush(0)
        self.assertEqual((r.published, r.failed), (0, 1))

    def test_connection_failures(self):
        for kwargs in ({"connack_failure": True}, {"send_connack": False},
                       {"connect_error": ConnectionRefusedError("refusé")}):
            with self.subTest(**{k: str(v) for k, v in kwargs.items()}):
                pub, _ = self.make(**kwargs)
                with self.assertRaises(PublishError):
                    pub.connect()

    # -- J2.3 (D74) : connexion, reconnexion, statistiques --------------------------------
    def test_reconnect_delay_capped_at_10s_and_connect_timeout_applied(self):
        pub, client = self.make()
        self.assertEqual(client.reconnect_delay, (1, 10))   # paho : 120 s par défaut
        self.assertEqual(client.connect_timeout, 0.05)      # phase TCP bornée par le même délai
        desc = pub.describe()
        self.assertEqual(desc["reconnect_delay_s"], {"min": 1, "max": 10})
        self.assertEqual((desc["connect_timeout_s"], desc["clean_session"]), (0.05, True))
        for bad in (0, -1.0):
            with self.subTest(connect_timeout_s=bad), self.assertRaises(ValueError):
                MqttPublisher("localhost", 1883, "x", connect_timeout_s=bad, client_factory=lambda cid: FakeClient())

    def test_failed_initial_connection_closes_client(self):
        """L1 : en cas d'échec de la connexion initiale, le thread réseau est arrêté avant l'erreur."""
        started = ["connect", "loop_start", "disconnect", "loop_stop"]
        cases = [({"connack_failure": True}, started, "refusée"),
                 ({"send_connack": False}, started, "pas de CONNACK"),
                 ({"close_before_connack": True}, started, "avant CONNACK"),
                 ({"connect_error": ConnectionRefusedError("refusé")}, ["connect"], "impossible")]
        for kwargs, expected_calls, message in cases:
            with self.subTest(**{k: str(v) for k, v in kwargs.items()}):
                pub, client = self.make(**kwargs)
                with self.assertRaisesRegex(PublishError, message):
                    pub.connect()
                self.assertEqual([c[0] for c in client.calls], expected_calls)
                pub.close()                                  # idempotent : aucun appel de plus
                self.assertEqual([c[0] for c in client.calls], expected_calls)
                self.assertEqual(pub.connection_stats(),
                                 {"disconnections": 0, "reconnections": 0, "failed_reconnect_attempts": 0})

    def test_broker_closing_before_connack_fails_without_waiting_for_timeout(self):
        client = FakeClient(close_before_connack=True)
        pub = MqttPublisher("localhost", 1883, "simulator-test", connect_timeout_s=30,
                            client_factory=lambda cid: client)
        t0 = time.monotonic()
        with self.assertRaisesRegex(PublishError, "avant CONNACK"):
            pub.connect()
        self.assertLess(time.monotonic() - t0, 5)

    def test_disconnections_and_reconnections_are_counted(self):
        """L3 : compteurs repris dans stats.mqtt du manifeste."""
        pub, client = self.make()
        pub.connect()
        with self.assertLogs("simulator.publisher", level="WARNING") as logs:
            client.drop()             # perte de la connexion établie
            client.fail_reconnect()   # TCP refusé pendant que le broker redémarre
            client.drop()             # connexion fermée avant CONNACK : tentative échouée, pas une perte
            client.reconnect_ok()
            client.drop()
            client.reconnect_ok()
        self.assertEqual(pub.connection_stats(),
                         {"disconnections": 2, "reconnections": 2, "failed_reconnect_attempts": 2})
        self.assertEqual(sum("connexion MQTT perdue" in m for m in logs.output), 2)
        self.assertTrue(any("reconnexion MQTT n° 2" in m for m in logs.output))
        pub.close()                   # déconnexion volontaire : non comptée
        self.assertEqual(pub.connection_stats()["disconnections"], 2)

    def test_messages_published_while_disconnected_are_acknowledged_after_reconnect(self):
        pub, client = self.make()
        pub.connect()
        pub.publish("t", PAYLOAD, qos=1, retain=False)   # mid 1 : en vol au moment de la coupure
        with self.assertLogs("simulator.publisher", level="WARNING"):
            client.drop()
            client.rc = 4                                # MQTT_ERR_NO_CONN : paho garde le message en file
            pub.publish("t", PAYLOAD, qos=1, retain=False)
            self.assertEqual(pub.flush(0).pending, 2)
            client.rc = 0
            client.reconnect_ok()
        client.ack(1)                                    # renvoyés par paho après la reconnexion
        client.ack(2)
        r = pub.flush(1.0)
        self.assertEqual((r.published, r.acknowledged, r.pending, r.failed), (2, 2, 0, 0))
        self.assertEqual(pub.connection_stats(),
                         {"disconnections": 1, "reconnections": 1, "failed_reconnect_attempts": 0})
        self.assertTrue(all(p is PAYLOAD for _, p, _, _, _ in client.published))  # octets transmis tels quels

    def test_voluntary_close_is_neither_counted_nor_warned(self):
        pub, client = self.make()
        pub.connect()
        with self.assertNoLogs("simulator.publisher", level="WARNING"):
            pub.close()
        pub.close()
        self.assertEqual(client.calls.count(("disconnect",)), 1)
        self.assertEqual(pub.connection_stats()["disconnections"], 0)

    @unittest.skipUnless(importlib.util.find_spec("paho"), "paho-mqtt non installé (requirements.txt)")
    def test_default_factory_builds_real_paho_client_without_network(self):
        import paho.mqtt.client as mqtt

        client = _default_client_factory("simulator-test")
        self.assertIsInstance(client, mqtt.Client)
        pub = MqttPublisher("localhost", 1883, "simulator-test", client_factory=lambda cid: client)
        self.assertEqual(pub.describe()["protocol"], "MQTTv311")  # aucun connect() : aucun réseau


class AsyncAckClient(FakeClient):
    """Faux client dont les PUBACK arrivent d'un autre thread après ack_delay_s (None : jamais),
    comme avec le thread réseau de paho. Note, au moment de disconnect(), les accusés déjà délivrés."""

    def __init__(self, ack_delay_s, **kwargs):
        super().__init__(**kwargs)
        self.ack_delay_s = ack_delay_s
        self.lock = threading.Lock()
        self.acks_delivered = 0
        self.last_publish_at = None
        self.at_disconnect = None  # (accusés délivrés, messages publiés, instant monotone)

    def publish(self, topic, payload, qos, retain):
        info = super().publish(topic, payload, qos, retain)
        self.last_publish_at = time.monotonic()
        if self.ack_delay_s is not None:
            timer = threading.Timer(self.ack_delay_s, self._deliver_ack, args=(info.mid,))
            timer.daemon = True
            timer.start()
        return info

    def _deliver_ack(self, mid):
        with self.lock:
            self.acks_delivered += 1   # compté avant le callback : flush() ne peut pas le devancer
        self.ack(mid)

    def disconnect(self):
        with self.lock:
            self.at_disconnect = (self.acks_delivered, len(self.published), time.monotonic())
        super().disconnect()


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class MqttCliLifecycleTest(unittest.TestCase):
    """python -m simulator --output-mode mqtt, avec un faux client paho : aucun réseau.

    Vérifie l'ordre de fin de run (D68, D74) : attente des accusés QoS 1, PUIS déconnexion.
    """

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.runs = Path(self._tmp.name) / "runs"

    def tearDown(self):
        self._tmp.cleanup()

    def cli(self, client, *args):
        with mock.patch("simulator.publisher._default_client_factory", lambda cid: client):
            code = main(["--runs-dir", str(self.runs), "--log-level", "ERROR", "--output-mode", "mqtt",
                         "--speed", "1000", *args])
        manifests = list(self.runs.glob("*.json")) if self.runs.exists() else []
        return code, (json.loads(manifests[0].read_text(encoding="utf-8")) if manifests else None)

    def test_acks_are_awaited_before_disconnect(self):
        client = AsyncAckClient(ack_delay_s=0.2)
        code, manifest = self.cli(client, "--max-ticks", "2")
        self.assertEqual(code, EXIT_OK)
        acks, published, disconnected_at = client.at_disconnect
        self.assertEqual((published, acks), (106, 106))          # aucun accusé après la déconnexion
        self.assertGreaterEqual(disconnected_at - client.last_publish_at, 0.15)  # l'attente a bien eu lieu
        self.assertEqual([c[0] for c in client.calls], ["connect", "loop_start", "disconnect", "loop_stop"])
        st = manifest["stats"]
        self.assertEqual((st["messages_published"], st["messages_acknowledged"], st["messages_pending"]),
                         (106, 106, 0))
        self.assertEqual(st["mqtt"], {"disconnections": 0, "reconnections": 0, "failed_reconnect_attempts": 0})
        self.assertEqual(manifest["publisher"]["connect_timeout_s"], 10.0)
        self.assertEqual(manifest["publisher"]["reconnect_delay_s"], {"min": 1, "max": 10})

    def test_disconnect_only_after_flush_timeout_when_acks_are_missing(self):
        client = AsyncAckClient(ack_delay_s=None)
        code, manifest = self.cli(client, "--max-ticks", "2", "--flush-timeout", "0.3")
        self.assertEqual(code, EXIT_INCOMPLETE)
        acks, published, disconnected_at = client.at_disconnect
        self.assertEqual((published, acks), (106, 0))
        self.assertGreaterEqual(disconnected_at - client.last_publish_at, 0.29)
        self.assertEqual(manifest["incomplete_reasons"], ["max_ticks_limit", "unacknowledged_messages"])
        self.assertEqual(manifest["stats"]["messages_pending"], 106)

    def test_connection_failure_publishes_nothing_and_closes_client(self):
        for client, calls in ((FakeClient(send_connack=False), ["connect", "loop_start", "disconnect", "loop_stop"]),
                              (FakeClient(connect_error=ConnectionRefusedError("refusé")), ["connect"])):
            with self.subTest(calls=calls):
                t0 = time.monotonic()
                code, manifest = self.cli(client, "--max-ticks", "1", "--connect-timeout", "0.2")
                self.assertEqual(code, EXIT_INVALID)
                self.assertLess(time.monotonic() - t0, 5)
                self.assertIsNone(manifest)                      # aucun run démarré
                self.assertEqual(client.published, [])
                self.assertEqual([c[0] for c in client.calls], calls)
                self.assertEqual(client.connect_timeout, 0.2)

    def test_invalid_connect_timeout_is_rejected(self):
        for value in ("0", "-1", "nan", "inf"):
            with self.subTest(value=value):
                client = FakeClient()
                code, manifest = self.cli(client, "--connect-timeout", value)
                self.assertEqual(code, EXIT_INVALID)
                self.assertIsNone(manifest)
                self.assertEqual(client.calls, [])


if __name__ == "__main__":
    unittest.main()
