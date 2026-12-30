"""Intégration MQTT réelle de l'Edge avec le broker Mosquitto partagé (J2.5.1-C, D75, D92, D157, D159).

DÉSACTIVÉS PAR DÉFAUT. Activation (broker déjà démarré, il n'est ni arrêté ni redémarré ici) :

    SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest edge.tests.test_mqtt_integration -v

Si la variable vaut 1 et que Mosquitto est injoignable sur 127.0.0.1:1883, le module échoue (D75).

- Les messages d'essai sont publiés sur les topics de production v2 : ce sont les seuls que l'Edge reçoit (D92).
  Chaque test utilise un run_id neuf, et des identifiants clients uniques.
- Les sessions persistantes créées par les tests sont purgées à la fin (connexion clean_session=True).
- Coupures et indisponibilité : relais TCP local (tcp_proxy.py), jamais un arrêt du broker.
- Corpus : si EDGE_JSONL_CORPUS désigne des sorties JSONL du simulateur, leurs octets sont republiés tels quels.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from collections import Counter
from pathlib import Path
from unittest import mock

from edge.config import PROJECT_ROOT
from edge.mqtt_config import EdgeMqttConfig
from edge.subscriber import COMPLETED, FAILED, EdgeSubscriber
from edge.tests import fixtures
from edge.tests.streams import contract_message_id, message
from edge.tests.tcp_proxy import TcpProxy
from edge.tests.test_jsonl_replay import CORPUS, jsonl_messages

ENABLED = os.environ.get("SMART_HOSPITAL_MQTT_IT") == "1"
SKIP = "tests d'intégration MQTT désactivés : définir SMART_HOSPITAL_MQTT_IT=1 (broker déjà démarré)"
HOST, PORT = "127.0.0.1", 1883
REAL_FSYNC = os.fsync


def mqtt_client(client_id, clean_session=True):
    import paho.mqtt.client as mqtt
    return mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                       protocol=mqtt.MQTTv311, clean_session=clean_session)


def setUpModule():
    if not ENABLED:
        return
    probe = mqtt_client(f"edge-it-probe-{uuid.uuid4().hex[:8]}")
    try:
        probe.connect(HOST, PORT, 10)
    except OSError as exc:
        raise RuntimeError(f"SMART_HOSPITAL_MQTT_IT=1 mais Mosquitto est INACCESSIBLE sur {HOST}:{PORT} ({exc})") from exc
    probe.disconnect()


def report(name, data):
    sys.stderr.write(f"\n[EDGE-IT] {name} : {json.dumps(data, ensure_ascii=False, sort_keys=True)}\n")


def wait_for(predicate, timeout=15.0, step=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(step)
    return predicate()


def purge_session(client_id):
    """Supprime la session persistante d'un client de test (et les messages qu'elle retient)."""
    c = mqtt_client(client_id, clean_session=True)
    c.connect(HOST, PORT, 10)
    c.loop_start()
    time.sleep(0.2)
    c.disconnect()
    c.loop_stop()


class Publisher:
    def __init__(self, inflight=100):
        self.client = mqtt_client(f"edge-it-pub-{uuid.uuid4().hex[:8]}")
        self.client.max_inflight_messages_set(inflight)
        self.client.connect(HOST, PORT, 30)
        self.client.loop_start()
        self.infos = []

    def publish(self, topic, payload, wait=True):
        info = self.client.publish(topic, payload, qos=1, retain=False)
        if wait:
            info.wait_for_publish(10)
        else:
            self.infos.append(info)
        return info

    def message(self, m, wait=True):
        return self.publish(fixtures.topic_for(m), fixtures.payload(m), wait)

    def drain(self, timeout=60):
        for info in self.infos:
            info.wait_for_publish(timeout)
        self.infos.clear()

    def close(self):
        self.drain()
        self.client.disconnect()
        self.client.loop_stop()


@unittest.skipUnless(ENABLED, SKIP)
class EdgeMqttTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.run_id = str(uuid.uuid4())
        self.client_id = f"edge-it-{uuid.uuid4().hex[:10]}"
        self.addCleanup(purge_session, self.client_id)
        self.pub = Publisher()
        self.addCleanup(self.pub.close)

    def config(self, **overrides):
        values = dict(client_id=self.client_id, output_root=Path(self.tmp.name), connect_timeout_s=10,
                      reconnect_min_delay_s=1, reconnect_max_delay_s=2, kafka_enabled=False)
        values.update(overrides)
        return EdgeMqttConfig(**values)

    def edge(self, start=True, **overrides):
        sub = EdgeSubscriber(self.config(**overrides))
        self.addCleanup(sub.close)
        if start:
            sub.start()
            self.assertTrue(sub.wait_ready(10), "Edge non abonné en 10 s")
        return sub

    def msg(self, s, **kwargs):
        kwargs.setdefault("run_id", self.run_id)
        return message(s, **kwargs)

    @staticmethod
    def lines(sub, name):
        return [json.loads(x) for x in (sub.directory / f"{name}.jsonl").read_bytes().splitlines()]

    def stop(self, sub):
        sub.request_stop("test")
        return sub.close()


class ReceptionTest(EdgeMqttTestCase):
    def test_connect_subscribe_receive_accept_and_ack(self):
        sub = self.edge()
        sent = [self.msg(s) for s in range(5)]
        for m in sent:
            self.pub.message(m)
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 5))
        self.assertEqual(self.stop(sub), COMPLETED)
        accepted = self.lines(sub, "accepted")
        self.assertEqual([r["sequence"] for r in accepted], [0, 1, 2, 3, 4])
        self.assertEqual([base64.b64decode(r["payload_b64"]) for r in accepted], [fixtures.payload(m) for m in sent])
        self.assertEqual({r["topic"] for r in accepted}, {"smart-hospital/v2/devices/MON-501/vitals"})
        self.assertTrue(all(r["mqtt"]["qos"] == 1 and not r["mqtt"]["retain"] and not r["mqtt"]["dup"]
                            for r in accepted))
        metrics = json.loads((sub.directory / "metrics.json").read_text(encoding="utf-8"))
        self.assertEqual((metrics["acks"]["sent"], metrics["acks"]["pending"]), (5, 0))
        self.assertEqual(metrics["mqtt"]["granted_qos"], 1)
        # Accusés reçus par le broker : une nouvelle session du même client ne reçoit rien de nouveau.
        again = self.edge()
        time.sleep(1.5)
        self.assertEqual(again.receptions["received"], 0)
        self.assertTrue(again.mqtt["session_present_last"])
        report("reception", {"metrics_acks": metrics["acks"], "write_batch_ms": metrics["timings_ms"]["write_batch"]})

    def test_rejections_duplicates_collision_and_gap(self):
        sub = self.edge()
        m0 = self.msg(0)
        bad_date = self.msg(5)
        bad_date["sent_time"] = "2026-02-30T10:00:00.000Z"
        bad_type = self.msg(6)
        bad_type["vitals"]["hr_bpm"] = "66"
        mismatch = self.msg(7)
        mismatch["message_id"] = contract_message_id(self.run_id, "MON-501", 70)
        collision = self.msg(0)
        collision["vitals"]["spo2_pct"] = 80
        topic = fixtures.topic_for("MON-501")
        self.pub.message(m0)
        self.pub.publish(topic, b'{"schema_version":"2.0.0",')                                      # JSON invalide
        self.pub.publish(topic, fixtures.payload(self.msg(8))[:-1] + b',"sequence":8}')             # clé dupliquée
        for m in (bad_date, bad_type, mismatch):
            self.pub.message(m)
        self.pub.message(m0)                     # doublon exact
        self.pub.message(collision)              # même message_id, contenu différent
        self.pub.message(self.msg(3))            # trou 1..2
        self.pub.message(self.msg(1))            # désordre, comble une partie du trou
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 10))
        self.assertEqual(self.stop(sub), COMPLETED)
        accepted, rejected, dups = (self.lines(sub, n) for n in ("accepted", "rejected", "duplicates"))
        self.assertEqual([r["sequence"] for r in accepted], [0, 3, 1])
        self.assertEqual(accepted[1]["events"], ["sequence_gap"])
        self.assertEqual(accepted[2]["events"], ["out_of_order", "recovered_gap"])
        self.assertEqual([r["rejection"]["reason"] for r in rejected],
                         ["invalid_json", "duplicate_json_key", "invalid_date_time", "schema_validation_failed",
                          "message_id_mismatch"])
        self.assertEqual([(r["status"], r.get("duplicate_check"), r["differing_fields"]) for r in dups],
                         [("duplicate", "identical_bytes", []), ("message_id_collision", None, ["vitals.spo2_pct"])])
        metrics = json.loads((sub.directory / "metrics.json").read_text(encoding="utf-8"))
        self.assertEqual(metrics["outputs"]["lines"], {"accepted": 3, "rejected": 5, "duplicates": 2})
        self.assertEqual(metrics["processor"]["open_missing_sequences"], 1)          # séquence 2 : jamais déclarée perdue
        self.assertEqual(metrics["acks"]["sent"], 10)

    def test_test_root_and_v1_topics_are_not_consumed(self):
        sub = self.edge()
        m = self.msg(0)
        self.pub.publish(f"smart-hospital-test/v2/devices/{m['device_id']}/vitals", fixtures.payload(m))
        self.pub.publish(f"smart-hospital/v1/devices/{m['device_id']}/vitals", fixtures.payload(m))
        time.sleep(1.5)
        self.assertEqual(sub.receptions["received"], 0)
        self.pub.message(m)                       # témoin : le topic de production arrive bien
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 1))

    def test_simulator_accelerated_flow_is_not_consumed(self):
        sub = self.edge()
        runs = Path(self.tmp.name) / "sim"
        proc = subprocess.run([sys.executable, "-m", "simulator", "--mode", "synthetic", "--synthetic-patients", "2",
                               "--synthetic-seed", "42", "--output-mode", "mqtt", "--speed", "10", "--max-ticks", "20",
                               "--runs-dir", str(runs)], cwd=PROJECT_ROOT, capture_output=True, text=True,
                              encoding="utf-8", errors="replace", timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr[-2000:])
        manifest = json.loads(next(runs.glob("*.json")).read_text(encoding="utf-8"))
        time.sleep(1.0)
        self.assertGreater(manifest["stats"]["messages_published"], 0)
        self.assertEqual(sub.receptions["received"], 0)          # flux à vitesse 10 : racine de test (D69, D92)
        report("vitesse 10", {"simulator_published": manifest["stats"]["messages_published"],
                              "edge_received": sub.receptions["received"]})


class AckDurabilityTest(EdgeMqttTestCase):
    def test_write_error_sends_no_ack_and_broker_redelivers(self):
        first = self.edge()
        m = self.msg(0)
        with mock.patch("edge.outputs.os.fsync", side_effect=OSError(28, "No space left on device")):
            self.pub.message(m)
            self.assertTrue(wait_for(lambda: first.write_errors == 1))
            self.assertTrue(wait_for(lambda: first._worker_done.is_set()))
        self.assertEqual(first.close(), FAILED)
        self.assertEqual(first.acks["sent"], 0)
        second = self.edge()                       # même client : session persistante
        self.assertTrue(wait_for(lambda: second.receptions["processed"] == 1))
        self.assertEqual(self.stop(second), COMPLETED)
        record = self.lines(second, "accepted")[0]
        self.assertEqual(base64.b64decode(record["payload_b64"]), fixtures.payload(m))
        self.assertTrue(record["mqtt"]["dup"])     # renvoi du broker : le message n'avait pas été acquitté
        report("erreur d'écriture", {"first_status": first.status, "redelivered_dup": record["mqtt"]["dup"]})

    def test_crash_between_write_and_ack_is_redelivered_and_traceable(self):
        first = self.edge()
        first.client.ack = lambda mid, qos: 0      # « plantage » après l'écriture, avant tout PUBACK
        sent = [self.msg(s) for s in range(3)]
        for m in sent:
            self.pub.message(m)
        self.assertTrue(wait_for(lambda: first.receptions["processed"] == 3))
        first.request_stop("test")
        first.close()
        second = self.edge()                       # redémarrage : état en mémoire perdu (D156)
        self.assertTrue(wait_for(lambda: second.receptions["processed"] == 3))
        self.assertEqual(self.stop(second), COMPLETED)
        ids_first = [r["message_id"] for r in self.lines(first, "accepted")]
        replayed = self.lines(second, "accepted")
        self.assertEqual(ids_first, [m["message_id"] for m in sent])
        self.assertEqual([r["message_id"] for r in replayed], ids_first)   # acceptés de nouveau : rattrapage aval
        self.assertTrue(all(r["mqtt"]["dup"] for r in replayed))
        self.assertEqual({r["payload_sha256"] for r in replayed},
                         {hashlib.sha256(fixtures.payload(m)).hexdigest() for m in sent})
        report("arrêt entre écriture et accusé", {"first_run_accepted": len(ids_first),
                                                   "second_run_accepted_again": len(replayed)})


class ReconnectionTest(EdgeMqttTestCase):
    def test_reconnect_receives_messages_published_during_outage(self):
        proxy = TcpProxy().start()
        self.addCleanup(proxy.close)
        sub = self.edge(port=proxy.port)
        for s in range(5):
            self.pub.message(self.msg(s))
        self.assertTrue(wait_for(lambda: sub.acks["sent"] == 5))
        time.sleep(0.3)                            # laisse partir les PUBACK déjà remis à paho
        proxy.stop_listening()
        proxy.cut()
        self.assertTrue(wait_for(lambda: sub.mqtt["unexpected_disconnections"] == 1))
        for s in range(5, 10):                     # publiés pendant la coupure : retenus par la session persistante
            self.pub.message(self.msg(s))
        proxy.start()
        self.assertTrue(wait_for(lambda: sub.processor.counters.accepted == 10, timeout=20),
                        f"receptions={sub.receptions} mqtt={sub.mqtt} proxy_connections={proxy.connections_accepted}")
        self.assertEqual(self.stop(sub), COMPLETED)
        accepted = self.lines(sub, "accepted")
        self.assertEqual(sorted(r["sequence"] for r in accepted), list(range(10)))
        # Un PUBACK encore dans la file de paho au moment de la coupure est perdu : le broker renvoie alors le
        # message (drapeau dup), et l'Edge le classe en doublon exact. Ce renvoi est légitime.
        redelivered = self.lines(sub, "duplicates")
        self.assertTrue(all(r["status"] == "duplicate" and r["duplicate_check"] == "identical_bytes"
                            and r["mqtt"]["dup"] and r["sequence"] < 5 for r in redelivered), redelivered)
        self.assertEqual(sub.receptions["received"], 10 + len(redelivered))
        self.assertEqual((sub.mqtt["connections"], sub.mqtt["reconnections"], sub.mqtt["session_lost"]), (2, 1, 0))
        self.assertTrue(sub.mqtt["session_present_last"])
        self.assertEqual(sub.processor.counters.gaps_detected, 0)
        report("reconnexion", {"mqtt": sub.mqtt, "received": sub.receptions["received"],
                               "redelivered_duplicates": len(redelivered)})

    def test_qos1_redelivery_after_lost_acks_is_classified_duplicate(self):
        proxy = TcpProxy().start()
        self.addCleanup(proxy.close)
        sub = self.edge(port=proxy.port)
        proxy.hold_upstream = True                 # PUBACK de l'Edge retenus : jamais transmis au broker
        sent = [self.msg(s) for s in range(3)]
        for m in sent:
            self.pub.message(m)
        self.assertTrue(wait_for(lambda: sub.acks["sent"] == 3))
        proxy.cut()
        proxy.hold_upstream = False
        self.assertTrue(wait_for(lambda: sub.receptions["processed"] == 6, timeout=20))
        self.assertEqual(self.stop(sub), COMPLETED)
        dups = self.lines(sub, "duplicates")
        self.assertEqual(len(self.lines(sub, "accepted")), 3)
        self.assertEqual([(r["status"], r["duplicate_check"], r["mqtt"]["dup"]) for r in dups],
                         [("duplicate", "identical_bytes", True)] * 3)
        self.assertEqual(sorted(r["sequence"] for r in dups), [0, 1, 2])
        report("doublons QoS 1 après reconnexion", {"duplicates": len(dups), "mqtt": sub.mqtt})

    def test_broker_unavailable_at_start(self):
        proxy = TcpProxy()                         # port réservé, aucune écoute
        failing = self.edge(start=False, port=proxy.port, connect_timeout_s=1.5)
        self.assertEqual(failing.run(), FAILED)
        self.assertEqual(failing.termination["reason"], "connect_failed")
        waiting = self.edge(start=False, port=proxy.port, connect_timeout_s=0)   # 0 : attente sans limite
        result = {}
        runner = threading.Thread(target=lambda: result.setdefault("status", waiting.run()))
        runner.start()
        time.sleep(2.0)
        self.assertFalse(waiting.wait_ready(0))
        proxy.start()
        self.addCleanup(proxy.close)
        self.assertTrue(waiting.wait_ready(15))
        self.pub.message(self.msg(0))
        self.assertTrue(wait_for(lambda: waiting.receptions["processed"] == 1))
        waiting.request_stop("test")
        runner.join(30)
        self.assertEqual(result["status"], COMPLETED)
        report("broker indisponible au démarrage", {"connect_failed_status": failing.status,
                                                    "later_status": result["status"]})


class CliTest(EdgeMqttTestCase):
    def test_cli_signal_graceful_stop(self):
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        proc = subprocess.Popen([sys.executable, "-m", "edge", "--client-id", self.client_id, "--output-root",
                                 self.tmp.name, "--connect-timeout", "10"], cwd=PROJECT_ROOT, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
                                creationflags=flags, env=dict(os.environ, PYTHONIOENCODING="utf-8"))
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        stderr_lines = []
        reader = threading.Thread(target=lambda: stderr_lines.extend(proc.stderr), daemon=True)
        reader.start()
        self.assertTrue(wait_for(lambda: any("abonné à" in line for line in stderr_lines), timeout=20),
                        "".join(stderr_lines))
        for s in range(3):
            self.pub.message(self.msg(s))
        run_dir = next(Path(self.tmp.name).iterdir())
        self.assertTrue(wait_for(lambda: len((run_dir / "accepted.jsonl").read_bytes().splitlines()) == 3))
        proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
        proc.wait(timeout=30)
        reader.join(5)                             # le fil lecteur s'arrête à la fin du flux d'erreur
        out = proc.stdout.read()
        self.assertEqual(proc.returncode, 0, "".join(stderr_lines)[-3000:])
        manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["status"], "completed")
        self.assertEqual(manifest["termination"]["reason"], "signal")
        self.assertEqual(manifest["termination"]["signal"], "SIGBREAK" if os.name == "nt" else "SIGINT")
        self.assertEqual(manifest["counters"]["acks"]["sent"], 3)
        self.assertIn("status=completed exit=0", out)
        report("arrêt par signal", {"signal": manifest["termination"]["signal"], "exit": proc.returncode})


@unittest.skipUnless(ENABLED and CORPUS, "corpus JSONL absent (EDGE_JSONL_CORPUS) ou intégration désactivée")
class CorpusTest(EdgeMqttTestCase):
    """Non-régression : les octets des corpus du simulateur, republiés sur le broker réel, avec des copies."""

    MAX_AHEAD = 2000          # publiés d'avance au plus, par rapport aux réceptions traitées (contre-pression)
    COPY_EVERY = 997          # une copie exacte supplémentaire tous les 997 messages

    def test_corpus_through_real_broker(self):
        for path in CORPUS:
            with self.subTest(corpus=path.name):
                client_id = f"edge-it-{uuid.uuid4().hex[:10]}"
                self.addCleanup(purge_session, client_id)
                sub = self.edge(client_id=client_id)
                pub = Publisher(inflight=1000)
                self.addCleanup(pub.close)
                expected = Counter()
                copies = 0
                t0 = time.perf_counter()
                published = 0
                for index, (_, topic, payload) in enumerate(jsonl_messages(path)):
                    while published - sub.receptions["processed"] > self.MAX_AHEAD:
                        time.sleep(0.005)
                    pub.publish(topic, bytes(payload), wait=False)
                    published += 1
                    expected[hashlib.sha256(payload).hexdigest()] += 1
                    if index % self.COPY_EVERY == 0:
                        pub.publish(topic, bytes(payload), wait=False)
                        published += 1
                        copies += 1
                pub.drain()
                self.assertTrue(wait_for(lambda: sub.receptions["processed"] == published, timeout=120))
                elapsed = time.perf_counter() - t0
                self.assertEqual(self.stop(sub), COMPLETED)
                accepted = self.lines(sub, "accepted")
                dups = self.lines(sub, "duplicates")
                metrics = json.loads((sub.directory / "metrics.json").read_text(encoding="utf-8"))
                self.assertEqual(Counter(r["payload_sha256"] for r in accepted), expected)   # aucun message perdu
                self.assertEqual(len(dups), copies)
                self.assertTrue(all(r["status"] == "duplicate" and r["duplicate_check"] == "identical_bytes"
                                    for r in dups))
                self.assertEqual(self.lines(sub, "rejected"), [])
                p = metrics["processor"]
                self.assertEqual((p["gaps_detected"], p["out_of_order"], p["message_id_collisions"]), (0, 0, 0))
                self.assertEqual(metrics["outputs"]["lines"],
                                 {"accepted": len(accepted), "rejected": 0, "duplicates": copies})
                self.assertEqual((metrics["acks"]["sent"], metrics["acks"]["pending"]), (published, 0))
                report(f"corpus {path.name}", {
                    "messages": sum(expected.values()), "copies": copies, "receptions": published,
                    "elapsed_s": round(elapsed, 2), "rate_msg_s": round(published / elapsed, 1),
                    "timings_ms": metrics["timings_ms"], "batch_size": metrics["batch_size"],
                    "max_queue_depth": metrics["receptions"]["max_queue_depth"],
                    "peak_rss_bytes": metrics["process"]["peak_rss_bytes"], "fsyncs": metrics["outputs"]["fsyncs"],
                    "bytes": metrics["outputs"]["bytes"]})


if __name__ == "__main__":
    unittest.main()
