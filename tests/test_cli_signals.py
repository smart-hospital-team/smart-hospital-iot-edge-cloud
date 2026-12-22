"""Arrêts par de VRAIS signaux envoyés par un autre processus (J2.4.5-B, D139) : T-STOP-11 à T-STOP-16.

La ligne de commande est lancée en sous-processus (sys.executable -m simulator), en mode Synthetic (K = 7,
graine 42) : aucune dépendance à Numerics.csv ni au broker réel. Le processus de test envoie les signaux :
SIGINT et SIGTERM sous POSIX ; CTRL_BREAK_EVENT sous Windows (processus créé avec CREATE_NEW_PROCESS_GROUP,
signal reçu comme SIGBREAK). SIGTERM envoyé par un autre processus n'est pas interceptable sous Windows
(os.kill termine le processus par TerminateProcess) : T-STOP-12 y est ignoré.

Déclencheurs observables, délais bornés : lignes du fichier JSONL, PUBLISH reçus par un faux broker local, ou
messages du journal de l'enfant (horodatés à la milliseconde). Latence mesurée = horodatage du message
« production arrêtée » (ou « interruption ») moins l'instant d'envoi du signal ; elle est distincte de la
durée de l'attente des accusés et de la durée totale. Seuil : 0,5 s (D139, J2.4.5-B).

Faux broker local (FakeBroker) : MQTT 3.1.1 minimal sur 127.0.0.1, port choisi par le système ; CONNACK et
PINGRESP ; les PUBLISH sont lus sans JAMAIS de PUBACK, si bien que l'attente des accusés dure --flush-timeout.

T-STOP-13 : l'enfant exécute la vraie CLI (simulator.cli.main) avec un publieur JSONL de test qui marque une
pause au milieu d'un tick (par tranches de 10 ms) ; c'est le seul moyen de placer de façon fiable un second
signal pendant la production. Les deux signaux viennent du processus de test ; le second n'est envoyé qu'après
le message de réception du premier (deux signaux identiques non traités se confondraient).

Identifiants : docs/J2.4_PLAN_DE_TEST.md (T-STOP-11 à T-STOP-16, D139). Le code de production n'est pas modifié.
"""
from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime
from pathlib import Path

import support
from simulator.cli import EXIT_INCOMPLETE, EXIT_INTERRUPTED, EXIT_OK
from simulator.manifest import (CAUSE_INTERRUPTED, CAUSE_STOP_REQUESTED, REASON_INTERRUPTED, REASON_UNACKNOWLEDGED,
                                RUN_TERMINATED, STATUS_COMPLETED, STATUS_INCOMPLETE, classify_run)

WINDOWS = os.name == "nt"
K = 7                                   # patients Synthetic : exactement K messages par tick
LATENCY_MAX_S = 0.5                     # signal -> arrêt de la production (critère de J2.4.5-B)
WAIT_S = 30                             # attente bornée d'un état observable
EXIT_WAIT_S = 60                        # attente bornée de la fin d'un enfant
SIGTERM_SKIP = ("Windows : un SIGTERM envoyé par un autre processus termine le processus par TerminateProcess, "
                "sans gestionnaire ; la réception POSIX de SIGTERM n'y est pas reproductible (D139)")

# Signal d'arrêt « courant » : SIGINT sous POSIX, CTRL_BREAK_EVENT (reçu comme SIGBREAK) sous Windows.
STOP = (signal.CTRL_BREAK_EVENT, "SIGBREAK") if WINDOWS else (signal.SIGINT, "SIGINT")
TERM = (signal.CTRL_BREAK_EVENT, "SIGBREAK") if WINDOWS else (signal.SIGTERM, "SIGTERM")

TS = r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})"
RECEIVED = re.compile(TS + r" WARNING \S+ : (SIG\w+) reçu")
STOPPED = re.compile(TS + r" WARNING \S+ : arrêt demandé \((SIG\w+)\) : production arrêtée avant le tick (\d+)")
FORCED = re.compile(TS + r" WARNING \S+ : interruption \(Ctrl\+C\)")
FLUSH_ABANDONED = re.compile(TS + r" WARNING \S+ : seconde interruption pendant l'attente des accusés")
ENDED = re.compile(TS + r" INFO \S+ : run \S+ terminé")
PAUSED = "PAUSE-MILIEU-DE-TICK"

SYNTHETIC = ["--mode", "synthetic", "--synthetic-patients", str(K), "--synthetic-seed", "42", "--log-level", "INFO"]

# Enfant de T-STOP-13 : vraie CLI, publieur JSONL de test qui s'arrête au milieu d'un tick (au plus pause_max_s).
SLOW_CHILD = r"""
import sys, time
import simulator.cli as cli
PAUSE_AT, PAUSE_MAX_S = int(sys.argv[1]), float(sys.argv[2])
class PausingJsonl(cli.JsonlPublisher):
    count = 0
    def publish(self, topic, payload, *, qos, retain):
        super().publish(topic, payload, qos=qos, retain=retain)
        type(self).count += 1
        if type(self).count == PAUSE_AT:
            sys.stderr.write("PAUSE-MILIEU-DE-TICK\n")
            sys.stderr.flush()
            end = time.monotonic() + PAUSE_MAX_S
            while time.monotonic() < end:
                time.sleep(0.01)
cli.JsonlPublisher = PausingJsonl
sys.exit(cli.main(sys.argv[3:]))
"""


def log_time(stamp: str) -> float:
    """Horodatage du journal (heure locale, millisecondes) en secondes depuis l'époque."""
    return datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S,%f").timestamp()


def iso_time(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def report(name: str, data: dict) -> None:
    """Mesures lisibles dans la sortie des tests (reprises dans le rapport de J2.4.5-B)."""
    sys.stderr.write(f"\n[SIG] {name} : {json.dumps(data, ensure_ascii=False, sort_keys=True)}\n")


class Child:
    """Sous-processus de la CLI, journal dans un fichier ; toujours terminé en nettoyage (aucun orphelin)."""

    def __init__(self, case: "SignalCase", args: list[str], *, code: str | None = None):
        case.children += 1
        self.log = case.tmp / f"child-{case.children}.log"
        self._log_file = self.log.open("wb")
        cmd = [sys.executable, "-m", "simulator", *args] if code is None else [sys.executable, "-c", code, *args]
        env = {**os.environ, "PYTHONUTF8": "1"}
        env.pop("SMART_HOSPITAL_MQTT_IT", None)
        kwargs = ({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if WINDOWS
                  else {"start_new_session": True})
        self.proc = subprocess.Popen(cmd, cwd=support.PROJECT_ROOT, stdout=self._log_file,
                                     stderr=subprocess.STDOUT, env=env, **kwargs)
        case.addCleanup(self.cleanup)

    def text(self) -> str:
        return self.log.read_text(encoding="utf-8", errors="replace")

    def send(self, sig: int) -> float:
        sent = time.time()
        self.proc.send_signal(sig)
        return sent

    def wait_for(self, pattern, timeout: float = WAIT_S) -> re.Match | str:
        """Attend un message du journal (motif compilé ou texte) ; échoue si l'enfant se termine sans lui."""
        deadline = time.monotonic() + timeout
        while True:
            text = self.text()
            found = pattern.search(text) if isinstance(pattern, re.Pattern) else (pattern if pattern in text else None)
            if found:
                return found
            if self.proc.poll() is not None or time.monotonic() > deadline:
                raise AssertionError(f"message {getattr(pattern, 'pattern', pattern)!r} absent "
                                     f"(code {self.proc.poll()}) :\n{text[-3000:]}")
            time.sleep(0.01)

    def wait_exit(self, timeout: float = EXIT_WAIT_S) -> int:
        try:
            code = self.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            raise AssertionError(f"l'enfant ne s'est pas terminé en {timeout} s :\n{self.text()[-3000:]}")
        self._log_file.close()
        return code

    def cleanup(self) -> None:
        if self.proc.poll() is None:
            if WINDOWS:  # le python.exe d'un venv est un lanceur : tuer aussi l'interpréteur qu'il a créé
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(self.proc.pid)], capture_output=True)
            else:
                self.proc.kill()
            self.proc.wait(10)
        self._log_file.close()


class FakeBroker:
    """MQTT 3.1.1 minimal sur 127.0.0.1 : CONNACK, PINGRESP ; PUBLISH lus et comptés, jamais acquittés."""

    def __init__(self):
        self._server = socket.create_server(("127.0.0.1", 0))
        self.port = self._server.getsockname()[1]
        self._lock = threading.Lock()
        self._conns: list[socket.socket] = []
        self.publishes = 0
        self.disconnects = 0
        self._closed = False
        threading.Thread(target=self._accept, name="fake-broker", daemon=True).start()

    def count(self) -> int:
        with self._lock:
            return self.publishes

    def _accept(self) -> None:
        while not self._closed:
            try:
                conn, _ = self._server.accept()
            except OSError:
                return
            with self._lock:
                self._conns.append(conn)
            threading.Thread(target=self._serve, args=(conn,), name="fake-broker-conn", daemon=True).start()

    @staticmethod
    def _read(conn: socket.socket, n: int) -> bytes:
        data = b""
        while len(data) < n:
            chunk = conn.recv(n - len(data))
            if not chunk:
                raise ConnectionError("connexion fermée")
            data += chunk
        return data

    def _serve(self, conn: socket.socket) -> None:
        try:
            while True:
                kind = self._read(conn, 1)[0] >> 4
                length, shift = 0, 0
                while True:                                   # longueur restante (entier variable)
                    byte = self._read(conn, 1)[0]
                    length |= (byte & 0x7F) << shift
                    shift += 7
                    if not byte & 0x80:
                        break
                self._read(conn, length)
                if kind == 1:                                 # CONNECT -> CONNACK, session acceptée
                    conn.sendall(b"\x20\x02\x00\x00")
                elif kind == 3:                               # PUBLISH (QoS 1) : jamais de PUBACK
                    with self._lock:
                        self.publishes += 1
                elif kind == 12:                              # PINGREQ -> PINGRESP
                    conn.sendall(b"\xd0\x00")
                elif kind == 14:                              # DISCONNECT
                    with self._lock:
                        self.disconnects += 1
                    return
        except (OSError, ConnectionError):
            return
        finally:
            conn.close()

    def close(self) -> None:
        self._closed = True
        self._server.close()
        with self._lock:
            for conn in self._conns:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                conn.close()


class SignalCase(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.tmp = Path(self._tmpdir.name)
        self.runs = self.tmp / "runs"
        self.children = 0

    # -- outils -----------------------------------------------------------------------------------
    def wait_until(self, condition, what: str, child: Child, timeout: float = WAIT_S) -> None:
        deadline = time.monotonic() + timeout
        while not condition():
            if child.proc.poll() is not None:
                self.fail(f"{what} : l'enfant s'est terminé (code {child.proc.poll()}) :\n{child.text()[-3000:]}")
            if time.monotonic() > deadline:
                self.fail(f"{what} : délai de {timeout} s dépassé :\n{child.text()[-3000:]}")
            time.sleep(0.01)

    def jsonl_lines(self) -> int:
        files = list(self.runs.glob("*.messages.jsonl")) if self.runs.exists() else []
        return files[0].read_bytes().count(b"\n") if files else 0

    def manifests(self) -> dict[str, dict]:
        return {p.stem: json.loads(p.read_text(encoding="utf-8")) for p in self.runs.glob("*.json")}

    def only_manifest(self) -> dict:
        manifests = self.manifests()
        self.assertEqual(len(manifests), 1, manifests.keys())
        return next(iter(manifests.values()))

    def messages(self, run_id: str) -> list[dict]:
        path = self.runs / f"{run_id}.messages.jsonl"
        return [json.loads(line)["payload"] for line in path.read_bytes().splitlines()]

    def assert_no_lock_and_terminated(self, manifest: dict) -> None:
        self.assertEqual(list(self.runs.glob("*.lock")), [])                       # verrou supprimé (D103)
        self.assertNotEqual(manifest["status"], "running")
        self.assertEqual(classify_run(self.runs, manifest["run_id"]), RUN_TERMINATED)

    def assert_whole_ticks(self, manifest: dict, messages: list[dict]) -> None:
        """Aucun tick partiel : K messages par tick, séquences continues de 0 à ticks_completed - 1."""
        st = manifest["stats"]
        self.assertEqual(st["ticks_started"], st["ticks_completed"])
        self.assertEqual(len(messages), K * st["ticks_completed"])
        self.assertEqual(st["messages_published"], len(messages))
        sequences: dict[str, list[int]] = {}
        for m in messages:
            sequences.setdefault(m["device_id"], []).append(m["sequence"])
        self.assertEqual(len(sequences), K)
        self.assertTrue(all(s == list(range(st["ticks_completed"])) for s in sequences.values()))

    def finite_jsonl_stop(self, sig: int, name: str, label: str) -> dict:
        """Run fini en JSONL (3 passages, vitesse 100), arrêté par un signal après environ 100 ticks."""
        child = Child(self, [*SYNTHETIC, "--output-mode", "jsonl", "--runs-dir", str(self.runs),
                             "--loops", "3", "--speed", "100"])
        self.wait_until(lambda: self.jsonl_lines() >= K * 100, "100 ticks écrits", child)
        sent = child.send(sig)
        code = child.wait_exit()
        text = child.text()
        self.assertEqual(code, EXIT_INTERRUPTED, text[-3000:])
        m = self.only_manifest()
        self.assertEqual((m["mode"], m["status"], m["incomplete_reasons"]),
                         ("synthetic", STATUS_INCOMPLETE, [REASON_INTERRUPTED]))
        self.assertEqual(m["termination"], {"cause": CAUSE_STOP_REQUESTED, "signal": name, "error": None})
        self.assertEqual(m["plan"]["loops_requested"], 3)
        messages = self.messages(m["run_id"])
        self.assert_whole_ticks(m, messages)
        self.assert_no_lock_and_terminated(m)
        received, stopped = RECEIVED.search(text), STOPPED.search(text)
        self.assertIsNotNone(received, text[-3000:])
        self.assertIsNotNone(stopped, text[-3000:])
        self.assertEqual((received.group(2), stopped.group(2)), (name, name))
        self.assertEqual(int(stopped.group(3)), m["stats"]["ticks_completed"])
        latency = log_time(stopped.group(1)) - sent
        last_sent = max(iso_time(x["sent_time"]) for x in messages)
        report(label, {"signal": name, "code": code, "ticks_completed": m["stats"]["ticks_completed"],
                       "messages": len(messages), "delivery_s": round(log_time(received.group(1)) - sent, 3),
                       "latency_s": round(latency, 3), "last_sent_time_minus_signal_s": round(last_sent - sent, 3)})
        self.assertLessEqual(latency, LATENCY_MAX_S)
        self.assertLessEqual(last_sent - sent, LATENCY_MAX_S)
        return m

    def mqtt_stop_with_missing_acks(self, loops: str, sig: int, name: str, flush_timeout: float) -> tuple:
        """Run MQTT vers le faux broker (aucun PUBACK), arrêté par un signal après au moins 70 PUBLISH reçus."""
        broker = FakeBroker()
        self.addCleanup(broker.close)
        child = Child(self, [*SYNTHETIC, "--output-mode", "mqtt", "--broker-host", "127.0.0.1",
                             "--broker-port", str(broker.port), "--runs-dir", str(self.runs), "--loops", loops,
                             "--speed", "100", "--flush-timeout", str(flush_timeout)])
        self.wait_until(lambda: broker.count() >= 10 * K, "70 PUBLISH reçus par le faux broker", child)
        sent = child.send(sig)
        return broker, child, sent


# =================================================================================================
class FirstSignalTest(SignalCase):
    def test_stop_11_sigint_stops_a_finite_run_at_the_next_tick(self):            # T-STOP-11
        self.finite_jsonl_stop(*STOP, "T-STOP-11 run fini, premier signal")

    @unittest.skipIf(WINDOWS, SIGTERM_SKIP)
    def test_stop_12_sigterm_from_another_process_stops_a_finite_run(self):       # T-STOP-12
        self.finite_jsonl_stop(signal.SIGTERM, "SIGTERM", "T-STOP-12 run fini, SIGTERM externe")


class SecondSignalTest(SignalCase):
    def test_stop_13_second_signal_during_production_forces_the_stop(self):       # T-STOP-13
        pause_at = K * 100 + 3                     # 3e message du tick 100 : ticks 0 à 99 complets
        child = Child(self, [str(pause_at), "20", *SYNTHETIC, "--output-mode", "jsonl", "--runs-dir",
                             str(self.runs), "--loops", "3", "--speed", "100"], code=SLOW_CHILD)
        child.wait_for(PAUSED)
        sig, name = STOP
        first = child.send(sig)
        received = child.wait_for(RECEIVED)
        second = child.send(sig)
        code = child.wait_exit()
        text = child.text()
        self.assertEqual(code, EXIT_INTERRUPTED, text[-3000:])
        m = self.only_manifest()
        self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_INCOMPLETE, [REASON_INTERRUPTED]))
        self.assertEqual(m["termination"], {"cause": CAUSE_INTERRUPTED, "signal": name, "error": None})
        st = m["stats"]
        self.assertEqual((st["ticks_started"], st["ticks_completed"]), (101, 100))  # tick 100 partiel
        messages = self.messages(m["run_id"])
        self.assertEqual(len(messages), pause_at)
        self.assertEqual(st["messages_published"], pause_at)
        self.assertIsNone(STOPPED.search(text))                                    # jamais d'arrêt à la frontière
        forced = FORCED.search(text)
        self.assertIsNotNone(forced, text[-3000:])
        self.assert_no_lock_and_terminated(m)
        latency = log_time(forced.group(1)) - second
        report("T-STOP-13 second signal pendant la production",
               {"signal": name, "code": code, "ticks_started": st["ticks_started"],
                "ticks_completed": st["ticks_completed"], "messages": len(messages),
                "first_delivery_s": round(log_time(received.group(1)) - first, 3),
                "forced_latency_s": round(latency, 3)})
        self.assertLessEqual(latency, LATENCY_MAX_S)


class RestartAfterStopTest(SignalCase):
    def test_stop_14_immediate_relaunch_after_a_signal(self):                     # T-STOP-14
        first = self.finite_jsonl_stop(*STOP, "T-STOP-14 run arrêté avant relance")
        first_bytes = (self.runs / f"{first['run_id']}.json").read_bytes()
        t0 = time.monotonic()
        child = Child(self, [*SYNTHETIC, "--output-mode", "jsonl", "--runs-dir", str(self.runs),
                             "--loops", "1", "--speed", "1000"])
        code = child.wait_exit()
        self.assertEqual(code, EXIT_OK, child.text()[-3000:])
        manifests = self.manifests()
        self.assertEqual(len(manifests), 2)
        second = next(m for run_id, m in manifests.items() if run_id != first["run_id"])
        self.assertNotEqual(second["run_id"], first["run_id"])
        self.assertEqual((second["status"], second["incomplete_reasons"]), (STATUS_COMPLETED, []))
        self.assertEqual(second["expected_messages_total"], K * 481)
        self.assertEqual(len(self.messages(second["run_id"])), K * 481)
        self.assertEqual(list(self.runs.glob("*.lock")), [])
        self.assertEqual((self.runs / f"{first['run_id']}.json").read_bytes(), first_bytes)  # 1er run intact
        report("T-STOP-14 relance", {"code": code, "second_status": second["status"],
                                     "relaunch_s": round(time.monotonic() - t0, 2)})


class MissingAcksTest(SignalCase):
    FLUSH_TIMEOUT = 3.0

    def check_missing_acks(self, loops: str, sig: int, name: str, expected_code: int, reasons: list[str],
                           label: str) -> None:
        broker, child, sent = self.mqtt_stop_with_missing_acks(loops, sig, name, self.FLUSH_TIMEOUT)
        code = child.wait_exit()
        text = child.text()
        self.assertEqual(code, expected_code, text[-3000:])
        m = self.only_manifest()
        self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_INCOMPLETE, reasons))
        self.assertEqual(m["termination"], {"cause": CAUSE_STOP_REQUESTED, "signal": name, "error": None})
        self.assertEqual(m["limits"]["flush_timeout_s"], self.FLUSH_TIMEOUT)
        st = m["stats"]
        self.assertGreater(st["messages_published"], 0)
        self.assertEqual((st["messages_acknowledged"], st["messages_pending"], st["messages_failed"]),
                         (0, st["messages_published"], 0))
        self.assertEqual(st["ticks_started"], st["ticks_completed"])
        self.assertEqual(st["messages_published"], K * st["ticks_completed"])
        self.assert_no_lock_and_terminated(m)
        stopped, ended = STOPPED.search(text), ENDED.search(text)
        self.assertIsNotNone(stopped, text[-3000:])
        self.assertIsNotNone(ended, text[-3000:])
        latency = log_time(stopped.group(1)) - sent
        flush_s = log_time(ended.group(1)) - log_time(stopped.group(1))
        report(label, {"signal": name, "code": code, "published": st["messages_published"],
                       "pending": st["messages_pending"], "broker_publishes": broker.count(),
                       "latency_s": round(latency, 3), "flush_wait_s": round(flush_s, 3)})
        self.assertLessEqual(latency, LATENCY_MAX_S)
        self.assertGreaterEqual(flush_s, self.FLUSH_TIMEOUT - 0.016)      # horloge Windows : 15,625 ms
        self.assertLessEqual(flush_s, self.FLUSH_TIMEOUT + 1.5)

    def test_stop_15a_infinite_loop_with_missing_acks(self):                       # T-STOP-15a
        self.check_missing_acks("infinite", *TERM, EXIT_INCOMPLETE, [REASON_UNACKNOWLEDGED],
                                "T-STOP-15a boucle infinie, accusés manquants")

    def test_stop_15b_finite_run_with_missing_acks(self):                          # T-STOP-15b
        self.check_missing_acks("3", *STOP, EXIT_INTERRUPTED, [REASON_INTERRUPTED, REASON_UNACKNOWLEDGED],
                                "T-STOP-15b run fini, accusés manquants")

    def test_stop_16_second_signal_abandons_the_ack_wait(self):                    # T-STOP-16
        flush_timeout = 10.0
        sig, name = STOP
        broker, child, first = self.mqtt_stop_with_missing_acks("infinite", sig, name, flush_timeout)
        stopped = child.wait_for(STOPPED)
        time.sleep(1.0)                    # 1 s après l'entrée dans l'attente des accusés (fenêtre de 10 s)
        second = child.send(sig)
        code = child.wait_exit()
        text = child.text()
        self.assertEqual(code, EXIT_INTERRUPTED, text[-3000:])
        m = self.only_manifest()
        self.assertEqual((m["status"], m["incomplete_reasons"]),
                         (STATUS_INCOMPLETE, [REASON_INTERRUPTED, REASON_UNACKNOWLEDGED]))
        self.assertEqual(m["termination"], {"cause": CAUSE_STOP_REQUESTED, "signal": name, "error": None})
        st = m["stats"]
        self.assertEqual((st["messages_acknowledged"], st["messages_pending"]), (0, st["messages_published"]))
        self.assert_no_lock_and_terminated(m)
        abandoned, ended = FLUSH_ABANDONED.search(text), ENDED.search(text)
        self.assertIsNotNone(abandoned, text[-3000:])
        self.assertIsNotNone(ended, text[-3000:])
        wait_s = log_time(ended.group(1)) - log_time(stopped.group(1))
        abandon_latency = log_time(abandoned.group(1)) - second
        report("T-STOP-16 second signal pendant l'attente des accusés",
               {"signal": name, "code": code, "published": st["messages_published"],
                "first_latency_s": round(log_time(stopped.group(1)) - first, 3),
                "abandon_latency_s": round(abandon_latency, 3), "ack_wait_s": round(wait_s, 3),
                "flush_timeout_s": flush_timeout})
        self.assertLessEqual(log_time(stopped.group(1)) - first, LATENCY_MAX_S)
        self.assertLessEqual(abandon_latency, LATENCY_MAX_S)
        self.assertLess(wait_s, flush_timeout - 5)                          # attente abandonnée, pas épuisée


if __name__ == "__main__":
    unittest.main()
