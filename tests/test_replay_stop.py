"""Arrêts, protection et verrou (J2.4.1-B) : erreur interne (D81, D100), protection contre l'accumulation
(D101), verrou de vivacité et manifestes orphelins (D103).

Identifiants des tests : docs/J2.4_PLAN_DE_TEST.md, § 3.2 (T-STOP-…). Aucun réseau : faux publieurs,
faux client paho, horloge simulée. T-STOP-10 lance un sous-processus local qui tient un verrou.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

import support
from test_publisher import FakeClient
from simulator.manifest import (CAUSE_BROKER_UNAVAILABLE, CAUSE_INTERNAL_ERROR, CAUSE_MAX_TICKS,
                                CAUSE_PENDING_LIMIT, REASON_BROKER_UNAVAILABLE, REASON_INTERNAL_ERROR,
                                REASON_MAX_TICKS, REASON_PENDING_LIMIT, REASON_PUBLISH_FAILURES,
                                REASON_UNACKNOWLEDGED, RUN_ACTIVE, RUN_INDETERMINATE, RUN_ORPHANED,
                                RUN_TERMINATED, STATUS_INCOMPLETE, LockError, RunLock, classify_run, lock_path,
                                manifest_path)
from simulator.publisher import FlushResult, JsonlPublisher, MqttPublisher
from simulator.reference import load_assignments, resolve
from simulator.replay import ReplayRunner

DEVICES = 53


class ProtocolPublisher:
    """Publieur d'essai qui implémente TOUT le protocole Publisher, pending() et is_connected() compris (D101).

    (support.RecordingPublisher n'en dérive pas : son attribut entier « pending », paramètre d'essai,
    masquerait la méthode du protocole. La protection étant désactivée par défaut dans ReplayRunner,
    les tests qui l'utilisent n'en ont pas besoin.)
    """

    def __init__(self):
        self.messages: list[tuple[str, bytes, int, bool]] = []
        self.flush_timeouts: list[float] = []

    def describe(self) -> dict:
        return {"type": "recording"}

    def connect(self) -> None:
        pass

    def publish(self, topic, payload, *, qos, retain) -> None:
        self.messages.append((topic, payload, qos, retain))

    def unacknowledged(self) -> int:
        return 0

    def pending(self) -> int:
        return self.unacknowledged()

    def is_connected(self) -> bool:
        return True

    def flush(self, timeout_s) -> FlushResult:
        self.flush_timeouts.append(timeout_s)
        n, waiting = len(self.messages), self.unacknowledged()
        return FlushResult(n, n - waiting, waiting, 0)

    def connection_stats(self) -> None:
        return None

    def close(self) -> None:
        pass


class NoAckPublisher(ProtocolPublisher):
    """Aucun accusé : tout message publié reste en attente."""

    def unacknowledged(self) -> int:
        return len(self.messages)


class OutagePublisher(ProtocolPublisher):
    """Déconnecté pendant les ticks [début, fin) ; à la frontière du tick k, 53 × k messages ont été
    publiés. Tout ce qui est publié est acquitté."""

    def __init__(self, outages: list[tuple[int, int | None]]):
        super().__init__()
        self.outages = outages

    def is_connected(self) -> bool:
        tick = len(self.messages) // DEVICES
        return not any(start <= tick and (end is None or tick < end) for start, end in self.outages)


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class StopAndProtectionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rec = support.recordings()
        cls.assign = resolve(cls.rec, load_assignments(support.REFERENCE_DIR))

    def run_replay(self, publisher, *, recordings=None, on_manifest=None, **kwargs):
        self.snapshots = []
        runner = ReplayRunner(recordings or self.rec, self.assign if recordings is None else
                              {p: self.assign[p] for p in recordings}, publisher, support.audited_integrity(),
                              speed=1.0, test_mode=False, clock=support.FakeClock(),
                              on_manifest=on_manifest or (lambda m: self.snapshots.append(m.to_dict())),
                              run_id_factory=lambda: support.EXAMPLE_RUN_ID, **kwargs)
        return runner.run().to_dict()

    # -- T-STOP-01 : exception pendant la production (D81) -----------------------------------------
    def test_exception_during_production_is_a_controlled_internal_error(self):
        for exc in (OSError, ValueError, AssertionError):
            with self.subTest(exc=exc.__name__):
                pub = support.RecordingPublisher(raise_at=100, exc=exc)
                with self.assertLogs("simulator.replay", level="ERROR") as logs:
                    m = self.run_replay(pub, loops=3)
                self.assertEqual(len(pub.messages), 99)
                self.assertEqual(pub.flush_timeouts, [10.0])                 # attente des accusés
                self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_INCOMPLETE, [REASON_INTERNAL_ERROR]))
                self.assertEqual(m["termination"]["cause"], CAUSE_INTERNAL_ERROR)
                self.assertTrue(m["termination"]["error"].startswith(exc.__name__))
                self.assertEqual(self.snapshots[-1]["status"], STATUS_INCOMPLETE)   # jamais « running »
                self.assertTrue(any("erreur interne" in x for x in logs.output))

    def test_runtime_invariant_violation_is_an_internal_error(self):
        # D99 : un échantillon dont sample_index ne correspond pas à sa position déclenche l'invariant.
        bad = {"Patient_1": self.rec["Patient_1"][:3],
               "Patient_2": (self.rec["Patient_2"][1], self.rec["Patient_2"][0])}
        pub = support.RecordingPublisher()
        with self.assertLogs("simulator.replay", level="ERROR"):
            m = self.run_replay(pub, recordings=bad, loops=2)
        self.assertEqual(len(pub.messages), 1)                                # MON-001 au tick 0, puis arrêt
        self.assertEqual(m["incomplete_reasons"], [REASON_INTERNAL_ERROR])
        self.assertIn("sample_index", m["termination"]["error"])

    # -- T-STOP-04 : refus de publication en série (D101) ------------------------------------------
    def test_refusals_are_counted_but_logged_sparingly(self):
        client = FakeClient(rc=15)                                            # MQTT_ERR_QUEUE_SIZE
        pub = MqttPublisher("localhost", 1883, "simulator-test", client_factory=lambda cid: client)
        pub.connect()
        with self.assertLogs("simulator.publisher", level="ERROR") as logs:
            for _ in range(1000):
                pub.publish("t", b"{}", qos=1, retain=False)
        r = pub.flush(0)
        self.assertEqual((r.published, r.failed, r.pending), (0, 1000, 0))
        self.assertEqual(len(logs.output), 1)                                 # premier refus seulement
        pub.REFUSAL_REPORT_INTERVAL_S = 0.0                                   # bilans périodiques
        with self.assertLogs("simulator.publisher", level="ERROR") as logs:
            pub.publish("t", b"{}", qos=1, retain=False)
        self.assertIn("1001 publication(s) refusée(s)", logs.output[0])

    def test_refusals_in_a_run_give_publish_failures_and_a_final_summary(self):
        client = FakeClient(rc=15)
        pub = MqttPublisher("localhost", 1883, "simulator-test", client_factory=lambda cid: client)
        pub.connect()
        with self.assertLogs("simulator", level="ERROR") as logs:
            m = self.run_replay(pub, max_ticks=2, max_pending=50_000, max_disconnected_s=300.0)
        self.assertEqual(m["incomplete_reasons"], [REASON_MAX_TICKS, REASON_PUBLISH_FAILURES])
        self.assertEqual((m["stats"]["messages_failed"], sum(m["stats"]["messages_published_per_device"].values())),
                         (106, 106))                                          # C1 : produits = publiés + refusés
        self.assertEqual(sum("refusée" in x for x in logs.output), 2)         # premier refus + bilan final

    # -- T-STOP-05 : seuil de messages non acquittés (D101) ----------------------------------------
    def test_pending_threshold_stops_between_ticks_never_completed(self):
        pub = NoAckPublisher()
        with self.assertLogs("simulator.replay", level="ERROR") as logs:
            m = self.run_replay(pub, loops=None, max_pending=500)
        self.assertEqual(len(pub.messages), 530)                              # 10 ticks : 530 ≥ 500
        st = m["stats"]
        self.assertEqual((st["ticks_started"], st["ticks_completed"]), (10, 10))   # aucun tick partiel
        self.assertEqual(st["protection"], {"max_pending_observed": 530, "max_disconnected_s_observed": 0.0})
        self.assertEqual(m["limits"], {"max_pending": 500, "max_disconnected_s": None, "flush_timeout_s": 10.0})
        self.assertEqual((m["status"], m["incomplete_reasons"]),
                         (STATUS_INCOMPLETE, [REASON_PENDING_LIMIT, REASON_UNACKNOWLEDGED]))
        self.assertEqual(m["termination"]["cause"], CAUSE_PENDING_LIMIT)
        self.assertEqual(sum("arrêt protecteur" in x for x in logs.output), 1)

    def test_single_pass_never_reaches_the_default_threshold(self):
        pub = NoAckPublisher()                                                # 25 493 < 50 000
        m = self.run_replay(pub, max_pending=50_000, max_disconnected_s=300.0)
        self.assertEqual(len(pub.messages), 25_493)
        self.assertEqual(m["incomplete_reasons"], [REASON_UNACKNOWLEDGED])
        self.assertEqual(m["stats"]["protection"]["max_pending_observed"], 25_440)   # avant le dernier tick

    # -- T-STOP-06 : déconnexion continue (D101 ; tous les runs MQTT, R4) ----------------------------
    def test_continuous_disconnection_stops_finite_and_infinite_runs(self):
        for loops in (1, None):
            with self.subTest(loops=loops):
                pub = OutagePublisher([(5, None)])
                with self.assertLogs("simulator.replay", level="ERROR"):
                    m = self.run_replay(pub, loops=loops, max_disconnected_s=30.0)
                self.assertEqual(len(pub.messages), 35 * DEVICES)           # arrêt à la frontière du tick 35
                self.assertEqual(m["stats"]["protection"]["max_disconnected_s_observed"], 30.0)
                self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_INCOMPLETE, [REASON_BROKER_UNAVAILABLE]))
                self.assertEqual(m["termination"]["cause"], CAUSE_BROKER_UNAVAILABLE)

    def test_reconnection_resets_the_disconnection_measure(self):
        pub = OutagePublisher([(5, 20), (25, 50)])                            # 15 s puis 25 s : jamais 30 s
        m = self.run_replay(pub, loops=None, max_ticks=60, max_disconnected_s=30.0)
        self.assertEqual(len(pub.messages), 60 * DEVICES)
        self.assertEqual(m["stats"]["protection"]["max_disconnected_s_observed"], 24.0)
        self.assertEqual(m["incomplete_reasons"], [REASON_MAX_TICKS])

    # -- T-STOP-09 : erreurs d'écriture du manifeste et de l'attente des accusés --------------------
    def test_checkpoint_write_failure_is_a_controlled_internal_error(self):
        calls = []

        def on_manifest(m):
            calls.append(m.to_dict())
            if len(calls) == 2:                                               # premier point de contrôle (tick 60)
                raise OSError("disque plein")

        pub = support.RecordingPublisher()
        with self.assertLogs("simulator.replay", level="ERROR"):
            m = self.run_replay(pub, loops=3, on_manifest=on_manifest)
        self.assertEqual(len(pub.messages), 60 * DEVICES)
        self.assertEqual(len(calls), 3)                                       # initiale, point de contrôle, finale
        self.assertEqual(calls[-1]["incomplete_reasons"], [REASON_INTERNAL_ERROR])
        self.assertIn("disque plein", calls[-1]["termination"]["error"])
        self.assertEqual(m["status"], STATUS_INCOMPLETE)

    def test_exception_during_ack_wait_and_final_write_failure(self):
        class FailingFlush(support.RecordingPublisher):
            def flush(self, timeout_s):
                if timeout_s > 0:
                    self.flush_timeouts.append(timeout_s)
                    raise OSError("écriture JSONL impossible")
                return super().flush(timeout_s)

        pub = FailingFlush()
        with self.assertLogs("simulator.replay", level="ERROR"):
            m = self.run_replay(pub, max_ticks=2)
        self.assertEqual(pub.flush_timeouts, [10.0, 0])                     # compteurs relus sans attente
        self.assertEqual(m["incomplete_reasons"], [REASON_INTERNAL_ERROR, REASON_MAX_TICKS])
        self.assertEqual(m["termination"]["cause"], CAUSE_MAX_TICKS)
        self.assertTrue(m["termination"]["error"].startswith("OSError"))

        writes = []

        def on_manifest(manifest):
            writes.append(manifest.status)
            if len(writes) == 2:
                raise OSError("disque plein")                                 # écriture finale impossible

        with self.assertLogs("simulator.replay", level="CRITICAL"):
            m = self.run_replay(support.RecordingPublisher(), max_ticks=2, on_manifest=on_manifest)
        self.assertEqual(m["incomplete_reasons"], [REASON_INTERNAL_ERROR, REASON_MAX_TICKS])
        self.assertEqual(m["status"], STATUS_INCOMPLETE)

    def test_infinite_loop_is_refused_for_a_jsonl_publisher(self):
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(ValueError):
            ReplayRunner(self.rec, self.assign, JsonlPublisher(Path(tmp) / "x.jsonl"), support.audited_integrity(),
                         speed=1.0, test_mode=False, loops=None)              # D79, D107 (défense en profondeur)


class PublisherProtocolTest(unittest.TestCase):
    """D101 : pending() et is_connected() du protocole Publisher."""

    def test_jsonl_publisher_is_never_pending_and_always_connected(self):
        with tempfile.TemporaryDirectory() as tmp:
            pub = JsonlPublisher(Path(tmp) / "x.jsonl")
            pub.connect()
            pub.publish("t", b"{}", qos=1, retain=False)
            self.assertEqual((pub.pending(), pub.is_connected()), (0, True))
            pub.close()

    def test_mqtt_publisher_reports_pending_and_connection(self):
        client = FakeClient()
        pub = MqttPublisher("localhost", 1883, "simulator-test", client_factory=lambda cid: client)
        self.assertFalse(pub.is_connected())
        pub.connect()
        self.assertTrue(pub.is_connected())
        for _ in range(3):
            pub.publish("t", b"{}", qos=1, retain=False)
        self.assertEqual(pub.pending(), 3)
        with self.assertLogs("simulator.publisher", level="WARNING"):
            client.drop()
            self.assertFalse(pub.is_connected())
            client.rc = 4                                                     # gardé en file pendant la coupure
            pub.publish("t", b"{}", qos=1, retain=False)
            self.assertEqual(pub.pending(), 4)
            client.rc = 0
            client.reconnect_ok()
        self.assertTrue(pub.is_connected())
        for mid in range(1, 5):
            client.ack(mid)
        self.assertEqual(pub.pending(), 0)


class RunLockTest(unittest.TestCase):
    """D103 : verrou de vivacité et classification en lecture seule."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.runs = Path(self._tmp.name) / "runs"
        self.runs.mkdir()
        self.addCleanup(self._tmp.cleanup)

    def write_manifest(self, run_id: str, status: str) -> Path:
        path = manifest_path(self.runs, run_id)
        path.write_text(json.dumps({"run_id": run_id, "status": status}), encoding="utf-8")
        return path

    def test_lock_is_exclusive_then_released_and_removed(self):
        path = lock_path(self.runs, "r1")
        first, second = RunLock(path), RunLock(path)
        first.acquire()
        self.assertTrue(path.exists() and first.held)
        with self.assertRaises(LockError):
            second.acquire()
        first.release()
        first.release()                                                       # idempotent
        self.assertFalse(path.exists())
        second.acquire()                                                      # de nouveau disponible
        second.release()

    def test_classification_in_process(self):
        self.write_manifest("done", "completed")
        self.assertEqual(classify_run(self.runs, "done"), RUN_TERMINATED)
        self.write_manifest("live", "running")
        lock = RunLock(lock_path(self.runs, "live"))
        lock.acquire()
        self.addCleanup(lock.release)
        before = lock.path.stat()
        self.assertEqual(classify_run(self.runs, "live"), RUN_ACTIVE)
        after = lock.path.stat()
        self.assertEqual((after.st_size, after.st_mtime_ns), (before.st_size, before.st_mtime_ns))
        self.write_manifest("copied", "running")                              # aucun fichier de verrou
        self.assertEqual(classify_run(self.runs, "copied"), RUN_INDETERMINATE)
        self.assertFalse(lock_path(self.runs, "copied").exists())             # lecture seule : rien n'est créé

    # -- T-STOP-10 : run tué, verrou libéré par le système d'exploitation ---------------------------
    def test_orphan_detected_after_the_holder_process_is_killed(self):
        run_id = "orphan"
        manifest = self.write_manifest(run_id, "running")
        lock = lock_path(self.runs, run_id)
        code = ("import sys, time; sys.path.insert(0, sys.argv[1]); from pathlib import Path; "
                "from simulator.manifest import RunLock; l = RunLock(Path(sys.argv[2])); l.acquire(); "
                "print('held', flush=True); time.sleep(60)")
        holder = subprocess.Popen([sys.executable, "-c", code, str(support.PROJECT_ROOT), str(lock)],
                                  stdout=subprocess.PIPE, text=True)
        self.addCleanup(holder.kill)
        self.assertEqual(holder.stdout.readline().strip(), "held")
        before = (manifest.read_bytes(), lock.stat().st_size, lock.stat().st_mtime_ns)
        self.assertEqual(classify_run(self.runs, run_id), RUN_ACTIVE)          # (a) détenteur vivant
        if os.name == "nt":                                                   # fichier verrouillé non supprimable
            with self.assertRaises(PermissionError):
                os.remove(lock)
        holder.kill()                                                         # SIGKILL / TerminateProcess
        holder.wait(10)
        holder.stdout.close()
        deadline, state = time.monotonic() + 2.0, None
        while time.monotonic() < deadline:                                    # (b) libération par le système
            state = classify_run(self.runs, run_id)
            if state == RUN_ORPHANED:
                break
            time.sleep(0.02)
        self.assertEqual(state, RUN_ORPHANED)
        self.assertEqual((manifest.read_bytes(), lock.stat().st_size, lock.stat().st_mtime_ns), before)
        self.assertEqual(json.loads(manifest.read_text(encoding="utf-8"))["status"], "running")  # rien de réécrit
        lock.unlink()
        self.assertEqual(classify_run(self.runs, run_id), RUN_INDETERMINATE)  # (c) verrou absent


if __name__ == "__main__":
    unittest.main()
