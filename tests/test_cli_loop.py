"""Replay Loop par la ligne de commande (J2.4.1-B), sans réseau : options --loops, --max-ticks,
--max-pending, --max-disconnected (D107), refus de la boucle infinie en JSONL (D79), arrêts par signal
(D102), arrêts protecteurs (D101) et verrou de run (D103).

Identifiants des tests : docs/J2.4_PLAN_DE_TEST.md, § 3.1, § 3.2 et § 4 (C-01). Les signaux sont de
vrais signaux, envoyés au processus de test par signal.raise_signal dans le fil principal ; ils ne
sont envoyés que si le gestionnaire D102 est installé (sinon le test échoue sans les envoyer).
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import signal
import tempfile
import threading
import unittest
from collections import Counter, defaultdict
from pathlib import Path
from unittest import mock

import support
from test_cli import read_run
from test_publisher import FakeClient
from simulator.cli import EXIT_INCOMPLETE, EXIT_INTERRUPTED, EXIT_INVALID, EXIT_OK, main
from simulator.manifest import (CAUSE_INTERNAL_ERROR, CAUSE_INTERRUPTED, CAUSE_MAX_TICKS, CAUSE_PLAN_COMPLETED,
                                CAUSE_STOP_REQUESTED, REASON_BROKER_UNAVAILABLE, REASON_INTERNAL_ERROR,
                                REASON_INTERRUPTED, REASON_MAX_TICKS, REASON_PENDING_LIMIT, REASON_UNACKNOWLEDGED,
                                RUN_ACTIVE, STATUS_RUNNING, classify_run)
from simulator.publisher import JsonlPublisher

DEVICES = 53


def raise_handled(sig: int) -> None:
    """Envoie sig au processus seulement si un gestionnaire Python (D102) est installé."""
    handler = signal.getsignal(sig)
    if not callable(handler) or handler is signal.default_int_handler:
        raise AssertionError(f"aucun gestionnaire d'arrêt installé pour {signal.Signals(sig).name} : signal non envoyé")
    signal.raise_signal(sig)


class ProbeJsonl(JsonlPublisher):
    """JsonlPublisher réel, avec des actions déclenchées au n-ième message ou pendant l'attente des accusés."""

    def __init__(self, path, *, at: dict | None = None, flush_signal: int | None = None, on_count=None,
                 error_at: int | None = None):
        super().__init__(path)
        self.at, self.flush_signal, self.on_count, self.error_at = at or {}, flush_signal, on_count, error_at
        self.count = 0
        self.flush_timeouts: list[float] = []

    def publish(self, topic, payload, *, qos, retain):
        super().publish(topic, payload, qos=qos, retain=retain)
        self.count += 1
        if self.count == self.error_at:
            raise OSError("disque plein (simulé)")
        if self.on_count:
            self.on_count(self.count)
        for sig in self.at.get(self.count, ()):
            raise_handled(sig)

    def flush(self, timeout_s):
        self.flush_timeouts.append(timeout_s)
        if timeout_s > 0 and self.flush_signal is not None:
            raise_handled(self.flush_signal)
        return super().flush(timeout_s)


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class CliLoopTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.runs = Path(self._tmp.name) / "runs"
        self.addCleanup(self._tmp.cleanup)

    def cli(self, *args: str) -> int:
        return main(["--runs-dir", str(self.runs), "--log-level", "ERROR", *args])

    def cli_with(self, publisher_factory, *args: str) -> int:
        with mock.patch("simulator.cli.JsonlPublisher", side_effect=publisher_factory):
            return self.cli(*args)

    def cli_mqtt(self, client, *args: str) -> int:
        with mock.patch("simulator.publisher._default_client_factory", lambda cid: client):
            return self.cli("--output-mode", "mqtt", *args)

    def manifest(self) -> dict:
        manifests = list(self.runs.glob("*.json"))
        self.assertEqual(len(manifests), 1, manifests)
        return json.loads(manifests[0].read_text(encoding="utf-8"))

    def assert_nothing_left(self):
        self.assertFalse(self.runs.exists() and any(self.runs.iterdir()))

    def assert_no_lock(self):
        self.assertEqual(list(self.runs.glob("*.lock")), [])

    # -- C-01 : deux passages en JSONL --------------------------------------------------------------
    def test_two_passes_jsonl_end_to_end(self):
        self.assertEqual(self.cli("--loops", "2", "--speed", "1000"), EXIT_OK)
        manifest, lines = read_run(self.runs)
        self.assertEqual(len(lines), 50_986)
        msgs = [env["payload"] for env in lines]
        seqs, ticks = defaultdict(list), Counter()
        for x in msgs:
            seqs[x["device_id"]].append(x["sequence"])
            ticks[x["simulation"]["tick"]] += 1
        self.assertTrue(all(s == list(range(962)) for s in seqs.values()))
        self.assertEqual((sorted(ticks), set(ticks.values())), (list(range(962)), {53}))
        validator = support.schema_validator()   # frontière des passages, puis un message sur 101 (tous : T-LOOP-02)
        sample = [x for x in msgs if x["simulation"]["tick"] in (480, 481, 961)] + msgs[::101]
        self.assertEqual(sum(1 for x in sample for _ in validator.iter_errors(x)), 0)
        self.assertEqual((manifest["status"], manifest["incomplete_reasons"]), ("completed", []))
        self.assertEqual(manifest["plan"], {"loops_requested": 2, "ticks_per_loop": 481, "ticks_planned": 962,
                                            "max_ticks": None, "loops_completed": 2})
        self.assertEqual(manifest["termination"]["cause"], CAUSE_PLAN_COMPLETED)
        self.assertEqual(manifest["expected_messages_total"], 50_986)
        self.assertEqual(manifest["simulator_version"], "0.10.0")  # J2.5.2-D (0.9.0 en J2.5.2-B, 0.8.0 en J2.5.2-A, 0.7.0 en J2.4.4-D, 0.6.0 en J2.4.3, 0.5.0 en J2.4.2, 0.4.0 en J2.4.1-B)
        self.assertIsNone(manifest["limits"])                              # JSONL : protection sans objet
        self.assertEqual(manifest["liveness"]["lock_file"], f"{manifest['run_id']}.lock")
        self.assert_no_lock()

    def test_loops_and_max_ticks_interaction(self):
        self.assertEqual(self.cli("--loops", "3", "--max-ticks", "485", "--speed", "1000"), EXIT_OK)
        manifest, lines = read_run(self.runs)
        self.assertEqual(len(lines), 485 * DEVICES)
        self.assertEqual(manifest["incomplete_reasons"], [REASON_MAX_TICKS])
        self.assertEqual(set(manifest["expected_messages_per_device"].values()), {1443})   # le plan
        self.assertEqual((manifest["plan"]["loops_completed"], manifest["stats"]["ticks_planned"]), (1, 485))
        self.assertEqual(manifest["termination"]["cause"], CAUSE_MAX_TICKS)

    # -- T-LOOP-13 : boucle infinie refusée en JSONL, même avec --max-ticks (D79, D107) -----------
    def test_infinite_loop_refused_in_jsonl(self):
        for extra in ((), ("--max-ticks", "10")):
            with self.subTest(extra=extra):
                self.assertEqual(self.cli("--loops", "infinite", "--speed", "1000", *extra), EXIT_INVALID)
                self.assert_nothing_left()

    # -- T-LOOP-14 : validation des options (D107) -------------------------------------------------
    def test_invalid_options_are_refused_before_publication(self):
        for args in (("--loops", "0"), ("--loops", "-1"), ("--max-pending", "99"), ("--max-pending", "64001"),
                     ("--max-disconnected", "0"), ("--max-disconnected", "-1"), ("--max-disconnected", "nan"),
                     ("--max-disconnected", "inf")):
            with self.subTest(args=args):
                self.assertEqual(self.cli(*args, "--speed", "1000"), EXIT_INVALID)
                self.assert_nothing_left()
        for args in (("--loops", "1.5"), ("--loops", "abc"), ("--loops", "Infinite"), ("--loops", ""),
                     ("--max-pending", "abc"), ("--max-disconnected", "abc")):
            with self.subTest(args=args), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as cm:                    # rejet par l'analyseur d'arguments
                    self.cli(*args)
                self.assertEqual(cm.exception.code, EXIT_INVALID)
                self.assert_nothing_left()
        for value in ("100", "64000"):                                       # bornes acceptées
            with self.subTest(max_pending=value):
                self.assertEqual(self.cli("--max-pending", value, "--max-ticks", "1", "--speed", "1000"), EXIT_OK)

    def test_help_describes_the_loop_options_and_contract(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as cm:
            main(["--help"])
        self.assertEqual(cm.exception.code, 0)
        text = " ".join(out.getvalue().split())                            # argparse replie les lignes
        for needle in ("contrat JSON 2.0.0", "--loops", "infinite", "--max-ticks", "--max-pending", "--max-disconnected"):
            self.assertIn(needle, text)
        self.assertNotIn("V1", text)

    # -- Boucle infinie autorisée en MQTT (faux client paho) ; protection par la CLI (D101) --------
    def test_infinite_loop_allowed_in_mqtt(self):
        client = FakeClient(early_ack=True)
        code = self.cli_mqtt(client, "--loops", "infinite", "--max-ticks", "3", "--speed", "1000",
                             "--max-pending", "100", "--max-disconnected", "5")
        self.assertEqual(code, EXIT_OK)
        m = self.manifest()
        self.assertEqual((m["incomplete_reasons"], m["termination"]["cause"]), ([REASON_MAX_TICKS], CAUSE_MAX_TICKS))
        self.assertIsNone(m["plan"]["loops_requested"])
        self.assertEqual(set(m["expected_messages_per_device"].values()), {3})          # produits (D100)
        self.assertEqual(m["limits"], {"max_pending": 100, "max_disconnected_s": 5.0, "flush_timeout_s": 10.0})
        self.assertEqual(set(m["stats"]["protection"]), {"max_pending_observed", "max_disconnected_s_observed"})
        self.assert_no_lock()

    def test_pending_threshold_stop_through_the_cli(self):
        client = FakeClient()                                                # aucun accusé
        with self.assertLogs("simulator", level="ERROR"):
            code = self.cli_mqtt(client, "--loops", "infinite", "--max-pending", "100", "--speed", "1000",
                                 "--flush-timeout", "0.1")
        self.assertEqual(code, EXIT_INCOMPLETE)
        m = self.manifest()
        self.assertEqual(m["incomplete_reasons"], [REASON_PENDING_LIMIT, REASON_UNACKNOWLEDGED])
        self.assertEqual(len(client.published), 106)                         # arrêt à la frontière du tick 2
        self.assertNotEqual(m["status"], "completed")

    def test_disconnection_stop_through_the_cli(self):
        class DroppingClient(FakeClient):                                    # coupure définitive au tick 1
            def publish(self, topic, payload, qos, retain):
                if len(self.published) == DEVICES:
                    self.drop()
                    self.rc, self.early_ack = 4, False                   # gardés en file, sans accusé
                return super().publish(topic, payload, qos, retain)

        client = DroppingClient(early_ack=True)
        with self.assertLogs("simulator", level="WARNING") as logs:
            code = self.cli_mqtt(client, "--loops", "infinite", "--max-disconnected", "0.05", "--speed", "1000",
                                 "--flush-timeout", "0.1")
        self.assertEqual(code, EXIT_INCOMPLETE)
        m = self.manifest()
        self.assertEqual(m["incomplete_reasons"], [REASON_BROKER_UNAVAILABLE, REASON_UNACKNOWLEDGED])
        self.assertGreaterEqual(m["stats"]["protection"]["max_disconnected_s_observed"], 0.05)
        self.assertTrue(any("arrêt protecteur" in x for x in logs.output))

    # -- T-STOP-03, T-STOP-08 : signaux réels dans le fil principal (D102) --------------------------
    def signal_run(self, probe_kwargs: dict, *args: str):
        self.assertIs(threading.current_thread(), threading.main_thread())
        before = {name: signal.getsignal(getattr(signal, name)) for name in ("SIGINT", "SIGTERM", "SIGBREAK")
                  if hasattr(signal, name)}
        probes = []

        def factory(path):
            probes.append(ProbeJsonl(path, **probe_kwargs))
            return probes[0]

        with self.assertLogs("simulator", level="WARNING"):
            code = self.cli_with(factory, "--loops", "3", "--speed", "1000", *args)
        after = {name: signal.getsignal(getattr(signal, name)) for name in before}
        self.assertEqual(after, before)                                      # gestionnaires restaurés
        manifest, lines = read_run(self.runs)
        return code, manifest, lines, probes[0]

    def test_each_stop_signal_stops_at_the_next_tick(self):
        names = ["SIGINT", "SIGTERM"] + (["SIGBREAK"] if hasattr(signal, "SIGBREAK") else [])
        for name in names:
            with self.subTest(signal=name):
                self.runs = Path(self._tmp.name) / f"runs_{name}"
                code, m, lines, _ = self.signal_run({"at": {1000: [getattr(signal, name)]}})
                self.assertEqual(code, EXIT_INTERRUPTED)
                self.assertEqual(len(lines), 19 * DEVICES)                   # 1 007 : le tick 18 est terminé
                self.assertEqual((m["stats"]["ticks_started"], m["stats"]["ticks_completed"]), (19, 19))
                self.assertEqual(m["incomplete_reasons"], [REASON_INTERRUPTED])
                self.assertEqual(m["termination"], {"cause": CAUSE_STOP_REQUESTED, "signal": name, "error": None})
                self.assert_no_lock()

    def test_second_signal_forces_the_stop(self):
        self.runs = Path(self._tmp.name) / "runs_production"
        code, m, lines, _ = self.signal_run({"at": {1000: [signal.SIGINT, signal.SIGINT]}})
        self.assertEqual(code, EXIT_INTERRUPTED)
        self.assertEqual(len(lines), 1000)                                   # arrêt forcé : tick 18 partiel
        self.assertEqual((m["stats"]["ticks_started"], m["stats"]["ticks_completed"]), (19, 18))
        self.assertEqual(m["termination"], {"cause": CAUSE_INTERRUPTED, "signal": "SIGINT", "error": None})
        self.runs = Path(self._tmp.name) / "runs_flush"
        code, m, lines, probe = self.signal_run({"at": {1000: [signal.SIGINT]}, "flush_signal": signal.SIGINT})
        self.assertEqual(code, EXIT_INTERRUPTED)
        self.assertEqual(probe.flush_timeouts, [10.0, 0])                    # attente abandonnée : flush(0)
        self.assertEqual(len(lines), 19 * DEVICES)
        self.assertEqual(m["incomplete_reasons"], [REASON_INTERRUPTED])

    # -- T-STOP-07 : verrou pendant le run (D103) ; T-STOP-01 par la CLI -----------------------------
    def test_lock_is_held_during_the_run_and_removed_after(self):
        seen = {}

        def inspect(count):
            if count != 100:
                return
            (manifest_file,) = self.runs.glob("*.json")
            run_id = manifest_file.stem
            lock = self.runs / f"{run_id}.lock"
            before = lock.stat()
            seen.update(exists=lock.exists(), state=classify_run(self.runs, run_id),
                        status=json.loads(manifest_file.read_text(encoding="utf-8"))["status"])
            after = lock.stat()
            seen["unchanged"] = (before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns)

        self.assertEqual(self.cli_with(lambda path: ProbeJsonl(path, on_count=inspect), "--max-ticks", "5",
                                       "--speed", "1000"), EXIT_OK)
        self.assertEqual(seen, {"exists": True, "state": RUN_ACTIVE, "status": STATUS_RUNNING, "unchanged": True})
        m = self.manifest()
        self.assert_no_lock()
        self.assertEqual(m["liveness"]["lock_file"], f"{m['run_id']}.lock")
        self.assertEqual(m["liveness"]["pid"], os.getpid())
        self.assertGreaterEqual(m["updated_at"], m["ended_at"])

    def test_connection_failure_creates_no_lock_and_no_manifest(self):
        with self.assertLogs("simulator", level="ERROR"):
            code = self.cli_mqtt(FakeClient(send_connack=False), "--max-ticks", "1", "--speed", "1000",
                                 "--connect-timeout", "0.2")
        self.assertEqual(code, EXIT_INVALID)
        self.assertFalse(self.runs.exists() and (any(self.runs.glob("*.lock")) or any(self.runs.glob("*.json"))))

    def test_internal_error_through_the_cli(self):
        with self.assertLogs("simulator", level="ERROR"):
            code = self.cli_with(lambda path: ProbeJsonl(path, error_at=100), "--loops", "2", "--speed", "1000")
        self.assertEqual(code, EXIT_INCOMPLETE)
        m = self.manifest()
        self.assertEqual((m["status"], m["incomplete_reasons"]), ("incomplete", [REASON_INTERNAL_ERROR]))
        self.assertEqual(m["termination"]["cause"], CAUSE_INTERNAL_ERROR)
        self.assert_no_lock()


if __name__ == "__main__":
    unittest.main()
