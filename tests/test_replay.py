"""Orchestration du rejeu avec horloge et publieur factices (aucun réseau, aucune attente réelle)."""
from __future__ import annotations

import json
import unittest
from collections import Counter, defaultdict
from datetime import timedelta

import support
from simulator.contract import parse_utc_ms, truncate_to_ms
from simulator.manifest import (REASON_INTERRUPTED, REASON_MAX_TICKS, REASON_PUBLISH_FAILURES,
                                REASON_UNACKNOWLEDGED, STATUS_COMPLETED, STATUS_INCOMPLETE, STATUS_RUNNING)
from simulator.reference import load_assignments, resolve
from simulator.replay import ReplayRunner


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class ReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rec = support.recordings()
        cls.assign = resolve(cls.rec, load_assignments(support.REFERENCE_DIR))

    def make(self, publisher=None, *, speed=1.0, clock=None, **kwargs):
        self.snapshots = []
        publisher = publisher or support.RecordingPublisher()
        clock = clock or support.FakeClock()
        runner = ReplayRunner(self.rec, self.assign, publisher, support.audited_integrity(), speed=speed,
                              test_mode=speed != 1.0, clock=clock,
                              on_manifest=lambda m: self.snapshots.append(m.to_dict()), **kwargs)
        return runner, publisher, clock

    # -- Run complet à vitesse normale ----------------------------------------------------
    def test_full_run_speed_1(self):
        runner, pub, clock = self.make(flush_timeout_s=7.5)
        manifest = runner.run()
        validator = support.schema_validator()

        self.assertEqual(len(pub.messages), 25_493)
        per_topic = Counter(t for t, *_ in pub.messages)
        self.assertEqual(len(per_topic), 53)
        self.assertEqual(set(per_topic.values()), {481})
        self.assertTrue(all(q == 1 and r is False for _, _, q, r in pub.messages))   # D31

        replay_start = truncate_to_ms(clock.start)
        seqs, by_tick = defaultdict(list), defaultdict(set)
        for topic, payload, _, _ in pub.messages:
            msg = json.loads(payload)
            self.assertEqual(list(validator.iter_errors(msg)), [])
            self.assertTrue(topic.startswith("smart-hospital/v2/devices/"))                 # D92
            self.assertEqual(topic, f"smart-hospital/v2/devices/{msg['device_id']}/vitals")
            self.assertEqual(self.assign[msg["patient_id"]].device_id, msg["device_id"])
            self.assertEqual(msg["sequence"], msg["source"]["sample_index"])          # D49
            self.assertEqual(msg["simulation"]["tick"], msg["sequence"])              # D91 : passage unique
            self.assertEqual(parse_utc_ms(msg["event_time"]),
                             replay_start + timedelta(seconds=msg["sequence"]))     # D46
            self.assertEqual(parse_utc_ms(msg["event_time"]),
                             replay_start + timedelta(seconds=msg["simulation"]["tick"]))  # D77, D91
            self.assertEqual(msg["simulation"]["speed"], 1.0)                         # D90 : ex-replay.speed
            seqs[msg["device_id"]].append(msg["sequence"])
            by_tick[msg["sequence"]].add(msg["event_time"])
        self.assertTrue(all(s == list(range(481)) for s in seqs.values()))           # D48
        self.assertTrue(all(len(v) == 1 for v in by_tick.values()))                  # démarrage simultané
        self.assertEqual(len({json.loads(p)["run_id"] for _, p, *_ in pub.messages}), 1)

        # Échéances absolues : 480 attentes de 1 s (le top 0 part immédiatement).
        self.assertEqual(clock.sleeps, [1.0] * 480)
        self.assertEqual(pub.flush_timeouts, [7.5])

        self.assertEqual(manifest.status, STATUS_COMPLETED)
        self.assertEqual([s["status"] for s in self.snapshots], [STATUS_RUNNING, STATUS_COMPLETED])
        final = self.snapshots[-1]
        self.assertEqual(final["expected_messages_total"], 25_493)
        self.assertEqual(set(final["expected_messages_per_device"].values()), {481})
        self.assertEqual(final["stats"]["messages_published"], 25_493)
        self.assertEqual(final["stats"]["messages_acknowledged"], 25_493)
        self.assertEqual(final["stats"]["ticks_completed"], 481)
        self.assertEqual(final["isolation"], {"test_mode": False, "topic_root": "smart-hospital"})
        self.assertEqual(final["source"]["sha256_mismatch_accepted"], False)
        self.assertEqual(final["replay_start"], f"{replay_start:%Y-%m-%dT%H:%M:%S}.123Z")
        self.assertEqual(final["stats"]["sent_minus_event_ms"],                     # horloges sans dérive
                         {"min": 0, "max": 0, "negative_count": 0, "warning_threshold_ms": 250.0,
                          "beyond_warning_count": 0})

    # -- Écart sent_time - event_time (D71) : mesuré, signalé, sans effet sur le rejeu -------
    def test_negative_skew_is_measured_and_warned_without_stopping(self):
        clock = support.DriftingClock(rate=0.999)   # au top k : sent_time = event_time - k ms
        runner, pub, _ = self.make(clock=clock, max_ticks=300)
        with self.assertLogs("simulator.replay", level="WARNING") as logs:
            manifest = runner.run()
        self.assertEqual(len(pub.messages), 300 * 53)                                # rejeu non interrompu
        self.assertEqual(manifest.incomplete_reasons, [REASON_MAX_TICKS])
        self.assertEqual(clock.sleeps, [1.0] * 299)                                 # cadence inchangée
        skew = manifest.to_dict()["stats"]["sent_minus_event_ms"]
        self.assertEqual(skew, {"min": -299, "max": 0, "negative_count": 299 * 53,
                                "warning_threshold_ms": 250.0, "beyond_warning_count": 49 * 53})
        skew_warnings = [m for m in logs.output if "event_time" in m]
        self.assertEqual(len(skew_warnings), 2)                  # premier dépassement + bilan de fin
        self.assertIn("251 ms", skew_warnings[0])
        last = json.loads(pub.messages[-1][1])                   # cohérent avec les messages publiés
        self.assertEqual(parse_utc_ms(last["event_time"]) - parse_utc_ms(last["sent_time"]),
                         timedelta(milliseconds=299))
        self.assertEqual(parse_utc_ms(last["event_time"]), clock.start + timedelta(seconds=299))  # D46 intact

    def test_skew_stats_without_any_message(self):
        runner, pub, _ = self.make(support.RecordingPublisher(raise_at=1))
        skew = runner.run().to_dict()["stats"]["sent_minus_event_ms"]
        self.assertEqual(len(pub.messages), 0)
        self.assertEqual((skew["min"], skew["max"], skew["negative_count"]), (None, None, 0))

    def test_skew_warning_threshold_is_configurable(self):
        runner, _, _ = self.make(clock=support.DriftingClock(rate=0.999), max_ticks=120, skew_warning_ms=100)
        with self.assertLogs("simulator.replay", level="WARNING"):
            manifest = runner.run()
        skew = manifest.stats.sent_minus_event
        self.assertEqual((skew.warning_threshold_ms, skew.beyond_warning_count), (100.0, 19 * 53))
        runner, _, _ = self.make(clock=support.DriftingClock(rate=0.999), max_ticks=120, skew_warning_ms=1000)
        self.assertEqual(runner.run().stats.sent_minus_event.beyond_warning_count, 0)
        for bad in (0, -5, float("nan")):
            with self.assertRaises(ValueError):
                self.make(skew_warning_ms=bad)

    # -- Isolation D69 ---------------------------------------------------------------------
    def test_accelerated_run_is_isolated_and_keeps_1s_spacing(self):
        runner, pub, clock = self.make(speed=10.0, max_ticks=3)
        manifest = runner.run()
        self.assertEqual(len(pub.messages), 159)
        self.assertTrue(all(t.startswith("smart-hospital-test/v2/devices/") for t, *_ in pub.messages))  # D92
        self.assertFalse(any(t.startswith("smart-hospital/") for t, *_ in pub.messages))
        self.assertEqual([round(s, 9) for s in clock.sleeps], [0.1, 0.1])  # échéances t0 + k / speed
        times = sorted({parse_utc_ms(json.loads(p)["event_time"]) for _, p, *_ in pub.messages})
        self.assertEqual([b - a for a, b in zip(times, times[1:])], [timedelta(seconds=1)] * 2)
        self.assertTrue(all(json.loads(p)["simulation"]["speed"] == 10.0 for _, p, *_ in pub.messages))  # D90
        ticks = [json.loads(p)["simulation"]["tick"] for _, p, *_ in pub.messages]
        self.assertEqual(sorted(set(ticks)), [0, 1, 2])          # un tick = une seconde simulée, à toute vitesse
        self.assertEqual(manifest.to_dict()["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})

    def test_isolation_cannot_be_bypassed(self):
        for speed, test_mode in [(2.0, False), (1.0, True), (0.5, False)]:
            with self.assertRaises(ValueError):
                ReplayRunner(self.rec, self.assign, support.RecordingPublisher(), support.audited_integrity(),
                             speed=speed, test_mode=test_mode, clock=support.FakeClock())

    # -- Retards : aucun échantillon sauté --------------------------------------------------
    def test_late_ticks_never_skip_samples(self):
        clock = support.FakeClock()

        class SlowPublisher(support.RecordingPublisher):
            def publish(self, topic, payload, *, qos, retain):
                super().publish(topic, payload, qos=qos, retain=retain)
                clock.t += 0.03  # 53 x 30 ms = 1,59 s par top : plus lent que 1 Hz

        runner, pub, _ = self.make(SlowPublisher(), clock=clock, max_ticks=20)
        manifest = runner.run()
        self.assertEqual(len(pub.messages), 20 * 53)
        self.assertGreater(manifest.stats.max_tick_lag_ms, 500)
        skew = manifest.stats.sent_minus_event                  # envoi en retard : écart positif
        self.assertGreater(skew.max_ms, 500)
        self.assertEqual(skew.negative_count, 0)
        seqs = defaultdict(list)
        for _, p, *_ in pub.messages:
            m = json.loads(p)
            seqs[m["device_id"]].append(m["sequence"])
        self.assertTrue(all(s == list(range(20)) for s in seqs.values()))

    # -- Arrêts (D68) ------------------------------------------------------------------------
    def test_ctrl_c_mid_tick(self):
        runner, pub, _ = self.make(support.RecordingPublisher(raise_at=100), flush_timeout_s=3.0)
        manifest = runner.run()
        self.assertEqual(len(pub.messages), 99)
        self.assertEqual(pub.flush_timeouts, [3.0])                   # attente des accusés
        self.assertEqual(manifest.status, STATUS_INCOMPLETE)
        self.assertEqual(manifest.incomplete_reasons, [REASON_INTERRUPTED])
        self.assertEqual(manifest.stats.ticks_completed, 1)
        self.assertEqual(sum(manifest.stats.messages_published_per_device.values()), 99)
        self.assertEqual(self.snapshots[-1]["status"], STATUS_INCOMPLETE)

    def test_stop_request_between_ticks(self):
        holder = {}

        class StoppingPublisher(support.RecordingPublisher):
            def publish(self, topic, payload, *, qos, retain):
                super().publish(topic, payload, qos=qos, retain=retain)
                if len(self.messages) == 3 * 53:
                    holder["runner"].request_stop()

        runner, pub, _ = self.make(StoppingPublisher())
        holder["runner"] = runner
        manifest = runner.run()
        self.assertEqual(len(pub.messages), 159)
        self.assertEqual(manifest.incomplete_reasons, [REASON_INTERRUPTED])

    def test_ctrl_c_during_flush(self):
        class FlushInterrupted(support.RecordingPublisher):
            def flush(self, timeout_s):
                if not self.flush_timeouts:
                    self.flush_timeouts.append(timeout_s)
                    raise KeyboardInterrupt
                return super().flush(timeout_s)

        runner, pub, _ = self.make(FlushInterrupted(), max_ticks=1)
        manifest = runner.run()
        self.assertEqual(pub.flush_timeouts, [10.0, 0])
        self.assertIn(REASON_INTERRUPTED, manifest.incomplete_reasons)

    def test_incomplete_reasons(self):
        runner, *_ = self.make(max_ticks=5)
        m = runner.run()
        self.assertEqual((m.status, m.incomplete_reasons, m.stats.messages_published), (STATUS_INCOMPLETE,
                                                                                         [REASON_MAX_TICKS], 265))
        runner, *_ = self.make(support.RecordingPublisher(pending=4, failed=2))
        m = runner.run()
        self.assertEqual(m.incomplete_reasons, [REASON_UNACKNOWLEDGED, REASON_PUBLISH_FAILURES])
        self.assertEqual((m.stats.messages_pending, m.stats.messages_failed), (4, 2))

    # -- Identifiants entre runs ----------------------------------------------------------------
    def test_mqtt_connection_stats_recorded_in_manifest(self):
        stats = {"disconnections": 1, "reconnections": 1, "failed_reconnect_attempts": 3}
        runner, _, _ = self.make(support.RecordingPublisher(mqtt_stats=stats), max_ticks=2)
        with self.assertLogs("simulator.replay", level="WARNING") as logs:
            final = runner.run().to_dict()
        self.assertEqual(final["stats"]["mqtt"], stats)
        self.assertEqual(self.snapshots[0]["stats"]["mqtt"], stats)   # manifeste « running »
        self.assertTrue(any("1 déconnexion(s), 1 reconnexion(s)" in m for m in logs.output))
        runner, _, _ = self.make(max_ticks=1)                          # publieur sans réseau
        self.assertIsNone(runner.run().to_dict()["stats"]["mqtt"])

    def test_two_runs_have_disjoint_ids(self):
        ids = []
        for _ in range(2):
            runner, pub, _ = self.make(max_ticks=2)
            runner.run()
            msgs = [json.loads(p) for _, p, *_ in pub.messages]
            ids.append(({m["run_id"] for m in msgs}, {m["message_id"] for m in msgs}))
        self.assertNotEqual(ids[0][0], ids[1][0])
        self.assertEqual(ids[0][1] & ids[1][1], set())
        self.assertEqual(len(ids[0][1]), 106)


if __name__ == "__main__":
    unittest.main()
