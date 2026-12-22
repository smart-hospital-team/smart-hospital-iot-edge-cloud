"""Replay Loop (J2.4.1-B) au niveau de l'ordonnanceur : plan de run, tick global, sequence, longueurs
inégales, points de contrôle, manifeste et dérive (D97 à D105).

Identifiants des tests : docs/J2.4_PLAN_DE_TEST.md, § 3.1 (T-LOOP-01 à T-LOOP-19). Horloge simulée
et publieur d'enregistrement : aucun réseau, aucune attente réelle.
"""
from __future__ import annotations

import json
import unittest
import uuid
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path

import support
import test_regression_reference as nr
from test_publisher import FakeClient
from simulator.contract import NAMESPACE_MESSAGE_ID, event_time, message_id, parse_utc_ms, truncate_to_ms
from simulator.manifest import (CAUSE_MAX_TICKS, CAUSE_PLAN_COMPLETED, CAUSE_STOP_REQUESTED, REASON_INTERRUPTED,
                                REASON_MAX_TICKS, REASON_UNACKNOWLEDGED, STATUS_COMPLETED, STATUS_INCOMPLETE,
                                STATUS_RUNNING)
from simulator.publisher import MqttPublisher
from simulator.reference import load_assignments, resolve
from simulator.replay import ReplayRunner

RUN_ID = support.EXAMPLE_RUN_ID
DEVICES, L = 53, 481
REF_V1 = json.loads(nr.REFERENCE_FILE.read_text(encoding="utf-8"))["fingerprints"]
REF_V2 = json.loads(nr.REFERENCE_V2_FILE.read_text(encoding="utf-8"))["fingerprints"]

# Clés du manifeste avant J2.4.1-B (version 0.3.0) : elles doivent rester présentes, avec la même forme (D100).
LEGACY_KEYS = {"run_id": str, "mode": str, "status": str, "incomplete_reasons": list, "schema_version": str,
               "simulator_version": str, "replay_start": str, "speed": float, "isolation": dict, "source": dict,
               "expected_messages_total": int, "expected_messages_per_device": dict, "publisher": dict,
               "started_at": str, "ended_at": str, "stats": dict}
LEGACY_STATS_KEYS = {"ticks_planned": int, "ticks_started": int, "ticks_completed": int, "messages_published": int,
                     "messages_acknowledged": int, "messages_pending": int, "messages_failed": int,
                     "max_tick_lag_ms": float, "sent_minus_event_ms": dict, "mqtt": type(None),
                     "messages_published_per_device": dict}


class StoppingPublisher(support.RecordingPublisher):
    """Publieur d'enregistrement « MQTT » qui demande l'arrêt après stop_after messages."""

    def __init__(self, stop_after: int, **kwargs):
        super().__init__(**kwargs)
        self.stop_after, self.runner = stop_after, None

    def publish(self, topic, payload, *, qos, retain):
        super().publish(topic, payload, qos=qos, retain=retain)
        if len(self.messages) == self.stop_after:
            self.runner.request_stop()


class OutageClient(FakeClient):
    """Faux client paho : coupure au message drop_at, reconnexion au message reconnect_at.

    Pendant la coupure, les messages sont gardés en file (rc = NO_CONN). À la reconnexion, ils sont
    renvoyés tels quels (comme paho) puis acquittés ; les messages connectés sont acquittés aussitôt.
    """

    def __init__(self, drop_at: int, reconnect_at: int):
        super().__init__(early_ack=True)
        self.drop_at, self.reconnect_at = drop_at, reconnect_at
        self.queued: list[int] = []
        self.resent: list[tuple[str, bytes]] = []

    def publish(self, topic, payload, qos, retain):
        n = len(self.published)
        if n == self.drop_at:
            self.drop()
            self.rc, self.early_ack = 4, False
        elif n == self.reconnect_at:
            self.rc, self.early_ack = 0, True
            self.reconnect_ok()
            by_mid = {mid: (t, p) for t, p, _, _, mid in self.published}
            for mid in self.queued:
                self.resent.append(by_mid[mid])      # mêmes octets : sérialisation unique (D47)
                self.ack(mid)
            self.queued.clear()
        info = super().publish(topic, payload, qos, retain)
        if self.rc == 4:
            self.queued.append(info.mid)
        return info


def parse(pub) -> list[dict]:
    return [json.loads(p) for _, p, *_ in pub.messages]


def check_invariants(test: unittest.TestCase, m: dict, msgs: list[dict] | None = None) -> None:
    """Invariants des compteurs C1 à C8 (rapport de cadrage J2.4.1-B, § 11.4 ; D100)."""
    st, plan = m["stats"], m["plan"]
    per_device = st["messages_published_per_device"]
    test.assertEqual(sum(per_device.values()), st["messages_published"] + st["messages_failed"])       # C1
    test.assertEqual(st["messages_acknowledged"] + st["messages_pending"], st["messages_published"])  # C2
    if msgs is not None:                                                                                # C3
        last = defaultdict(lambda: -1)
        for x in msgs:
            last[x["device_id"]] = max(last[x["device_id"]], x["sequence"])
        test.assertEqual({d: n for d, n in per_device.items() if n}, {d: s + 1 for d, s in last.items()})
    test.assertLessEqual(st["ticks_completed"], st["ticks_started"])                                   # C4
    test.assertLessEqual(st["ticks_started"], st["ticks_completed"] + 1)
    test.assertEqual(plan["loops_completed"], st["ticks_completed"] // plan["ticks_per_loop"])         # C5
    if plan["loops_requested"] is not None and m["termination"]["cause"] == CAUSE_PLAN_COMPLETED:        # C6
        test.assertEqual(per_device, m["expected_messages_per_device"])
    if plan["loops_requested"] is None:                                                                 # C7
        test.assertEqual(m["expected_messages_per_device"], per_device)
    bounds = [b for b in (plan["ticks_planned"], plan["max_ticks"]) if b is not None]                   # C8
    test.assertEqual(st["ticks_planned"], min(bounds) if bounds else None)


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class ReplayLoopTest(unittest.TestCase):
    _cache: dict = {}

    @classmethod
    def setUpClass(cls):
        cls.rec = support.recordings()
        cls.assign = resolve(cls.rec, load_assignments(support.REFERENCE_DIR))
        cls.ab_rec = {"Patient_1": cls.rec["Patient_1"][:3], "Patient_2": cls.rec["Patient_2"][:2]}
        cls.ab_assign = {p: cls.assign[p] for p in cls.ab_rec}

    def run_replay(self, publisher=None, *, recordings=None, assignments=None, speed=1.0, clock=None, **kwargs):
        snapshots = []
        publisher = publisher or support.RecordingPublisher()
        clock = clock or support.FakeClock()
        runner = ReplayRunner(recordings or self.rec, assignments or self.assign, publisher,
                              support.audited_integrity(), speed=speed, test_mode=speed != 1.0, clock=clock,
                              on_manifest=lambda m: snapshots.append(m.to_dict()),
                              run_id_factory=lambda: RUN_ID, **kwargs)
        if isinstance(publisher, StoppingPublisher):
            publisher.runner = runner
        manifest = runner.run()
        return manifest.to_dict(), publisher, clock, snapshots, runner

    def three_passes(self, speed: float):
        """Run de 3 passages (53 × 481 × 3 = 76 479 messages), partagé entre les tests (coûteux)."""
        if speed not in self._cache:
            m, pub, clock, snaps, _ = self.run_replay(speed=speed, loops=3)
            self._cache[speed] = (m, pub, clock, snaps, parse(pub))
        return self._cache[speed]

    # -- T-LOOP-01 -------------------------------------------------------------------------------
    def test_single_pass_default_is_unchanged(self):
        for kwargs in ({}, {"loops": 1}):
            with self.subTest(**kwargs):
                m, pub, clock, snaps, _ = self.run_replay(**kwargs)
                out = [(t, p) for t, p, *_ in pub.messages]
                self.assertEqual(nr.strict_fingerprint(out), REF_V2["strict_speed_1"])              # NR-09
                self.assertEqual(nr.normalized_fingerprint(out, truncate_to_ms(clock.start), "v2"),
                                 REF_V2["normalized_speed_1"])
                v1 = nr.as_v1(out)                                                                     # D95
                self.assertEqual(nr.strict_fingerprint(v1), REF_V1["strict_speed_1"])                # NR-02
                self.assertEqual(nr.normalized_fingerprint(v1, truncate_to_ms(clock.start)), REF_V1["normalized_speed_1"])
                self.assertEqual([s["status"] for s in snaps], [STATUS_RUNNING, STATUS_COMPLETED])  # NR-04
                self.assertEqual(m["plan"], {"loops_requested": 1, "ticks_per_loop": 481, "ticks_planned": 481,
                                             "max_ticks": None, "loops_completed": 1})
                self.assertEqual(m["termination"], {"cause": CAUSE_PLAN_COMPLETED, "signal": None, "error": None})
                self.assertIsNone(m["liveness"]["checkpoint_interval_s"])

    # -- T-LOOP-02 -------------------------------------------------------------------------------
    def test_three_passes_volumes_and_identifiers(self):
        m, pub, _, _, msgs = self.three_passes(1.0)
        self.assertEqual(len(msgs), 3 * DEVICES * L)                                                  # 76 479
        self.assertEqual(len(msgs), 76_479)
        per_topic = Counter(t for t, *_ in pub.messages)
        self.assertEqual((len(per_topic), set(per_topic.values())), (53, {1443}))
        seqs = defaultdict(list)
        for x in msgs:
            seqs[x["device_id"]].append(x["sequence"])
            self.assertEqual(x["message_id"], str(uuid.uuid5(NAMESPACE_MESSAGE_ID,
                                                             f'{x["run_id"]}:{x["device_id"]}:{x["sequence"]}')))
        self.assertTrue(all(s == list(range(1443)) for s in seqs.values()))
        self.assertEqual(len({x["message_id"] for x in msgs}), 76_479)
        self.assertEqual({x["run_id"] for x in msgs}, {RUN_ID})
        validator = support.schema_validator()                                                        # 2.0.0
        self.assertEqual(sum(1 for x in msgs for _ in validator.iter_errors(x)), 0)
        self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_COMPLETED, []))
        self.assertEqual(set(m["expected_messages_per_device"].values()), {1443})
        self.assertEqual((m["expected_messages_total"], m["stats"]["messages_published"]), (76_479, 76_479))
        self.assertEqual(m["plan"]["loops_completed"], 3)

    # -- T-LOOP-03 -------------------------------------------------------------------------------
    def test_tick_and_event_time_are_continuous_and_distinct_from_sequence(self):
        for speed in (1.0, 10.0):
            with self.subTest(speed=speed):
                m, _, clock, _, msgs = self.three_passes(speed)
                replay_start = truncate_to_ms(clock.start)
                by_tick, rank = defaultdict(set), Counter()
                for x in msgs:
                    tick = x["simulation"]["tick"]
                    self.assertEqual(parse_utc_ms(x["event_time"]), replay_start + timedelta(seconds=tick))  # D77
                    self.assertEqual(x["source"]["sample_index"], tick % L)
                    self.assertEqual(x["sequence"], rank[x["device_id"]])         # rang du message de l'appareil
                    rank[x["device_id"]] += 1
                    by_tick[tick].add(x["event_time"])
                self.assertEqual(sorted(by_tick), list(range(1443)))
                self.assertTrue(all(len(v) == 1 for v in by_tick.values()))
                times = [parse_utc_ms(next(iter(by_tick[k]))) for k in range(1443)]
                self.assertEqual({b - a for a, b in zip(times, times[1:])}, {timedelta(seconds=1)})  # 1 s, à toute vitesse
                # Corollaire (longueurs égales seulement) : sequence = tick.
                self.assertTrue(all(x["sequence"] == x["simulation"]["tick"] for x in msgs))

    # -- T-LOOP-04 -------------------------------------------------------------------------------
    def test_provenance_identical_from_one_pass_to_the_next(self):
        _, _, _, _, msgs = self.three_passes(1.0)
        first = {}
        for x in msgs:
            loop, i = divmod(x["simulation"]["tick"], L)
            n = int(x["patient_id"].split("_")[1])
            self.assertEqual(x["source"]["line"], 2 + (n - 1) * L + i)
            key = (x["device_id"], i)
            if loop == 0:
                first[key] = x
                continue
            ref = first[key]
            self.assertEqual((x["source"], x["vitals"]), (ref["source"], ref["vitals"]))
            self.assertNotEqual((x["sequence"], x["simulation"]["tick"], x["message_id"], x["event_time"]),
                                (ref["sequence"], ref["simulation"]["tick"], ref["message_id"], ref["event_time"]))
            self.assertNotEqual(x["message_id"], ref["message_id"])

    # -- T-LOOP-05 -------------------------------------------------------------------------------
    def test_cadence_is_continuous_across_passes(self):
        self.assertEqual(self.three_passes(1.0)[2].sleeps, [1.0] * 1442)
        self.assertEqual([round(s, 9) for s in self.three_passes(10.0)[2].sleeps], [0.1] * 1442)

    # -- T-LOOP-06 -------------------------------------------------------------------------------
    def test_all_devices_restart_together(self):
        _, _, clock, _, msgs = self.three_passes(1.0)
        at_481 = [x for x in msgs if x["simulation"]["tick"] == 481]
        self.assertEqual(len(at_481), 53)
        for x in at_481:
            n = int(x["patient_id"].split("_")[1])
            self.assertEqual((x["source"]["sample_index"], x["source"]["line"], x["sequence"]),
                             (0, 2 + (n - 1) * L, 481))
        self.assertEqual({x["event_time"] for x in at_481},
                         {f"{truncate_to_ms(clock.start) + timedelta(seconds=481):%Y-%m-%dT%H:%M:%S}.123Z"})

    # -- T-LOOP-07, -07b, -07c : longueurs inégales, stratégie S2 (D99) ------------------------------
    def test_unequal_lengths_short_device_is_silent_then_restarts(self):
        m, pub, clock, _, _ = self.run_replay(recordings=self.ab_rec, assignments=self.ab_assign, loops=2)
        msgs = parse(pub)
        self.assertEqual([sum(1 for x in msgs if x["simulation"]["tick"] == k) for k in range(6)], [2, 2, 1, 2, 2, 1])
        a = [x for x in msgs if x["device_id"] == "MON-001"]
        b = [x for x in msgs if x["device_id"] == "MON-002"]
        self.assertEqual([x["sequence"] for x in a], [0, 1, 2, 3, 4, 5])
        self.assertEqual([x["simulation"]["tick"] for x in a], [0, 1, 2, 3, 4, 5])
        self.assertEqual([x["source"]["sample_index"] for x in a], [0, 1, 2, 0, 1, 2])
        self.assertEqual([x["sequence"] for x in b], [0, 1, 2, 3])
        self.assertEqual([x["simulation"]["tick"] for x in b], [0, 1, 3, 4])                 # tick ≠ sequence
        self.assertEqual([x["source"]["sample_index"] for x in b], [0, 1, 0, 1])
        self.assertEqual([x["source"]["line"] for x in b], [483, 484, 483, 484])
        self.assertEqual([x["message_id"] for x in b], [message_id(RUN_ID, "MON-002", s) for s in range(4)])
        self.assertEqual([x["message_id"][:8] for x in b], ["7e850a6d", "c6fa7df0", "9850a0e2", "322607ed"])
        gap = parse_utc_ms(b[2]["event_time"]) - parse_utc_ms(b[1]["event_time"])
        self.assertEqual(gap, timedelta(seconds=2))                     # silence : écart de 2 s, sans trou de sequence
        self.assertEqual(m["expected_messages_per_device"], {"MON-001": 6, "MON-002": 4})
        self.assertEqual((m["status"], m["termination"]["cause"]), (STATUS_COMPLETED, CAUSE_PLAN_COMPLETED))
        self.assertEqual(m["plan"]["ticks_per_loop"], 3)
        check_invariants(self, m, msgs)

    def test_infinite_loop_stopped_right_after_a_silence(self):
        pub = StoppingPublisher(5)                                      # A : ticks 0-2, B : ticks 0-1
        m, pub, _, _, _ = self.run_replay(pub, recordings=self.ab_rec, assignments=self.ab_assign, loops=None)
        self.assertEqual(Counter(x["device_id"] for x in parse(pub)), {"MON-001": 3, "MON-002": 2})
        self.assertEqual(m["expected_messages_per_device"], {"MON-001": 3, "MON-002": 2})  # le silence n'est pas une perte
        self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_COMPLETED, []))
        self.assertEqual(m["termination"]["cause"], CAUSE_STOP_REQUESTED)
        check_invariants(self, m, parse(pub))

    def test_max_ticks_falling_in_a_silence(self):
        m, pub, _, _, _ = self.run_replay(recordings=self.ab_rec, assignments=self.ab_assign, loops=2, max_ticks=3)
        self.assertEqual(Counter(x["device_id"] for x in parse(pub)), {"MON-001": 3, "MON-002": 2})
        self.assertEqual(m["expected_messages_per_device"], {"MON-001": 6, "MON-002": 4})        # le plan
        self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_INCOMPLETE, [REASON_MAX_TICKS]))
        self.assertEqual(m["termination"]["cause"], CAUSE_MAX_TICKS)
        check_invariants(self, m, parse(pub))

    # -- T-LOOP-08 -------------------------------------------------------------------------------
    def test_max_ticks_combined_with_loops(self):
        m, pub, _, _, _ = self.run_replay(loops=3, max_ticks=500)
        self.assertEqual(len(pub.messages), 26_500)
        self.assertEqual(set(m["stats"]["messages_published_per_device"].values()), {500})
        self.assertEqual(set(m["expected_messages_per_device"].values()), {1443})       # non plafonnés (D97)
        self.assertEqual((m["plan"]["loops_completed"], m["stats"]["ticks_planned"]), (1, 500))
        self.assertEqual((m["status"], m["incomplete_reasons"]), (STATUS_INCOMPLETE, [REASON_MAX_TICKS]))
        check_invariants(self, m, parse(pub))

    # -- T-LOOP-09, -09b -------------------------------------------------------------------------
    def test_forced_interrupt_at_and_inside_a_pass(self):
        for raise_at, published, completed, partial in ((25_494, 25_493, 481, None), (30_000, 29_999, 566, 1)):
            with self.subTest(raise_at=raise_at):
                m, pub, _, _, _ = self.run_replay(support.RecordingPublisher(raise_at=raise_at), loops=3)
                msgs = parse(pub)
                self.assertEqual(len(msgs), published)
                self.assertEqual((m["stats"]["ticks_completed"], m["stats"]["ticks_started"]), (completed, completed + 1))
                # Points de contrôle (D104) : compteurs lus sans attente, flush(0), aux ticks 60, 120…
                # puis attente des accusés (flush(10.0)) à la fermeture.
                self.assertEqual(pub.flush_timeouts, [0] * (completed // 60) + [10.0])
                self.assertEqual(m["incomplete_reasons"], [REASON_INTERRUPTED])
                ticks = Counter(x["simulation"]["tick"] for x in msgs)
                if partial is None:
                    self.assertEqual(max(ticks), 480)                                           # rien du passage 1
                else:
                    self.assertEqual(ticks[completed], partial)                                 # tick 566 partiel
                check_invariants(self, m, msgs)

    def test_stop_requested_exactly_between_two_passes(self):
        clock = support.FakeClock()
        holder = {}

        def hook(c):
            if c.t >= c.t_origin + 480.5:
                holder["runner"].request_stop()

        pub = support.RecordingPublisher()
        snapshots = []
        runner = ReplayRunner(self.rec, self.assign, pub, support.audited_integrity(), speed=1.0, test_mode=False,
                              clock=clock, on_manifest=lambda m: snapshots.append(m.to_dict()),
                              run_id_factory=lambda: RUN_ID, loops=3)
        holder["runner"] = runner
        clock.on_monotonic = hook
        m = runner.run().to_dict()
        msgs = parse(pub)
        self.assertEqual(len(msgs), 25_493)
        self.assertEqual(set(Counter(x["device_id"] for x in msgs).values()), {481})
        self.assertEqual((m["stats"]["ticks_started"], m["stats"]["ticks_completed"]), (481, 481))
        self.assertEqual(m["plan"]["loops_completed"], 1)
        self.assertFalse(any(x["source"]["sample_index"] == 0 and x["sequence"] > 0 for x in msgs))
        self.assertEqual(m["incomplete_reasons"], [REASON_INTERRUPTED])                     # run fini (D68)
        self.assertEqual(m["termination"], {"cause": CAUSE_STOP_REQUESTED, "signal": None, "error": None})
        check_invariants(self, m, msgs)

    # -- T-LOOP-10, -10b -------------------------------------------------------------------------
    def test_infinite_loop_stopped_on_request(self):
        for pending, status, reasons in ((0, STATUS_COMPLETED, []), (4, STATUS_INCOMPLETE, [REASON_UNACKNOWLEDGED])):
            with self.subTest(pending=pending):
                m, pub, _, snaps, _ = self.run_replay(StoppingPublisher(1000 * DEVICES, pending=pending), loops=None)
                msgs = parse(pub)
                self.assertEqual(len(msgs), 53_000)
                seqs = defaultdict(list)
                for x in msgs:
                    seqs[x["device_id"]].append(x["sequence"])
                self.assertTrue(all(s == list(range(1000)) for s in seqs.values()))
                self.assertEqual(set(m["expected_messages_per_device"].values()), {1000})   # produits (D100)
                self.assertEqual(m["plan"], {"loops_requested": None, "ticks_per_loop": 481, "ticks_planned": None,
                                             "max_ticks": None, "loops_completed": 2})
                self.assertEqual(m["termination"]["cause"], CAUSE_STOP_REQUESTED)
                self.assertEqual((m["status"], m["incomplete_reasons"]), (status, reasons))   # D78
                self.assertIsNone(m["stats"]["ticks_planned"])
                self.assertIsNone(snaps[0]["expected_messages_per_device"])                   # null pendant le run
                self.assertIsNone(snaps[0]["expected_messages_total"])
                check_invariants(self, m, msgs)

    # -- T-LOOP-11 : points de contrôle (D104) ----------------------------------------------------
    def test_checkpoint_counts_are_exact(self):
        single = self.run_replay()[3]
        self.assertEqual(len(single), 2)                                                      # NR-04
        cases = [(self.three_passes(1.0)[3], list(range(60, 1441, 60))),                      # 26 instantanés
                 (self.three_passes(10.0)[3], [600, 1200]),                                   # 4 instantanés
                 (self.run_replay(StoppingPublisher(1000 * DEVICES), loops=None)[3], list(range(60, 961, 60)))]  # 18
        for snaps, ticks in cases:
            with self.subTest(n=len(snaps)):
                self.assertEqual(len(snaps), len(ticks) + 2)
                middle = snaps[1:-1]
                self.assertEqual([s["stats"]["ticks_completed"] for s in middle], ticks)
                self.assertTrue(all(s["status"] == STATUS_RUNNING and s["termination"] is None for s in middle))
                self.assertTrue(all(s["stats"]["ticks_started"] == s["stats"]["ticks_completed"] for s in middle))
                updated = [parse_utc_ms(s["updated_at"]) for s in snaps]
                self.assertEqual(updated, sorted(updated))
                self.assertEqual(snaps[0]["liveness"]["checkpoint_interval_s"], 60.0)
        self.assertEqual([len(c[0]) for c in cases], [26, 4, 18])
        self.assertTrue(all(s["expected_messages_per_device"] is None for s in cases[2][0][:-1]))

    # -- T-LOOP-12 : manifeste additif (D100) ------------------------------------------------------
    def test_manifest_is_strictly_additive(self):
        m = self.run_replay()[0]
        for key, kind in LEGACY_KEYS.items():
            self.assertIsInstance(m[key], kind, key)
        for key, kind in LEGACY_STATS_KEYS.items():
            self.assertIsInstance(m["stats"][key], kind, key)
        self.assertEqual(set(m["stats"]["sent_minus_event_ms"]),
                         {"min", "max", "negative_count", "warning_threshold_ms", "beyond_warning_count"})
        self.assertEqual(set(m["isolation"]), {"test_mode", "topic_root"})
        for key in ("updated_at", "plan", "termination", "limits", "liveness"):
            self.assertIn(key, m)
        self.assertIsNone(m["limits"])                                     # protection désactivée hors MQTT
        self.assertIsNone(m["stats"]["protection"])
        self.assertEqual(set(m["stats"]["clock"]), {"drift_ms", "sent_minus_event_last_ms"})
        self.assertEqual(set(m["liveness"]), {"lock_file", "pid", "checkpoint_interval_s"})
        self.assertEqual(self.three_passes(1.0)[0]["plan"]["ticks_planned"], 1443)
        self.assertEqual(m["schema_version"], "2.0.0")

    # -- T-LOOP-15 : vecteurs message_id (plan de test, § 9) --------------------------------------
    def test_message_id_vectors_in_loop(self):
        vectors = [("MON-001", 0, "c90f512a-3cce-5c2d-8e5a-4f86c587e46c"),
                   ("MON-001", 480, "67d8f557-fd7b-5341-93f6-a99110d4a204"),
                   ("MON-001", 481, "fff798d4-3bac-5b37-9d3a-9ffc3550235b"),
                   ("MON-023", 481, "2de1f338-37e5-543c-ba31-e134d2c506de"),
                   ("MON-001", 961, "eca99bf2-00ef-564b-a661-2328c594b30f"),
                   ("MON-001", 962, "7891d7fc-800f-5a83-ae0d-cff43af0f5d4"),
                   ("MON-001", 1442, "d8a7f78c-fbb0-5b22-8132-a8000a49da08"),
                   ("MON-501", 0, "3272e60f-4797-5ee5-b24b-6e2f4ebe5cb2")]
        for device, seq, expected in vectors:
            self.assertEqual(message_id(RUN_ID, device, seq), expected)
        self.assertEqual(event_time(support.EXAMPLE_REPLAY_START, 1442).strftime("%H:%M:%S"), "10:24:02")
        msgs = self.three_passes(1.0)[4]                     # le run réel produit les mêmes identifiants
        last = [x for x in msgs if x["device_id"] == "MON-001" and x["sequence"] == 1442]
        self.assertEqual([x["message_id"] for x in last], ["d8a7f78c-fbb0-5b22-8132-a8000a49da08"])

    # -- T-LOOP-16 : doublon QoS 1 ou répétition de boucle ----------------------------------------
    def test_qos1_resend_keeps_bytes_and_id_while_loop_repeat_gets_new_id(self):
        client = OutageClient(drop_at=26_000, reconnect_at=26_200)        # coupure pendant le passage 1
        pub = MqttPublisher("localhost", 1883, "simulator-test", client_factory=lambda cid: client)
        pub.connect()
        with self.assertLogs("simulator", level="WARNING"):
            m, _, _, _, _ = self.run_replay(pub, loops=2, max_pending=64_000, max_disconnected_s=300.0)
        self.assertEqual(len(client.resent), 200)
        original = {p: t for t, p, *_ in client.published}
        sent = [json.loads(p) for _, p, *_ in client.published]
        by_line = defaultdict(set)
        for x in sent:
            by_line[(x["device_id"], x["source"]["line"])].add(x["message_id"])
        for topic, payload in client.resent:
            self.assertIs(original[payload], topic)                       # mêmes octets, même topic
            x = json.loads(payload)
            self.assertGreaterEqual(x["sequence"], 481)                     # passage 1
            self.assertEqual(x["message_id"], message_id(RUN_ID, x["device_id"], x["sequence"]))
            self.assertEqual(len(by_line[(x["device_id"], x["source"]["line"])]), 2)   # passage 0 : autre message_id
        self.assertEqual((m["status"], m["stats"]["messages_pending"]), (STATUS_COMPLETED, 0))
        self.assertEqual(m["stats"]["mqtt"], {"disconnections": 1, "reconnections": 1, "failed_reconnect_attempts": 0})
        self.assertEqual(m["stats"]["protection"], {"max_pending_observed": 182, "max_disconnected_s_observed": 3.0})
        check_invariants(self, m, sent)

    # -- T-LOOP-17 -------------------------------------------------------------------------------
    def test_isolation_in_loop(self):
        m, pub, _, _, msgs = self.three_passes(10.0)
        self.assertTrue(all(t.startswith("smart-hospital-test/v2/devices/") for t, *_ in pub.messages))
        self.assertFalse(any(t.startswith("smart-hospital/") for t, *_ in pub.messages))
        self.assertEqual({x["simulation"]["speed"] for x in msgs}, {10.0})
        self.assertEqual(m["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})

    # -- T-LOOP-18, -18b : dérive (D105) ---------------------------------------------------------
    def test_drift_at_normal_speed_is_watched_never_corrected(self):
        clock = support.DriftingClock(rate=1 - 213e-6)
        with self.assertLogs("simulator.replay", level="INFO") as logs:
            m, pub, _, _, _ = self.run_replay(clock=clock, loops=3)
        self.assertEqual(len(pub.messages), 76_479)
        self.assertEqual(clock.sleeps, [1.0] * 1442)                                       # cadence inchangée
        last = json.loads(pub.messages[-1][1])
        self.assertEqual(parse_utc_ms(last["event_time"]), clock.start + timedelta(seconds=1442))  # jamais réaligné
        skew, drift = m["stats"]["sent_minus_event_ms"], m["stats"]["clock"]["drift_ms"]
        self.assertTrue(-309 <= skew["min"] <= -306, skew)
        self.assertGreater(skew["beyond_warning_count"], 0)
        self.assertTrue(-308 <= drift["last"] <= -306, drift)
        skew_warnings = [x for x in logs.output if "WARNING" in x and "event_time" in x]
        self.assertEqual(len(skew_warnings), 2)                                            # premier dépassement + bilan
        self.assertFalse(any("dérive d'horloge" in x for x in logs.output if "WARNING" in x))
        self.assertEqual(sum("point de contrôle" in x for x in logs.output), 24)
        self.assertEqual(m["status"], STATUS_COMPLETED)

    def test_drift_is_separated_from_voluntary_acceleration(self):
        clock = support.DriftingClock(rate=0.999)
        with self.assertLogs("simulator.replay", level="WARNING") as logs:
            m, pub, _, _, _ = self.run_replay(clock=clock, speed=10.0, loops=3, skew_warning_ms=100)
        self.assertFalse(any("sent_time précède" in x or "sent_time antérieur" in x for x in logs.output))
        self.assertLess(m["stats"]["sent_minus_event_ms"]["min"], -1_290_000)             # écart structurel
        drift = m["stats"]["clock"]["drift_ms"]
        self.assertTrue(-145 <= drift["last"] <= -143, drift)                             # −144,2 s × 0,001
        self.assertGreater(drift["beyond_warning_count"], 0)
        self.assertEqual(sum("dérive d'horloge de" in x for x in logs.output), 1)
        self.assertEqual(sum("dérive d'horloge au-delà" in x for x in logs.output), 1)    # bilan final
        self.assertEqual(m["status"], STATUS_COMPLETED)

    # -- T-LOOP-19 : invariants C1 à C8 (D100) ----------------------------------------------------
    def test_counter_invariants(self):
        m, pub, *_ = self.three_passes(1.0)
        check_invariants(self, m, self.three_passes(1.0)[4])

        class Refusing(FakeClient):            # un refus de paho sur dix : C1 compte les messages produits
            def publish(self, topic, payload, qos, retain):
                self.rc = 15 if len(self.published) % 10 == 9 else 0
                return super().publish(topic, payload, qos, retain)

        client = Refusing(early_ack=True)
        mqtt = MqttPublisher("localhost", 1883, "simulator-test", client_factory=lambda cid: client)
        mqtt.connect()
        with self.assertLogs("simulator", level="ERROR"):
            m, *_ = self.run_replay(mqtt, loops=2, max_ticks=40, max_pending=50_000, max_disconnected_s=300.0)
        self.assertEqual((m["stats"]["messages_failed"], m["stats"]["messages_published"]), (212, 1908))
        self.assertIn("publish_failures", m["incomplete_reasons"])
        check_invariants(self, m, [json.loads(p) for _, p, *_ in client.published])


if __name__ == "__main__":
    unittest.main()
