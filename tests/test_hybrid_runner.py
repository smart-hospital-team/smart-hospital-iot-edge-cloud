"""Mode Hybrid dans l'ordonnanceur (J2.4.4-A, D132 à D136) : Replay et Synthetic dans le même run.

Identifiants : reports/J2.4.4_CADRAGE.md, § 9 (T-HYB-01 à -09, -11 à -15, T-SYN-04). Aucun broker réel :
horloge simulée, run_id fixe, publieurs d'enregistrement et faux client paho. Les tests qui utilisent les
enregistrements de Numerics.csv sont ignorés si data/raw est absent.
"""
from __future__ import annotations

import dataclasses
import json
import unittest
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import support
from test_publisher import FakeClient
from simulator.contract import message_id, parse_utc_ms
from simulator.manifest import (CAUSE_BROKER_UNAVAILABLE, CAUSE_INTERNAL_ERROR, CAUSE_INTERRUPTED,
                                CAUSE_MAX_TICKS, CAUSE_PENDING_LIMIT, CAUSE_PLAN_COMPLETED, CAUSE_STOP_REQUESTED,
                                MODE_HYBRID, REASON_INTERNAL_ERROR, REASON_INTERRUPTED, REASON_MAX_TICKS,
                                REASON_PENDING_LIMIT, REASON_PUBLISH_FAILURES, REASON_UNACKNOWLEDGED,
                                STATUS_COMPLETED, STATUS_INCOMPLETE, STATUS_RUNNING)
from simulator.publisher import JsonlPublisher, MqttPublisher
from simulator.reference import load_assignments, resolve
from simulator.replay import ReplayRunner, ReplayStream, SyntheticStream
from simulator.selection import select_replay_patients
from simulator.source import patient_number
from simulator.synthetic import SyntheticGenerator, SyntheticSeries

SEED = 42
RUN_ID = support.EXAMPLE_RUN_ID
L = 481


def replay_inputs(count=None, patient_ids=None):
    """Enregistrements et affectations réels, éventuellement sélectionnés ; rend (rec, assign, sélection)."""
    rec = support.recordings()
    assign = resolve(rec, load_assignments(support.REFERENCE_DIR))
    rec, assign, selection = select_replay_patients(rec, assign, count=count, patient_ids=patient_ids)
    return rec, assign, selection


def run(rec, assign, synthetic, *, publisher=None, writes=None, integrity="audited", selection=None, **kwargs):
    """Run déterministe (horloge simulée, run_id fixe) ; rend (manifeste, publieur, runner)."""
    publisher = publisher if publisher is not None else support.RecordingPublisher()
    kw = {"speed": 1.0, "test_mode": False, **kwargs}
    runner = ReplayRunner(rec, assign, publisher, support.audited_integrity() if integrity == "audited" else integrity,
                          clock=kw.pop("clock", None) or support.FakeClock(), run_id_factory=lambda: RUN_ID,
                          synthetic=synthetic, replay_selection=selection.to_dict() if selection else None,
                          on_manifest=(lambda m: writes.append(m.to_dict())) if writes is not None else None, **kw)
    if hasattr(publisher, "runner"):
        publisher.runner = runner
    return runner.run(), publisher, runner


def decoded(publisher):
    return [(topic, json.loads(payload)) for topic, payload, *_ in publisher.messages]


def by_tick(messages):
    ticks = defaultdict(list)
    for topic, m in messages:
        ticks[m["simulation"]["tick"]].append((topic, m))
    return ticks


def vitals_of(m):
    v = m["vitals"]
    return v["hr_bpm"], v["pulse_bpm"], v["resp_rpm"], v["spo2_pct"]


def series_values(k_s, ticks, seed=SEED):
    series = SyntheticSeries(seed, k_s)
    return [dataclasses.astuple(series.next_vitals()) for _ in range(ticks)]


class StopAfter(support.RecordingPublisher):
    def __init__(self, n: int):
        super().__init__()
        self.n, self.runner = n, None

    def publish(self, topic, payload, *, qos, retain):
        super().publish(topic, payload, qos=qos, retain=retain)
        if len(self.messages) == self.n:
            self.runner.request_stop()


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class HybridCompositionTest(unittest.TestCase):
    # -- T-HYB-11 ------------------------------------------------------------------------------
    def test_minimal_one_replay_one_synthetic(self):
        rec, assign, sel = replay_inputs(count=1)
        manifest, pub, runner = run(rec, assign, SyntheticGenerator(1, SEED), selection=sel)
        self.assertEqual(runner.mode, MODE_HYBRID)
        self.assertEqual([type(s) for s in runner.streams], [ReplayStream, SyntheticStream])
        msgs = decoded(pub)
        self.assertEqual(len(msgs), 962)
        ticks = by_tick(msgs)
        self.assertEqual(sorted(ticks), list(range(L)))
        for k, group in ticks.items():
            self.assertEqual([m["device_id"] for _t, m in group], ["MON-001", "MON-501"])
            self.assertEqual(len({m["event_time"] for _t, m in group}), 1)
            self.assertEqual({m["sequence"] for _t, m in group}, {k})
        for device in ("MON-001", "MON-501"):
            self.assertEqual([m["sequence"] for _t, m in msgs if m["device_id"] == device], list(range(L)))
        self.assertEqual((manifest.status, manifest.termination["cause"]), (STATUS_COMPLETED, CAUSE_PLAN_COMPLETED))

    # -- T-HYB-01 ------------------------------------------------------------------------------
    def test_53_replay_plus_7_synthetic(self):
        rec, assign, _ = replay_inputs()
        manifest, pub, runner = run(rec, assign, SyntheticGenerator(7, SEED))
        msgs = decoded(pub)
        self.assertEqual(len(msgs), 28_860)
        devices = Counter(m["device_id"] for _t, m in msgs)
        self.assertEqual(len(devices), 60)
        self.assertEqual(set(devices.values()), {L})
        replay_devices = {a.device_id for a in assign.values()}
        synthetic_devices = {f"MON-{500 + k}" for k in range(1, 8)}
        self.assertEqual(set(devices), replay_devices | synthetic_devices)
        self.assertFalse(replay_devices & synthetic_devices)
        self.assertEqual({m["run_id"] for _t, m in msgs}, {RUN_ID})
        start = parse_utc_ms(msgs[0][1]["event_time"])
        for k, group in by_tick(msgs).items():
            self.assertEqual(len(group), 60)
            self.assertEqual(len({m["event_time"] for _t, m in group}), 1)      # même event_time par tick
            self.assertEqual(parse_utc_ms(group[0][1]["event_time"]) - start, timedelta(seconds=k))
        for _t, m in msgs:
            self.assertEqual(m["message_id"], message_id(RUN_ID, m["device_id"], m["sequence"]))
        self.assertEqual(len({m["message_id"] for _t, m in msgs}), 28_860)
        self.assertEqual(manifest.status, STATUS_COMPLETED)

    # -- T-HYB-02 ------------------------------------------------------------------------------
    def test_emission_order_replay_by_patient_then_synthetic_by_k_s(self):
        rec, assign, sel = replay_inputs(patient_ids=("Patient_23", "Patient_5", "Patient_13"))
        _, pub, runner = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel)
        expected = [assign[p].device_id for p in sorted(rec, key=patient_number)] + ["MON-501", "MON-502", "MON-503"]
        self.assertEqual(expected[:3], [assign["Patient_5"].device_id, assign["Patient_13"].device_id,
                                        assign["Patient_23"].device_id])
        self.assertEqual([s.assignment.device_id for s in runner.streams], expected)
        for k, group in by_tick(decoded(pub)).items():
            self.assertEqual([m["device_id"] for _t, m in group], expected)
            kinds = [m["source"]["kind"] for _t, m in group]
            self.assertEqual(kinds, ["replay"] * 3 + ["synthetic"] * 3)

    # -- T-HYB-03 ------------------------------------------------------------------------------
    def test_replay_subsequence_is_byte_identical_to_replay_alone(self):
        rec, assign, _ = replay_inputs()
        _, hybrid, _ = run(rec, assign, SyntheticGenerator(7, SEED))
        _, alone, _ = run(rec, assign, None)
        replay_part = [m for m in hybrid.messages if b'"kind":"replay"' in m[1]]
        self.assertEqual(replay_part, alone.messages)                         # topic, octets, QoS, retain

    # -- T-HYB-04 et T-SYN-04 ------------------------------------------------------------------
    def test_synthetic_subsequence_is_byte_identical_to_synthetic_alone(self):
        rec, assign, _ = replay_inputs()
        _, hybrid, _ = run(rec, assign, SyntheticGenerator(7, SEED))
        _, alone, _ = run({}, {}, SyntheticGenerator(7, SEED), integrity=None)
        synthetic_part = [m for m in hybrid.messages if b'"kind":"synthetic"' in m[1]]
        self.assertEqual(synthetic_part, alone.messages)
        msgs = decoded(hybrid)
        for k_s in (1, 4, 7):                                                 # T-SYN-04 : même série qu'en Synthetic seul
            self.assertEqual([vitals_of(m) for _t, m in msgs if m["device_id"] == f"MON-{500 + k_s}"],
                             series_values(k_s, L))

    def test_hybrid_is_the_tick_by_tick_interleaving_of_both_modes(self):
        rec, assign, _ = replay_inputs()
        _, hybrid, _ = run(rec, assign, SyntheticGenerator(7, SEED))
        _, replay_alone, _ = run(rec, assign, None)
        _, synthetic_alone, _ = run({}, {}, SyntheticGenerator(7, SEED), integrity=None)
        expected = []
        for k in range(L):
            expected += replay_alone.messages[k * 53:(k + 1) * 53] + synthetic_alone.messages[k * 7:(k + 1) * 7]
        self.assertEqual(hybrid.messages, expected)

    # -- T-HYB-05 ------------------------------------------------------------------------------
    def test_two_passes(self):
        rec, assign, sel = replay_inputs(count=2)
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(2, SEED), selection=sel, loops=2)
        msgs = decoded(pub)
        self.assertEqual(len(msgs), 4 * 962)
        self.assertEqual(max(m["simulation"]["tick"] for _t, m in msgs), 2 * L - 1)   # rien après le dernier tick
        for device in ("MON-001", "MON-002", "MON-501", "MON-502"):
            own = [m for _t, m in msgs if m["device_id"] == device]
            self.assertEqual([m["sequence"] for m in own], list(range(2 * L)))
            self.assertEqual([m["simulation"]["tick"] for m in own], list(range(2 * L)))
        p1 = [m for _t, m in msgs if m["device_id"] == "MON-001"]
        self.assertEqual((p1[L]["source"]["sample_index"], p1[L]["source"]["line"]), (0, 2))   # reprise Replay
        self.assertEqual(p1[L]["vitals"], p1[0]["vitals"])
        s1 = [m for _t, m in msgs if m["device_id"] == "MON-501"]
        self.assertEqual([vitals_of(m) for m in s1], series_values(1, 2 * L))  # Synthetic continu, sans retour
        self.assertEqual(manifest.plan, {"loops_requested": 2, "ticks_per_loop": L, "ticks_planned": 2 * L,
                                         "max_ticks": None, "loops_completed": 2})
        self.assertEqual(manifest.expected_messages_per_device,
                         {"MON-001": 962, "MON-002": 962, "MON-501": 962, "MON-502": 962})

    # -- T-HYB-09 ------------------------------------------------------------------------------
    def test_accelerated_hybrid_is_isolated_on_test_topics(self):
        rec, assign, sel = replay_inputs(count=5)
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, speed=10.0, test_mode=True)
        topics = {t for t, *_ in pub.messages}
        self.assertEqual(len(topics), 8)
        self.assertTrue(all(t.startswith("smart-hospital-test/v2/devices/") for t in topics))
        self.assertFalse([t for t in topics if t.startswith("smart-hospital/")])
        self.assertEqual({m["simulation"]["speed"] for _t, m in decoded(pub)}, {10.0})
        self.assertEqual(manifest.topic_root, "smart-hospital-test")


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class HybridUnequalLengthsTest(unittest.TestCase):
    # -- T-HYB-12 ------------------------------------------------------------------------------
    def test_short_replay_is_silent_while_synthetic_emits_every_tick(self):
        full = support.recordings()
        rec = {"Patient_1": full["Patient_1"][:3], "Patient_2": full["Patient_2"][:2]}       # PC-AB
        full_assign = resolve(full, load_assignments(support.REFERENCE_DIR))
        assign = {pid: full_assign[pid] for pid in rec}
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(2, SEED), loops=2)
        msgs = decoded(pub)
        self.assertEqual(manifest.plan["ticks_per_loop"], 3)                 # L : plus long enregistrement Replay
        self.assertEqual([len(by_tick(msgs)[k]) for k in range(6)], [4, 4, 3, 4, 4, 3])
        b = [m for _t, m in msgs if m["device_id"] == assign["Patient_2"].device_id]
        self.assertEqual([m["simulation"]["tick"] for m in b], [0, 1, 3, 4])  # silence aux ticks 2 et 5 (D99)
        self.assertEqual([m["sequence"] for m in b], [0, 1, 2, 3])
        for k_s in (1, 2):
            own = [m for _t, m in msgs if m["device_id"] == f"MON-{500 + k_s}"]
            self.assertEqual([m["simulation"]["tick"] for m in own], list(range(6)))
            self.assertEqual([m["sequence"] for m in own], list(range(6)))
            self.assertEqual([vitals_of(m) for m in own], series_values(k_s, 6))
        self.assertEqual(manifest.expected_messages_per_device,
                         {assign["Patient_1"].device_id: 6, assign["Patient_2"].device_id: 4, "MON-501": 6,
                          "MON-502": 6})
        self.assertEqual(manifest.status, STATUS_COMPLETED)


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class HybridStopAndErrorTest(unittest.TestCase):
    # -- T-HYB-06 ------------------------------------------------------------------------------
    def test_synthetic_source_error_stops_the_whole_run(self):
        rec, assign, sel = replay_inputs(count=2)
        generator = SyntheticGenerator(3, SEED)
        target = generator.series[1]
        original = target.next_vitals

        def failing():
            if target.tick == 100:
                raise RuntimeError("panne simulée du générateur")
            return original()
        writes = []
        with mock.patch.object(target, "next_vitals", side_effect=failing), self.assertLogs("simulator", "ERROR"):
            manifest, pub, _ = run(rec, assign, generator, selection=sel, writes=writes)
        self.assertEqual(len(pub.messages), 5 * 100 + 3)                     # MON-001, MON-002, MON-501 au tick 100
        self.assertEqual((manifest.status, manifest.incomplete_reasons), (STATUS_INCOMPLETE, [REASON_INTERNAL_ERROR]))
        self.assertEqual(manifest.termination["cause"], CAUSE_INTERNAL_ERROR)
        self.assertIn("panne simulée", manifest.termination["error"])
        self.assertNotEqual(writes[-1]["status"], STATUS_RUNNING)

    def test_replay_source_error_stops_the_whole_run(self):
        rec, assign, sel = replay_inputs(count=2)
        bad = list(rec["Patient_2"])
        bad[100] = dataclasses.replace(bad[100], sample_index=999)            # viole l'invariant D99 au tick 100
        rec = {**rec, "Patient_2": tuple(bad)}
        writes = []
        with self.assertLogs("simulator", "ERROR"):
            manifest, pub, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, writes=writes)
        self.assertEqual(len(pub.messages), 5 * 100 + 1)                     # seul MON-001 a publié le tick 100
        self.assertEqual((manifest.status, manifest.incomplete_reasons), (STATUS_INCOMPLETE, [REASON_INTERNAL_ERROR]))
        self.assertEqual(manifest.termination["cause"], CAUSE_INTERNAL_ERROR)
        self.assertIn("AssertionError", manifest.termination["error"])
        self.assertNotEqual(writes[-1]["status"], STATUS_RUNNING)

    # -- T-HYB-07 ------------------------------------------------------------------------------
    def test_stop_requested_in_a_finite_run_never_leaves_a_partial_tick(self):
        rec, assign, sel = replay_inputs(count=2)
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, loops=2,
                               publisher=StopAfter(5 * 600 + 2))
        self.assertEqual(len(pub.messages), 5 * 601)                          # le tick en cours s'achève
        self.assertEqual(manifest.stats.ticks_started, manifest.stats.ticks_completed)
        self.assertEqual((manifest.status, manifest.incomplete_reasons), (STATUS_INCOMPLETE, [REASON_INTERRUPTED]))
        self.assertEqual(manifest.termination["cause"], CAUSE_STOP_REQUESTED)

    def test_infinite_loop_stopped_on_request_is_completed(self):
        rec, assign, sel = replay_inputs(count=2)
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, loops=None,
                               publisher=StopAfter(5 * 1000 + 3))
        self.assertEqual(len(pub.messages), 5 * 1001)
        self.assertEqual((manifest.status, manifest.termination["cause"]), (STATUS_COMPLETED, CAUSE_STOP_REQUESTED))
        self.assertEqual(manifest.expected_messages_per_device,
                         {"MON-001": 1001, "MON-002": 1001, "MON-501": 1001, "MON-502": 1001, "MON-503": 1001})
        self.assertEqual(manifest.plan["loops_requested"], None)

    def test_forced_interrupt_inside_a_tick(self):
        rec, assign, sel = replay_inputs(count=2)
        pub = support.RecordingPublisher(raise_at=5 * 200 + 4)               # KeyboardInterrupt au 4e flux du tick 200
        manifest, _, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, publisher=pub)
        self.assertEqual(len(pub.messages), 5 * 200 + 3)
        self.assertEqual((manifest.stats.ticks_started, manifest.stats.ticks_completed), (201, 200))
        self.assertEqual((manifest.status, manifest.incomplete_reasons), (STATUS_INCOMPLETE, [REASON_INTERRUPTED]))
        self.assertEqual(manifest.termination["cause"], CAUSE_INTERRUPTED)

    def test_max_ticks_caps_every_stream(self):
        rec, assign, sel = replay_inputs(count=2)
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, loops=2, max_ticks=500)
        self.assertEqual(len(pub.messages), 5 * 500)
        self.assertEqual((manifest.incomplete_reasons, manifest.termination["cause"]), ([REASON_MAX_TICKS],
                                                                                        CAUSE_MAX_TICKS))
        self.assertEqual(set(manifest.expected_messages_per_device.values()), {962})   # le plan, non plafonné


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class HybridProtectionTest(unittest.TestCase):
    """T-HYB-13 : protections et refus du publieur, avec le faux client paho (MqttPublisher réel)."""

    def mqtt(self, client):
        pub = MqttPublisher("127.0.0.1", 1883, "simulator-hybrid", client_factory=lambda cid: client)
        pub.connect()
        self.addCleanup(pub.close)
        return pub

    def test_pending_limit_exceeded(self):
        rec, assign, sel = replay_inputs(count=2)
        pub = self.mqtt(FakeClient(early_ack=False))                          # aucun accusé
        with self.assertLogs("simulator.replay", "ERROR"):
            manifest, _, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, publisher=pub,
                                 loops=None, max_pending=100, flush_timeout_s=0)
        self.assertEqual(manifest.stats.messages_published, 100)             # 20 ticks : 100 >= 100
        self.assertEqual(manifest.termination["cause"], CAUSE_PENDING_LIMIT)
        self.assertEqual((manifest.status, manifest.incomplete_reasons),
                         (STATUS_INCOMPLETE, [REASON_PENDING_LIMIT, REASON_UNACKNOWLEDGED]))

    def test_broker_unavailable(self):
        class DroppingClient(FakeClient):
            def publish(self, topic, payload, qos, retain):
                rc = super().publish(topic, payload, qos, retain)
                if len(self.published) == 5 * 10:                            # coupure après le tick 9
                    self.drop("coupure simulée")
                return rc

        rec, assign, sel = replay_inputs(count=2)
        pub = self.mqtt(DroppingClient(early_ack=True))
        with self.assertLogs("simulator", "WARNING"):
            manifest, _, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, publisher=pub,
                                 max_disconnected_s=5.0, flush_timeout_s=0)
        self.assertEqual(manifest.termination["cause"], CAUSE_BROKER_UNAVAILABLE)
        self.assertEqual(manifest.stats.ticks_completed, 15)                 # déconnecté du tick 10 au tick 15
        self.assertEqual(manifest.status, STATUS_INCOMPLETE)
        self.assertEqual(manifest.incomplete_reasons[0], CAUSE_BROKER_UNAVAILABLE)

    def test_publish_failures(self):
        rec, assign, sel = replay_inputs(count=2)
        pub = self.mqtt(FakeClient(rc=15))                                    # MQTT_ERR_QUEUE_SIZE : tout est refusé
        with self.assertLogs("simulator", "ERROR"):
            manifest, _, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, publisher=pub, max_ticks=2,
                                 max_pending=50_000, max_disconnected_s=300.0, flush_timeout_s=0)
        self.assertEqual(manifest.incomplete_reasons, [REASON_MAX_TICKS, REASON_PUBLISH_FAILURES])
        self.assertEqual(manifest.stats.messages_failed, 10)
        self.assertEqual(sum(manifest.stats.messages_published_per_device.values()), 10)   # C1


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class HybridManifestTest(unittest.TestCase):
    # -- T-HYB-08 ------------------------------------------------------------------------------
    def test_hybrid_manifest(self):
        rec, assign, sel = replay_inputs(count=5)
        writes = []
        manifest, pub, _ = run(rec, assign, SyntheticGenerator(3, SEED), selection=sel, writes=writes)
        d = manifest.to_dict()
        self.assertEqual(d["mode"], "hybrid")
        self.assertEqual({w["mode"] for w in writes}, {"hybrid"})
        self.assertEqual(d["source"]["sha256"], support.audited_integrity().sha256)
        self.assertEqual((d["source"]["dataset"], d["source"]["file"]), ("BIDMC", "Numerics.csv"))
        self.assertEqual(d["replay_selection"], sel.to_dict())
        self.assertEqual(d["replay_selection"]["device_ids"], [f"MON-00{n}" for n in range(1, 6)])
        syn = d["synthetic"]
        self.assertEqual((syn["generator"], syn["generator_version"], syn["seed"], syn["seed_origin"],
                          syn["patients_count"]), ("smart-hospital-synthetic", "1.0.0", SEED, "user", 3))
        self.assertEqual([p["device_id"] for p in syn["patients"]], ["MON-501", "MON-502", "MON-503"])
        expected = {**{f"MON-00{n}": L for n in range(1, 6)}, "MON-501": L, "MON-502": L, "MON-503": L}
        self.assertEqual(d["expected_messages_per_device"], expected)
        self.assertEqual(d["expected_messages_total"], 8 * L)
        per_device = d["stats"]["messages_published_per_device"]
        self.assertEqual(per_device, expected)
        # Compteurs par source déductibles (D135), sans clé nouvelle.
        self.assertEqual(sum(per_device[x] for x in d["replay_selection"]["device_ids"]), 5 * L)
        self.assertEqual(sum(per_device[p["device_id"]] for p in syn["patients"]), 3 * L)
        self.assertEqual(len(pub.messages), 8 * L)

    def test_no_new_key_compared_with_replay_and_synthetic_manifests(self):
        rec, assign, sel = replay_inputs(count=2)
        hybrid, _, _ = run(rec, assign, SyntheticGenerator(2, SEED), selection=sel)
        replay, _, _ = run(rec, assign, None, selection=sel)
        synthetic, _, _ = run({}, {}, SyntheticGenerator(2, SEED), integrity=None)
        h, r, s = hybrid.to_dict(), replay.to_dict(), synthetic.to_dict()
        self.assertEqual(list(h), list(r))
        self.assertEqual(list(h), list(s))
        self.assertEqual(list(h["stats"]), list(r["stats"]))
        self.assertEqual(h["source"], r["source"])
        self.assertEqual(h["replay_selection"], r["replay_selection"])
        self.assertEqual((r["synthetic"], s["source"], s["replay_selection"]), (None, None, None))
        self.assertEqual(h["synthetic"], s["synthetic"])

    # -- T-HYB-15 ------------------------------------------------------------------------------
    def test_all_hybrid_messages_follow_the_contract(self):
        rec, assign, _ = replay_inputs()
        _, pub, _ = run(rec, assign, SyntheticGenerator(7, SEED))
        v2, v1 = support.schema_validator(), support.schema_validator(support.SCHEMA_V1_PATH)
        kinds = Counter()
        for _topic, m in decoded(pub):
            self.assertEqual(list(v2.iter_errors(m)), [])
            self.assertTrue(list(v1.iter_errors(m)))
            kinds[m["source"]["kind"]] += 1
        self.assertEqual(kinds, {"replay": 53 * L, "synthetic": 7 * L})


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class HybridRefusalTest(unittest.TestCase):
    # -- T-HYB-14 ------------------------------------------------------------------------------
    def build(self, rec, assign, synthetic, integrity="audited", publisher=None):
        return ReplayRunner(rec, assign, publisher or support.RecordingPublisher(),
                            support.audited_integrity() if integrity == "audited" else integrity,
                            speed=1.0, test_mode=False, synthetic=synthetic)

    def test_hybrid_requires_integrity(self):
        rec, assign, _ = replay_inputs(count=2)
        with self.assertRaises(ValueError) as ctx:
            self.build(rec, assign, SyntheticGenerator(2, SEED), integrity=None)
        self.assertIn("integrity", str(ctx.exception))

    def test_assignments_without_recordings_refused(self):
        _, assign, _ = replay_inputs(count=2)
        with self.assertRaises(ValueError):
            self.build({}, assign, SyntheticGenerator(2, SEED), integrity=support.audited_integrity())

    def test_device_id_duplicated_between_sources(self):
        rec, assign, _ = replay_inputs(count=2)
        generator = SyntheticGenerator(2, SEED)
        series = generator.series[0]
        series.identity = dataclasses.replace(series.identity, device_id=assign["Patient_1"].device_id)
        with self.assertRaises(ValueError) as ctx:
            self.build(rec, assign, generator)
        self.assertIn(assign["Patient_1"].device_id, str(ctx.exception))

    def test_patient_id_duplicated_between_sources(self):
        rec, assign, _ = replay_inputs(count=2)
        generator = SyntheticGenerator(2, SEED)
        series = generator.series[1]
        series.identity = dataclasses.replace(series.identity, patient_id="Patient_2")
        with self.assertRaises(ValueError) as ctx:
            self.build(rec, assign, generator)
        self.assertIn("Patient_2", str(ctx.exception))

    def test_advanced_generator_refused(self):
        rec, assign, _ = replay_inputs(count=2)
        used = SyntheticGenerator(2, SEED)
        used.step()
        with self.assertRaises(ValueError):
            self.build(rec, assign, used)

    def test_inconsistent_selection_refused(self):
        rec, assign, _ = replay_inputs(count=2)
        _, _, other = replay_inputs(count=3)
        with self.assertRaises(ValueError):
            ReplayRunner(rec, assign, support.RecordingPublisher(), support.audited_integrity(), speed=1.0,
                         test_mode=False, synthetic=SyntheticGenerator(2, SEED), replay_selection=other.to_dict())

    def test_refusals_create_no_file(self):
        rec, assign, _ = replay_inputs(count=2)
        with TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                ReplayRunner(rec, assign, JsonlPublisher(Path(tmp) / "m.jsonl"), None, speed=1.0, test_mode=False,
                             synthetic=SyntheticGenerator(2, SEED))
            with self.assertRaises(ValueError):                               # boucle infinie interdite en JSONL
                ReplayRunner(rec, assign, JsonlPublisher(Path(tmp) / "m.jsonl"), support.audited_integrity(),
                             speed=1.0, test_mode=False, synthetic=SyntheticGenerator(2, SEED), loops=None)
            self.assertEqual(list(Path(tmp).iterdir()), [])


if __name__ == "__main__":
    unittest.main()
