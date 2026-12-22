"""Intégration du générateur Synthetic dans l'ordonnanceur (J2.4.3-B, D117 à D125).

Identifiants : reports/J2.4.3_B_CADRAGE.md, § 10 (T-SYN-05, -10, -18 à -22, -25, -27 à -31). Aucun broker
réel (D124) : publieurs d'enregistrement et horloge simulée. Les tests du mode Synthetic n'utilisent pas
data/raw ; seuls ceux qui comparent avec un run Replay en ont besoin.
"""
from __future__ import annotations

import dataclasses
import json
import unittest
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import mock

import support
from test_replay_stop import NoAckPublisher, ProtocolPublisher
from simulator import SIMULATOR_VERSION
from simulator.contract import (NAMESPACE_MESSAGE_ID, RunContext, build_message, build_synthetic_message,
                                message_id, parse_utc_ms, serialize)
from simulator.manifest import (CAUSE_BROKER_UNAVAILABLE, CAUSE_INTERNAL_ERROR, CAUSE_MAX_TICKS,
                                CAUSE_PENDING_LIMIT, CAUSE_PLAN_COMPLETED, CAUSE_STOP_REQUESTED,
                                REASON_INTERNAL_ERROR, REASON_MAX_TICKS, STATUS_COMPLETED, STATUS_INCOMPLETE,
                                STATUS_RUNNING)
from simulator.publisher import JsonlPublisher
from simulator.reference import DeviceAssignment, load_assignments, resolve
from simulator.replay import SYNTHETIC_TICKS_PER_LOOP, ReplayRunner, ReplayStream, SyntheticStream
from simulator.synthetic import (DEFAULT_POPULATION, GENERATOR_VERSION, SyntheticGenerator, SyntheticSeries,
                                 draw_profile)

SEED = 42
RUN_ID = support.EXAMPLE_RUN_ID
BIDMC_KEYS = {"dataset", "file", "line", "time_s", "sample_index"}
CONTRACT_KEYS = ["schema_version", "message_type", "message_id", "run_id", "device_id", "patient_id", "sequence",
                 "event_time", "sent_time", "vitals", "source", "simulation"]


def run_synthetic(count=7, seed=SEED, *, publisher=None, clock=None, writes=None, **kwargs):
    """Run Synthetic déterministe (horloge simulée, run_id fixe) ; rend (manifeste, publieur, générateur)."""
    publisher = publisher if publisher is not None else support.RecordingPublisher()
    generator = kwargs.pop("generator", None) or SyntheticGenerator(count, seed)
    kw = {"speed": 1.0, "test_mode": False, **kwargs}
    runner = ReplayRunner({}, {}, publisher, None, clock=clock or support.FakeClock(), synthetic=generator,
                          run_id_factory=kw.pop("run_id_factory", lambda: RUN_ID),
                          on_manifest=(lambda m: writes.append(m.to_dict())) if writes is not None else None, **kw)
    if hasattr(publisher, "runner"):
        publisher.runner = runner
    return runner.run(), publisher, generator


def decoded(publisher):
    return [(topic, json.loads(payload)) for topic, payload, _q, _r in publisher.messages]


def series_values(k_s, ticks, seed=SEED):
    series = SyntheticSeries(seed, k_s)
    return [dataclasses.astuple(series.next_vitals()) for _ in range(ticks)]


def vitals_of(message):
    v = message["vitals"]
    return v["hr_bpm"], v["pulse_bpm"], v["resp_rpm"], v["spo2_pct"]


class StopAfter(support.RecordingPublisher):
    def __init__(self, n: int):
        super().__init__()
        self.n, self.runner = n, None

    def publish(self, topic, payload, *, qos, retain):
        super().publish(topic, payload, qos=qos, retain=retain)
        if len(self.messages) == self.n:
            self.runner.request_stop()


# ------------------------------------------------------------------ constructeur de message

class BuildSyntheticMessageTest(unittest.TestCase):
    # -- T-SYN-27 ------------------------------------------------------------------------------
    def test_contract_examples_reproduced_byte_for_byte(self):
        examples = [m for m in support.contract_examples() if m["source"]["kind"] == "synthetic"]
        self.assertEqual(len(examples), 2)                                    # § 9.5 et § 9.6
        for m in examples:
            ctx = RunContext(m["run_id"], parse_utc_ms(m["event_time"]) - timedelta(seconds=m["simulation"]["tick"]),
                             m["simulation"]["speed"])
            v = m["vitals"]
            vitals = SimpleNamespace(hr=v["hr_bpm"], pulse=v["pulse_bpm"], resp=v["resp_rpm"], spo2=v["spo2_pct"])
            built = build_synthetic_message(ctx, m["device_id"], m["patient_id"], vitals, m["sequence"],
                                            tick=m["simulation"]["tick"], sent_time=parse_utc_ms(m["sent_time"]),
                                            generator_version=m["source"]["generator_version"])
            self.assertEqual(serialize(built), support.compact(m))

    def test_key_order_source_and_contract_fields_only(self):
        ctx = RunContext(RUN_ID, support.EXAMPLE_REPLAY_START, 1.0)
        vitals = SimpleNamespace(hr=70, pulse=71, resp=16, spo2=98)
        m = build_synthetic_message(ctx, "MON-501", "Patient_1001", vitals, 3, tick=3,
                                    sent_time=support.EXAMPLE_REPLAY_START, generator_version=GENERATOR_VERSION)
        self.assertEqual(list(m), CONTRACT_KEYS)
        self.assertEqual(m["source"], {"kind": "synthetic", "generator": "smart-hospital-synthetic",
                                       "generator_version": "1.0.0"})
        self.assertFalse({"room_id", "assignment_id", "sequence_index", "signals"} & set(m))      # D122
        self.assertEqual(m["message_id"], message_id(RUN_ID, "MON-501", 3))
        self.assertEqual(m["simulation"], {"tick": 3, "speed": 1.0})

    def test_invalid_inputs_rejected(self):
        ctx = RunContext(RUN_ID, support.EXAMPLE_REPLAY_START, 1.0)
        ok = SimpleNamespace(hr=70, pulse=71, resp=16, spo2=98)
        call = dict(tick=0, sent_time=support.EXAMPLE_REPLAY_START, generator_version="1.0.0")
        for vitals in (SimpleNamespace(hr=True, pulse=71, resp=16, spo2=98),
                       SimpleNamespace(hr=70.0, pulse=71, resp=16, spo2=98),
                       SimpleNamespace(hr=70, pulse="71", resp=16, spo2=98)):
            with self.subTest(vitals=vitals), self.assertRaises(ValueError):
                build_synthetic_message(ctx, "MON-501", "Patient_1001", vitals, 0, **call)
        for version in ("1.0", "v1.0.0", "01.0.0", "1.0.0-rc1", 1, None):
            with self.subTest(version=version), self.assertRaises(ValueError):
                build_synthetic_message(ctx, "MON-501", "Patient_1001", ok, 0, **{**call, "generator_version": version})
        for bad in (-1, True, 1.0):
            with self.subTest(tick=bad), self.assertRaises(ValueError):
                build_synthetic_message(ctx, "MON-501", "Patient_1001", ok, 0, **{**call, "tick": bad})
            with self.subTest(sequence=bad), self.assertRaises(ValueError):
                build_synthetic_message(ctx, "MON-501", "Patient_1001", ok, bad, **call)

    # -- T-SYN-10 ------------------------------------------------------------------------------
    def test_null_vitals_allowed_and_valid(self):
        ctx = RunContext(RUN_ID, support.EXAMPLE_REPLAY_START, 1.0)
        m = build_synthetic_message(ctx, "MON-501", "Patient_1001", SimpleNamespace(hr=70, pulse=None, resp=16,
                                                                                    spo2=None),
                                    0, tick=0, sent_time=support.EXAMPLE_REPLAY_START, generator_version="1.0.0")
        self.assertEqual(list(support.schema_validator().iter_errors(m)), [])


# ------------------------------------------------------------------ flux

class StreamTest(unittest.TestCase):
    # -- T-SYN-30 ------------------------------------------------------------------------------
    def test_replay_stream_silence_and_d99_check(self):
        samples = tuple(SimpleNamespace(sample_index=i) for i in range(3))
        stream = ReplayStream(DeviceAssignment("ASG-001", "Patient_1", "MON-001", "ROOM-A101"), samples, "t")
        self.assertEqual(stream.length, 3)
        self.assertIs(stream.sample_at(4, 1, 1, 4), samples[1])              # passage 1 : sequence = 3 + 1
        self.assertIsNone(stream.sample_at(3, 0, 3, 3))                       # au-delà de la longueur : silence
        with self.assertRaises(AssertionError):
            stream.sample_at(1, 0, 1, 5)                                      # sequence incohérente (D99)

    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_replay_stream_builds_the_historical_message(self):
        sample = support.recordings()["Patient_23"][0]
        stream = ReplayStream(DeviceAssignment("ASG-023", "Patient_23", "MON-023", "ROOM-A123"), (sample,), "t")
        ctx = RunContext(RUN_ID, support.EXAMPLE_REPLAY_START, 1.0)
        self.assertEqual(stream.build(ctx, sample, 0, tick=0, sent_time=support.EXAMPLE_REPLAY_START),
                         build_message(ctx, "MON-023", sample, 0, tick=0, sent_time=support.EXAMPLE_REPLAY_START))

    def test_synthetic_stream_is_continuous_and_follows_the_series(self):
        stream = SyntheticStream(SyntheticSeries(SEED, 4), "t")
        self.assertIsNone(stream.length)
        self.assertEqual(stream.assignment, DeviceAssignment("ASG-S004", "Patient_1004", "MON-504", "ROOM-S004"))
        got = [dataclasses.astuple(stream.sample_at(k, k // 481, k % 481, k)) for k in range(1000)]
        self.assertEqual(got, series_values(4, 1000))                        # jamais de silence

    def test_synthetic_stream_rejects_skipped_or_replayed_ticks(self):
        stream = SyntheticStream(SyntheticSeries(SEED, 1), "t")
        with self.assertRaises(AssertionError):
            stream.sample_at(1, 0, 1, 1)                                      # tick sauté
        stream.sample_at(0, 0, 0, 0)
        with self.assertRaises(AssertionError):
            stream.sample_at(0, 0, 0, 0)                                      # tick rejoué
        with self.assertRaises(AssertionError):
            stream.sample_at(1, 0, 1, 2)                                      # sequence différente du tick


# ------------------------------------------------------------------ construction de l'ordonnanceur

class RunnerConstructionTest(unittest.TestCase):
    # -- T-SYN-28 ------------------------------------------------------------------------------
    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_historical_positional_call_and_refusals_with_replay(self):
        rec = support.recordings()
        assign = resolve(rec, load_assignments(support.REFERENCE_DIR))
        runner = ReplayRunner(rec, assign, support.RecordingPublisher(), support.audited_integrity(),
                              speed=1.0, test_mode=False)
        self.assertEqual(runner.mode, "replay")
        self.assertTrue(all(isinstance(s, ReplayStream) for s in runner.streams))
        hybrid = ReplayRunner(rec, assign, support.RecordingPublisher(), support.audited_integrity(), speed=1.0,
                              test_mode=False, synthetic=SyntheticGenerator(2, SEED))   # Hybrid accepté (D134)
        self.assertEqual(hybrid.mode, "hybrid")
        self.assertEqual([type(s) for s in hybrid.streams], [ReplayStream] * len(rec) + [SyntheticStream] * 2)
        with self.assertRaises(ValueError):                                   # integrity obligatoire en Replay
            ReplayRunner(rec, assign, support.RecordingPublisher(), None, speed=1.0, test_mode=False)
        twin = dict(assign)
        twin["Patient_2"] = dataclasses.replace(assign["Patient_2"], device_id=assign["Patient_1"].device_id)
        with self.assertRaises(ValueError):                                   # appareil en double (D120)
            ReplayRunner(rec, twin, support.RecordingPublisher(), support.audited_integrity(), speed=1.0,
                         test_mode=False)

    def test_synthetic_refusals(self):
        def build(**kwargs):
            base = dict(speed=1.0, test_mode=False, synthetic=SyntheticGenerator(3, SEED))
            return ReplayRunner({}, {}, support.RecordingPublisher(), None, **{**base, **kwargs})
        with self.assertRaises(ValueError):
            ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=False)     # aucun flux
        with self.assertRaises(ValueError):
            build(synthetic=[SyntheticSeries(SEED, 1)])                       # pas un SyntheticGenerator
        used = SyntheticGenerator(3, SEED)
        used.step()
        with self.assertRaises(ValueError):
            build(synthetic=used)                                             # générateur déjà avancé (D106)
        with self.assertRaises(ValueError):
            build(replay_selection={"strategy": "all"})
        with self.assertRaises(ValueError):
            build(synthetic_seed_origin="secrets")
        with self.assertRaises(ValueError):
            build(speed=2.0, test_mode=False)                                 # isolation D69 toujours imposée

    def test_duplicate_synthetic_identities_refused(self):
        generator = SyntheticGenerator(3, SEED)
        generator.series = generator.series + (SyntheticSeries(SEED, 2),)
        with self.assertRaises(ValueError) as ctx:
            ReplayRunner({}, {}, support.RecordingPublisher(), None, speed=1.0, test_mode=False, synthetic=generator)
        self.assertIn("MON-502", str(ctx.exception))

    def test_refusals_create_no_file(self):
        with TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                ReplayRunner({}, {}, JsonlPublisher(Path(tmp) / "m.jsonl"), None, speed=1.0, test_mode=False,
                             synthetic=SyntheticGenerator(3, SEED), loops=None)      # infini interdit en JSONL
            self.assertEqual(list(Path(tmp).iterdir()), [])


# ------------------------------------------------------------------ runs Synthetic

class SyntheticRunTest(unittest.TestCase):
    # -- T-SYN-18 ------------------------------------------------------------------------------
    def test_single_patient_one_pass(self):
        manifest, pub, _ = run_synthetic(1)
        msgs = decoded(pub)
        self.assertEqual(len(msgs), SYNTHETIC_TICKS_PER_LOOP)
        replay_start = manifest.replay_start
        for k, (topic, m) in enumerate(msgs):
            self.assertEqual((m["sequence"], m["simulation"]["tick"]), (k, k))
            self.assertEqual(parse_utc_ms(m["event_time"]), replay_start + timedelta(seconds=k))
            self.assertEqual(m["message_id"], message_id(RUN_ID, "MON-501", k))
            self.assertEqual(topic, "smart-hospital/v2/devices/MON-501/vitals")
        self.assertEqual([vitals_of(m) for _, m in msgs], series_values(1, 481))
        self.assertEqual(manifest.status, STATUS_COMPLETED)

    def test_several_patients_order_and_contract(self):
        manifest, pub, _ = run_synthetic(7)
        msgs = decoded(pub)
        self.assertEqual(len(msgs), 3_367)
        devices = [f"MON-{500 + k}" for k in range(1, 8)]
        for k in range(481):
            tick = msgs[7 * k:7 * (k + 1)]
            self.assertEqual([m["device_id"] for _, m in tick], devices)
            self.assertEqual({m["simulation"]["tick"] for _, m in tick}, {k})
        self.assertEqual(manifest.stats.messages_published_per_device, {d: 481 for d in devices})
        for k_s in (1, 4, 7):
            self.assertEqual([vitals_of(m) for _, m in msgs if m["device_id"] == f"MON-{500 + k_s}"],
                             series_values(k_s, 481))

    # -- T-SYN-10 ------------------------------------------------------------------------------
    def test_all_messages_valid_v2_rejected_by_v1_without_bidmc_fields(self):
        _, pub, _ = run_synthetic(5)
        v2, v1 = support.schema_validator(), support.schema_validator(support.SCHEMA_V1_PATH)
        for _topic, m in decoded(pub):
            self.assertEqual(list(v2.iter_errors(m)), [])
            self.assertTrue(list(v1.iter_errors(m)))
            self.assertEqual(m["source"]["kind"], "synthetic")
            self.assertFalse(BIDMC_KEYS & set(m["source"]))
            self.assertEqual(list(m), CONTRACT_KEYS)

    # -- T-SYN-19 ------------------------------------------------------------------------------
    def test_two_passes_continuous_generation(self):
        writes = []
        manifest, pub, _ = run_synthetic(3, loops=2, writes=writes)
        msgs = decoded(pub)
        self.assertEqual(len(msgs), 3 * 962)
        for k_s in (1, 2, 3):
            own = [m for _, m in msgs if m["device_id"] == f"MON-{500 + k_s}"]
            self.assertEqual([m["sequence"] for m in own], list(range(962)))
            self.assertEqual([m["simulation"]["tick"] for m in own], list(range(962)))
            self.assertEqual([vitals_of(m) for m in own], series_values(k_s, 962))    # aucun retour au début
        self.assertEqual(manifest.plan, {"loops_requested": 2, "ticks_per_loop": 481, "ticks_planned": 962,
                                         "max_ticks": None, "loops_completed": 2})
        self.assertGreater(len(writes), 2)                                   # points de contrôle (D104)
        self.assertEqual(writes[0]["status"], STATUS_RUNNING)

    # -- T-SYN-20 ------------------------------------------------------------------------------
    def test_max_ticks(self):
        manifest, pub, _ = run_synthetic(7, loops=2, max_ticks=500)
        self.assertEqual(len(pub.messages), 3_500)
        self.assertEqual(manifest.incomplete_reasons, [REASON_MAX_TICKS])
        self.assertEqual(manifest.termination["cause"], CAUSE_MAX_TICKS)
        self.assertEqual(manifest.expected_messages_per_device, {f"MON-{500 + k}": 962 for k in range(1, 8)})

    # -- T-SYN-21 ------------------------------------------------------------------------------
    def test_infinite_loop_stopped_on_request(self):
        pub = StopAfter(7 * 1000 + 3)
        manifest, pub, generator = run_synthetic(7, loops=None, publisher=pub)
        self.assertEqual(len(pub.messages), 7 * 1001)                        # le tick en cours s'achève
        self.assertEqual((manifest.status, manifest.termination["cause"]), (STATUS_COMPLETED, CAUSE_STOP_REQUESTED))
        self.assertEqual(manifest.expected_messages_per_device, {f"MON-{500 + k}": 1001 for k in range(1, 8)})
        self.assertEqual(generator.tick, 1001)                               # aucun pas après l'arrêt (D121)

    # -- T-SYN-05 ------------------------------------------------------------------------------
    def test_independent_of_speed(self):
        normal = decoded(run_synthetic(3)[1])
        fast_manifest, fast_pub, _ = run_synthetic(3, speed=10.0, test_mode=True)
        fast = decoded(fast_pub)
        self.assertEqual([vitals_of(m) for _, m in normal], [vitals_of(m) for _, m in fast])
        self.assertEqual([m["simulation"]["tick"] for _, m in normal], [m["simulation"]["tick"] for _, m in fast])
        self.assertTrue(all(t.startswith("smart-hospital-test/v2/devices/MON-5") for t, _ in fast))
        self.assertEqual({m["simulation"]["speed"] for _, m in fast}, {10.0})
        self.assertEqual(fast_manifest.to_dict()["isolation"], {"test_mode": True, "topic_root": "smart-hospital-test"})

    # -- T-SYN-31 ------------------------------------------------------------------------------
    def test_reproducible_across_runs(self):
        a = decoded(run_synthetic(4, run_id_factory=lambda: RUN_ID)[1])
        other_run = "0b7a3c44-2f1e-4d5a-8b6c-9e0f1a2b3c4d"
        b = decoded(run_synthetic(4, run_id_factory=lambda: other_run)[1])

        def neutral(m):
            return {k: v for k, v in m.items() if k not in ("run_id", "message_id", "sent_time")}
        self.assertEqual([neutral(m) for _, m in a], [neutral(m) for _, m in b])
        self.assertNotEqual(a[0][1]["message_id"], b[0][1]["message_id"])
        self.assertEqual(b[0][1]["message_id"], str(__import__("uuid").uuid5(NAMESPACE_MESSAGE_ID,
                                                                              f"{other_run}:MON-501:0")))


# ------------------------------------------------------------------ arrêts et erreurs

class SyntheticStopAndErrorTest(unittest.TestCase):
    # -- T-SYN-22 ------------------------------------------------------------------------------
    def test_stream_exception_closes_the_run(self):
        generator = SyntheticGenerator(3, SEED)
        target = generator.series[1]
        original = target.next_vitals

        def failing():
            if target.tick == 100:
                raise RuntimeError("panne simulée du générateur")
            return original()
        writes = []
        with mock.patch.object(target, "next_vitals", side_effect=failing), self.assertLogs("simulator", "ERROR"):
            manifest, pub, _ = run_synthetic(generator=generator, writes=writes)
        self.assertEqual(len(pub.messages), 3 * 100 + 1)                     # MON-501 a déjà publié le tick 100
        self.assertEqual(manifest.status, STATUS_INCOMPLETE)
        self.assertIn(REASON_INTERNAL_ERROR, manifest.incomplete_reasons)
        self.assertEqual(manifest.termination["cause"], CAUSE_INTERNAL_ERROR)
        self.assertIn("panne simulée", manifest.termination["error"])
        self.assertNotEqual(writes[-1]["status"], STATUS_RUNNING)            # jamais laissé à running (D81)

    def test_stop_requested_in_a_finite_run(self):
        pub = StopAfter(7 * 200 + 1)
        manifest, pub, generator = run_synthetic(7, loops=2, publisher=pub)
        self.assertEqual(len(pub.messages), 7 * 201)
        self.assertEqual(manifest.termination["cause"], CAUSE_STOP_REQUESTED)
        self.assertEqual(manifest.status, STATUS_INCOMPLETE)
        self.assertEqual(generator.tick, 201)

    def test_pending_limit_protection(self):
        manifest, pub, _ = run_synthetic(7, publisher=NoAckPublisher(), max_pending=100)
        self.assertEqual(len(pub.messages), 7 * 15)                          # 105 >= 100 avant le tick 15
        self.assertEqual(manifest.termination["cause"], CAUSE_PENDING_LIMIT)
        self.assertEqual(manifest.status, STATUS_INCOMPLETE)

    def test_broker_unavailable_protection(self):
        class Disconnected(ProtocolPublisher):
            def is_connected(self):
                return len(self.messages) < 7 * 10                           # coupure à partir du tick 10

        manifest, pub, _ = run_synthetic(7, publisher=Disconnected(), max_disconnected_s=5.0)
        self.assertEqual(manifest.termination["cause"], CAUSE_BROKER_UNAVAILABLE)
        self.assertEqual(len(pub.messages), 7 * 15)
        self.assertEqual(manifest.status, STATUS_INCOMPLETE)


# ------------------------------------------------------------------ manifestes

class ManifestTest(unittest.TestCase):
    # -- T-SYN-29 ------------------------------------------------------------------------------
    def test_synthetic_manifest(self):
        manifest, _, generator = run_synthetic(7, loops=2)
        d = json.loads(json.dumps(manifest.to_dict(), allow_nan=False))      # forme écrite dans runs/
        self.assertEqual((d["mode"], d["source"], d["replay_selection"]), ("synthetic", None, None))
        self.assertEqual(list(d)[-1], "synthetic")
        self.assertEqual((d["schema_version"], d["simulator_version"]), ("2.0.0", SIMULATOR_VERSION))
        self.assertEqual(d["simulator_version"], "0.10.0")                   # J2.5.2-D (0.9.0 en J2.5.2-B, 0.8.0 en J2.5.2-A, 0.7.0 en J2.4.4-D ; D125 : 0.6.0 en J2.4.3-D)
        self.assertEqual((d["status"], d["termination"]["cause"]), (STATUS_COMPLETED, CAUSE_PLAN_COMPLETED))
        self.assertEqual(d["expected_messages_total"], 7 * 962)
        s = d["synthetic"]
        self.assertEqual(list(s), ["generator", "generator_version", "seed", "seed_origin", "seed_derivation",
                                   "patients_count", "python_version", "data_notice", "population", "patients"])
        self.assertEqual((s["generator"], s["generator_version"], s["seed"], s["seed_origin"], s["patients_count"]),
                         ("smart-hospital-synthetic", GENERATOR_VERSION, SEED, "user", 7))
        self.assertIn("non cliniques", s["data_notice"])
        self.assertIn("smart-hospital-synthetic/1/{usage}/{seed}/{k_s}", s["seed_derivation"])
        self.assertEqual(s["population"], json.loads(json.dumps(dataclasses.asdict(DEFAULT_POPULATION))))
        self.assertEqual([p["device_id"] for p in s["patients"]], [f"MON-{500 + k}" for k in range(1, 8)])
        self.assertEqual(s["patients"][0], json.loads(json.dumps({**generator.describe()["patients"][0],
                                                                   "profile_source": "drawn"})))
        self.assertEqual(json.loads(json.dumps(s["patients"][2]["profile"])),
                         json.loads(json.dumps(draw_profile(SEED, 3).to_dict())))

    def test_imposed_profile_and_generated_seed_origin(self):
        imposed = dataclasses.replace(draw_profile(SEED, 2), hr_mean=140.0)
        generator = SyntheticGenerator(3, SEED, profiles={2: imposed})
        manifest, _, _ = run_synthetic(generator=generator, synthetic_seed_origin="generated")
        s = manifest.to_dict()["synthetic"]
        self.assertEqual(s["seed_origin"], "generated")
        self.assertEqual([p["profile_source"] for p in s["patients"]], ["drawn", "imposed", "drawn"])
        self.assertEqual(s["patients"][1]["profile"]["hr_mean"], 140.0)

    # -- T-SYN-25 ------------------------------------------------------------------------------
    @unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
    def test_replay_manifest_only_adds_synthetic_null(self):
        rec = support.recordings()
        assign = resolve(rec, load_assignments(support.REFERENCE_DIR))
        runner = ReplayRunner(rec, assign, support.RecordingPublisher(), support.audited_integrity(), speed=1.0,
                              test_mode=False, clock=support.FakeClock(), max_ticks=3)
        d = runner.run().to_dict()
        self.assertEqual(list(d)[-1], "synthetic")
        self.assertIsNone(d["synthetic"])
        self.assertEqual(d["mode"], "replay")
        self.assertEqual(d["source"]["sha256"], support.audited_integrity().sha256)
        self.assertEqual(d["replay_selection"]["strategy"], "all")


if __name__ == "__main__":
    unittest.main()
