"""Construction des messages : contrat 2.0.0 (D89 à D91), schéma officiel (jsonschema Draft 2020-12), fidélité à la source."""
from __future__ import annotations

import json
import unittest
import uuid
from datetime import datetime, timedelta, timezone

import support
from simulator.contract import (NAMESPACE_MESSAGE_ID, RunContext, build_message, event_time, format_utc_ms,
                                message_id, new_run_id, parse_utc_ms, serialize, topic_for, truncate_to_ms)
from simulator.reference import load_assignments

VITAL_KEYS = ("hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct")


class ContractPrimitivesTest(unittest.TestCase):
    def test_namespace_constant(self):
        self.assertEqual(uuid.uuid5(uuid.NAMESPACE_URL, "urn:smart-hospital:message-id"), NAMESPACE_MESSAGE_ID)

    def test_message_id_vectors_from_contract(self):
        vectors = [("MON-023", 0, "86e55fe4-073c-5543-a424-66080b0c1c06"),
                   ("MON-023", 1, "505dc73a-2a70-5c5d-8f5f-a84a895afbff"),
                   ("MON-019", 0, "01972203-cd6e-5ab1-98ab-a9c4cc736da1"),
                   ("MON-013", 63, "a76cc708-8588-524f-b876-4e1238fcc701"),
                   ("MON-001", 480, "67d8f557-fd7b-5341-93f6-a99110d4a204")]
        for device_id, seq, expected in vectors:
            self.assertEqual(message_id(support.EXAMPLE_RUN_ID, device_id, seq), expected)

    def test_run_id_is_canonical_uuid4_and_unique(self):
        ids = {new_run_id() for _ in range(200)}
        self.assertEqual(len(ids), 200)
        for rid in ids:
            self.assertEqual(uuid.UUID(rid).version, 4)
            self.assertEqual(str(uuid.UUID(rid)), rid)

    def test_time_formatting(self):
        dt = datetime(2026, 12, 17, 10, 0, 0, 123987, tzinfo=timezone.utc)
        self.assertEqual(format_utc_ms(dt), "2026-12-17T10:00:00.123Z")
        self.assertEqual(truncate_to_ms(dt).microsecond, 123000)
        self.assertEqual(parse_utc_ms("2026-12-17T10:00:00.123Z"), truncate_to_ms(dt))
        with self.assertRaises(ValueError):
            format_utc_ms(datetime(2026, 12, 17, 10, 0, 0))                                   # sans fuseau
        with self.assertRaises(ValueError):
            format_utc_ms(datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone(timedelta(hours=1))))

    def test_run_context_guards(self):
        with self.assertRaises(ValueError):
            RunContext(support.EXAMPLE_RUN_ID, datetime(2026, 1, 1, 0, 0, 0, 1500, tzinfo=timezone.utc), 1.0)
        with self.assertRaises(ValueError):
            RunContext("86e55fe4-073c-5543-a424-66080b0c1c06", support.EXAMPLE_REPLAY_START, 1.0)  # v5, pas v4

    def test_event_time_ignores_speed_and_time_s(self):
        self.assertEqual(event_time(support.EXAMPLE_REPLAY_START, 0), support.EXAMPLE_REPLAY_START)
        self.assertEqual(event_time(support.EXAMPLE_REPLAY_START, 63) - support.EXAMPLE_REPLAY_START,
                         timedelta(seconds=63))

    def test_topics_isolation(self):
        # D92 : segment de version v2 (le V1 publiait sous .../v1/...).
        self.assertEqual(topic_for("MON-001", test_mode=False), "smart-hospital/v2/devices/MON-001/vitals")
        self.assertEqual(topic_for("MON-001", test_mode=True), "smart-hospital-test/v2/devices/MON-001/vitals")
        self.assertFalse(topic_for("MON-001", test_mode=True).startswith("smart-hospital/"))

    def test_serialize_refuses_nan(self):
        with self.assertRaises(ValueError):
            serialize({"simulation": {"speed": float("nan")}})   # replay.speed est devenu simulation.speed (D90)


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class MessagesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.validator = support.schema_validator()
        cls.rec = support.recordings()
        cls.assign = load_assignments(support.REFERENCE_DIR)
        cls.ctx = RunContext(support.EXAMPLE_RUN_ID, support.EXAMPLE_REPLAY_START, 1.0)

    def errors(self, instance) -> list[str]:
        return [e.message for e in self.validator.iter_errors(instance)]

    def test_contract_examples_reproduced_byte_for_byte(self):
        # Contrat 2.0.0 : 7 exemples (§ 9), dont 5 Replay, reconstruits ici à l'octet près, et 2
        # Synthetic, sans constructeur avant J2.4.3 (vérifiés par test_contract_v2).
        examples = support.contract_examples()
        self.assertEqual(len(examples), 7)
        replay = [ex for ex in examples if ex["source"]["kind"] == "replay"]
        self.assertEqual(len(replay), 5)
        for ex in examples:
            with self.subTest(patient=ex["patient_id"], tick=ex["simulation"]["tick"]):
                self.assertEqual(self.errors(ex), [])
        for ex in replay:
            with self.subTest(patient=ex["patient_id"], tick=ex["simulation"]["tick"]):
                sample = self.rec[ex["patient_id"]][ex["source"]["sample_index"]]
                ctx = RunContext(ex["run_id"], support.EXAMPLE_REPLAY_START, ex["simulation"]["speed"])
                built = build_message(ctx, ex["device_id"], sample, ex["sequence"], tick=ex["simulation"]["tick"],
                                      sent_time=parse_utc_ms(ex["sent_time"]))
                self.assertEqual(serialize(built), support.compact(ex))

    def test_all_25493_messages_valid_and_faithful(self):
        raw_lines = support.NUMERICS_CSV.read_text(encoding="ascii").splitlines()
        count, ids = 0, set()
        for pid, samples in self.rec.items():
            device_id = self.assign[pid].device_id
            for sample in samples:
                sent = event_time(self.ctx.replay_start, sample.sample_index) + timedelta(milliseconds=4)
                payload = serialize(build_message(self.ctx, device_id, sample, sample.sample_index,
                                                  tick=sample.sample_index, sent_time=sent))   # passage unique
                msg = json.loads(payload)
                self.assertEqual(self.errors(msg), [], (pid, sample.sample_index))
                vitals_segment = payload.split(b'"vitals":{', 1)[1].split(b"}", 1)[0]
                self.assertNotIn(b".", vitals_segment)  # entiers JSON : jamais "93.0"
                # Fidélité : relecture indépendante de la ligne brute citée par source.line.
                r_pid, r_time, *r_vitals = raw_lines[msg["source"]["line"] - 1].split(",")
                self.assertEqual((msg["patient_id"], msg["source"]["time_s"]), (r_pid, int(r_time)))
                expected = [None if v == "" else int(float(v)) for v in r_vitals]
                self.assertEqual([msg["vitals"][k] for k in VITAL_KEYS], expected)
                self.assertEqual(msg["sequence"], msg["source"]["sample_index"])
                self.assertEqual(msg["simulation"]["tick"], msg["source"]["sample_index"])      # D91, passage unique
                self.assertEqual(msg["source"]["kind"], "replay")                               # D90
                self.assertEqual(parse_utc_ms(msg["event_time"]),
                                 self.ctx.replay_start + timedelta(seconds=msg["simulation"]["tick"]))
                ids.add(msg["message_id"])
                count += 1
        self.assertEqual(count, 25_493)
        self.assertEqual(len(ids), 25_493)

    def test_official_validator_rejects_contract_violations(self):
        base = json.loads(serialize(build_message(self.ctx, "MON-023", self.rec["Patient_23"][0], 0, tick=0,
                                                  sent_time=support.EXAMPLE_REPLAY_START)))

        def mutated(path: str, value):
            msg = json.loads(json.dumps(base))
            *parents, leaf = path.split(".")
            target = msg
            for p in parents:
                target = target[p]
            if value is KeyError:
                del target[leaf]
            else:
                target[leaf] = value
            return msg

        self.assertEqual(self.errors(base), [])
        accepted = [("source.time_s", -1), ("vitals.resp_rpm", 0), ("vitals.hr_bpm", None),
                    ("vitals.spo2_pct", 101), ("source.sample_index", 10_000), ("simulation.tick", 10_000)]
        for path, value in accepted:
            with self.subTest(accepted=path):
                self.assertEqual(self.errors(mutated(path, value)), [])
        rejected = [("vitals.spo2_pct", KeyError), ("patient_id", KeyError), ("run_id", KeyError),
                    # D90 : l'ancien bloc replay est refusé ; ses mutations portent désormais sur simulation.
                    ("replay", {"speed": 1.0}), ("simulation.loop", 0), ("simulation.run_id", support.EXAMPLE_RUN_ID),
                    ("age", 88), ("schema_version", "1.0.1"), ("schema_version", "1.0.0"), ("vitals.hr_bpm", "94"),
                    ("vitals.hr_bpm", 94.5), ("vitals.hr_bpm", True), ("sequence", -1), ("simulation.speed", 0),
                    ("simulation.tick", -1), ("simulation", KeyError), ("source.kind", KeyError),
                    ("source.generator", "smart-hospital-synthetic"),
                    ("source.dataset", "OTHER"), ("source.line", 1),
                    ("event_time", "2026-12-17T10:00:00+00:00"), ("sent_time", "2026-12-17T10:00:00.000000Z"),
                    ("message_id", str(uuid.uuid4())), ("run_id", "run-20261216-100000"),
                    ("device_id", "MON-1"), ("patient_id", "Patient_01")]
        for path, value in rejected:
            with self.subTest(rejected=path, value=value):
                self.assertNotEqual(self.errors(mutated(path, value)), [])


if __name__ == "__main__":
    unittest.main()
