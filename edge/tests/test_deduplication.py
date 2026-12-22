"""Déduplication par message_id (D56, D153) et identité UUIDv5 (D42)."""
from __future__ import annotations

import json
import unittest

from edge.checker import MessageChecker
from edge.deduplication import differing_fields
from edge.identity import expected_message_id
from edge.models import DuplicateCheck, Reason, Stage, Status
from edge.processor import EdgeProcessor
from edge.tests import fixtures
from edge.tests.streams import OTHER_RUN_ID, contract_message_id, feed, message, received


def submit(processor, m, raw=None):
    return processor.process(fixtures.topic_for(m), raw if raw is not None else fixtures.payload(m),
                             received_at=received(m))


class IdentityTest(unittest.TestCase):
    def test_contract_vectors(self):
        # Contrat 2.0.0, § 5 : vecteurs de message_id.
        run = fixtures.RUN_ID
        self.assertEqual(expected_message_id(run, "MON-023", 0), "86e55fe4-073c-5543-a424-66080b0c1c06")
        self.assertEqual(expected_message_id(run, "MON-023", 1), "505dc73a-2a70-5c5d-8f5f-a84a895afbff")
        self.assertEqual(expected_message_id(run, "MON-019", 0), "01972203-cd6e-5ab1-98ab-a9c4cc736da1")
        self.assertEqual(expected_message_id(run, "MON-013", 63), "a76cc708-8588-524f-b876-4e1238fcc701")
        self.assertEqual(expected_message_id(run, "MON-013", 63), contract_message_id(run, "MON-013", 63))

    def test_contract_examples_are_consistent(self):
        checker = MessageChecker()
        for m in (fixtures.replay(), fixtures.replay_partial(), fixtures.replay_time_negative(), fixtures.synthetic()):
            with self.subTest(device=m["device_id"]):
                self.assertTrue(checker.check(fixtures.topic_for(m), fixtures.payload(m)).accepted)

    def test_mismatch_rejected_at_consistency_stage(self):
        m = message(3)
        m["message_id"] = contract_message_id(m["run_id"], m["device_id"], 4)   # identifiant d'une autre séquence
        decision = MessageChecker().check(fixtures.topic_for(m), fixtures.payload(m))
        self.assertEqual(decision.reason, Reason.MESSAGE_ID_MISMATCH)
        self.assertEqual(decision.rejection.stage, Stage.CONSISTENCY)
        self.assertEqual(decision.rejection.path, "message_id")

    def test_topic_mismatch_reported_before_identity(self):
        m = message(3)
        m["message_id"] = contract_message_id(m["run_id"], m["device_id"], 4)
        decision = MessageChecker().check(fixtures.topic_for("MON-502"), fixtures.payload(m))
        self.assertEqual(decision.reason, Reason.TOPIC_DEVICE_MISMATCH)


class DeduplicationTest(unittest.TestCase):
    def test_first_message_accepted(self):
        p = EdgeProcessor()
        r = submit(p, message(0))
        self.assertEqual(r.status, Status.ACCEPTED)
        self.assertIsNone(r.duplicate_check)

    def test_exact_duplicate(self):
        p = EdgeProcessor()
        m = message(0)
        first, second = submit(p, m), submit(p, m)
        self.assertEqual(second.status, Status.DUPLICATE)
        self.assertEqual(second.duplicate_check, DuplicateCheck.IDENTICAL_BYTES)
        self.assertEqual(second.message_id, first.message_id)
        self.assertEqual(second.payload, first.payload)          # charge utile conservée (E-Q18 ouverte)
        self.assertEqual(p.counters.duplicates_by_check[DuplicateCheck.IDENTICAL_BYTES], 1)

    def test_same_message_id_different_payload_is_a_collision(self):
        p = EdgeProcessor()
        m = message(0)
        submit(p, m)
        altered = message(0)
        altered["vitals"]["hr_bpm"] = 150
        r = submit(p, altered)
        self.assertEqual(r.status, Status.MESSAGE_ID_COLLISION)
        self.assertEqual(r.differing_fields, ("vitals.hr_bpm",))
        self.assertEqual(p.counters.message_id_collisions, 1)
        self.assertEqual(p.counters.duplicates, 0)               # pas un doublon bénin

    def test_rebuilt_message_with_new_sent_time_is_characterized(self):
        # D42 : un message reconstruit garde son message_id ; son sent_time diffère. L'Edge le caractérise.
        p = EdgeProcessor()
        submit(p, message(0))
        r = submit(p, message(0, sent_delay_ms=900))
        self.assertEqual(r.status, Status.MESSAGE_ID_COLLISION)
        self.assertEqual(r.differing_fields, ("sent_time",))

    def test_same_content_different_serialization(self):
        p = EdgeProcessor()
        m = message(0)
        submit(p, m)
        reordered = json.dumps(dict(reversed(list(m.items()))), indent=1).encode("utf-8")
        r = submit(p, m, raw=reordered)
        self.assertEqual(r.status, Status.DUPLICATE)
        self.assertEqual(r.duplicate_check, DuplicateCheck.IDENTICAL_CONTENT)
        self.assertEqual(r.payload, reordered)

    def test_number_type_counts(self):
        self.assertEqual(differing_fields({"simulation": {"speed": 1.0}}, {"simulation": {"speed": 1}}),
                         ("simulation.speed",))
        self.assertEqual(differing_fields({"a": None}, {}), ("a",))
        self.assertEqual(differing_fields({"a": {"b": 1}}, {"a": {"b": 1}}), ())

    def test_different_message_id_identical_payload_rejected(self):
        # Seul message_id change : il ne correspond plus à (run, appareil, séquence). Rejet, aucun état modifié.
        p = EdgeProcessor()
        m = message(0)
        submit(p, m)
        forged = message(0)
        forged["message_id"] = contract_message_id(m["run_id"], m["device_id"], 99)
        r = submit(p, forged)
        self.assertEqual((r.status, r.reason), (Status.REJECTED, Reason.MESSAGE_ID_MISMATCH))
        self.assertEqual(submit(p, message(1)).events, ())

    def test_identical_vitals_on_new_sequence_are_not_duplicates(self):
        p = EdgeProcessor()
        results = feed(p, [0, 1, 2])           # mêmes mesures (exemple § 9.5) à chaque séquence
        self.assertEqual([r.status for r in results], [Status.ACCEPTED] * 3)
        self.assertEqual(len({r.message_id for r in results}), 3)

    def test_two_runs_same_sequence(self):
        p = EdgeProcessor()
        a, b = submit(p, message(0)), submit(p, message(0, run_id=OTHER_RUN_ID))
        self.assertEqual((a.status, b.status), (Status.ACCEPTED, Status.ACCEPTED))
        self.assertNotEqual(a.message_id, b.message_id)

    def test_two_devices_same_sequence(self):
        p = EdgeProcessor()
        a, b = submit(p, message(0, device_id="MON-501")), submit(p, message(0, device_id="MON-502"))
        self.assertEqual((a.status, b.status), (Status.ACCEPTED, Status.ACCEPTED))

    def test_restart_forgets_and_reaccepts(self):
        m = message(0)
        submit(EdgeProcessor(), m)
        r = submit(EdgeProcessor(), m)        # nouvelle instance : état en mémoire perdu (D153, E-Q15 a)
        self.assertEqual(r.status, Status.ACCEPTED)

    def test_end_of_run_forget_run(self):
        p = EdgeProcessor()
        feed(p, [0, 2])
        submit(p, message(0, run_id=OTHER_RUN_ID))
        dropped = p.forget_run(fixtures.RUN_ID)
        self.assertEqual(dropped, {(fixtures.RUN_ID, "MON-501"): ((1, 1),)})
        self.assertEqual(submit(p, message(0)).status, Status.ACCEPTED)            # run oublié : nouveau contexte
        self.assertEqual(submit(p, message(0, run_id=OTHER_RUN_ID)).status, Status.DUPLICATE)   # autre run intact

    def test_window_bounds_payload_verification(self):
        p = EdgeProcessor(duplicate_window=2)
        feed(p, [0, 1, 2])
        old = submit(p, message(0))
        self.assertEqual((old.status, old.duplicate_check), (Status.DUPLICATE, DuplicateCheck.UNVERIFIED))
        altered = message(0)
        altered["vitals"]["hr_bpm"] = 150
        self.assertEqual(submit(p, altered).duplicate_check, DuplicateCheck.UNVERIFIED)   # limite documentée
        self.assertEqual(submit(p, message(2)).duplicate_check, DuplicateCheck.IDENTICAL_BYTES)

    def test_window_zero_and_negative(self):
        p = EdgeProcessor(duplicate_window=0)
        feed(p, [0])
        self.assertEqual(submit(p, message(0)).duplicate_check, DuplicateCheck.UNVERIFIED)
        with self.assertRaises(ValueError):
            EdgeProcessor(duplicate_window=-1)

    def test_duplicate_does_not_change_sequence_state(self):
        p = EdgeProcessor()
        feed(p, [0, 3])
        before = (p.open_gaps(fixtures.RUN_ID, "MON-501"), p.counters.gaps_detected)
        submit(p, message(3))
        altered = message(3)
        altered["vitals"]["hr_bpm"] = 1
        submit(p, altered)
        self.assertEqual((p.open_gaps(fixtures.RUN_ID, "MON-501"), p.counters.gaps_detected), before)
        self.assertEqual(submit(p, message(3)).duplicate_check, DuplicateCheck.IDENTICAL_BYTES)  # original retenu


if __name__ == "__main__":
    unittest.main()
