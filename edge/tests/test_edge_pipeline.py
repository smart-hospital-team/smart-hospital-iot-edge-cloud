"""Pipeline EdgeProcessor (D153) : un message invalide ne modifie aucun état ; résultats et compteurs."""
from __future__ import annotations

import hashlib
import random
import unittest

from edge.models import DuplicateCheck, Event, Reason, Status
from edge.processor import EdgeProcessor
from edge.tests import fixtures
from edge.tests.streams import feed, message, received


def submit(p, m, raw=None, topic=None):
    return p.process(topic or fixtures.topic_for(m), raw if raw is not None else fixtures.payload(m),
                     received_at=received(m))


class PipelineTest(unittest.TestCase):
    def test_invalid_messages_change_no_state(self):
        p = EdgeProcessor()
        feed(p, [0])
        bad = message(5)
        bad["vitals"]["hr_bpm"] = "66"                                  # type invalide
        submit(p, bad)
        submit(p, message(5), topic=fixtures.topic_for("MON-777"))      # incohérence topic / device_id
        submit(p, message(5), raw=b'{"sequence":5,"sequence":5}')       # clé dupliquée
        dated = message(5)
        dated["event_time"] = "2026-02-30T10:00:00.000Z"                # date impossible
        submit(p, dated)
        self.assertEqual(p.counters.rejected, 4)
        self.assertEqual(p.missing_count(), 0)                          # aucun trou ouvert par les rejets
        self.assertEqual(p.open_gaps(fixtures.RUN_ID, "MON-501"), ())
        r = submit(p, message(1))
        self.assertEqual((r.status, r.events), (Status.ACCEPTED, ()))
        self.assertEqual(submit(p, message(5)).gap.first, 2)            # 5 n'avait jamais été accepté

    def test_rejected_result_keeps_original_payload_and_topic(self):
        p = EdgeProcessor()
        raw = b"\xff\xfe not utf-8"
        r = p.process("smart-hospital/v2/devices/MON-501/vitals", raw, received_at=received(message(0)))
        self.assertEqual((r.status, r.reason), (Status.REJECTED, Reason.INVALID_ENCODING))
        self.assertEqual(r.payload, raw)
        self.assertEqual(r.topic, "smart-hospital/v2/devices/MON-501/vitals")
        self.assertEqual(r.payload_sha256, hashlib.sha256(raw).hexdigest())
        self.assertIsNone(r.message_id)
        self.assertEqual(p.counters.rejected_by_reason[Reason.INVALID_ENCODING], 1)

    def test_accepted_result_fields(self):
        p = EdgeProcessor()
        m = message(0)
        raw = fixtures.payload(m)
        r = submit(p, m)
        self.assertEqual(r.payload, raw)
        self.assertEqual(r.payload_sha256, hashlib.sha256(raw).hexdigest())
        self.assertEqual((r.message_id, r.run_id, r.device_id, r.sequence),
                         (m["message_id"], m["run_id"], "MON-501", 0))
        self.assertEqual(r.message, m)
        self.assertEqual(r.received_at, received(m))
        self.assertAlmostEqual(r.latency_ms, 10.0, places=3)

    def test_str_payload_is_encoded(self):
        p = EdgeProcessor()
        m = message(0)
        r = p.process(fixtures.topic_for(m), fixtures.payload(m).decode("utf-8"), received_at=received(m))
        self.assertEqual((r.status, r.payload), (Status.ACCEPTED, fixtures.payload(m)))

    def test_counter_invariant_on_mixed_stream(self):
        p = EdgeProcessor()
        rng = random.Random(20261221)
        sent = []
        for device in ("MON-501", "MON-502", "MON-503"):
            sequences = [s for s in range(60) if s % 17 != 9]      # quelques pertes
            rng.shuffle(sequences)
            sent += [(device, s) for s in sequences]
        sent += sent[:25]                                           # doublons
        rng.shuffle(sent)
        for device, s in sent:
            submit(p, message(s, device_id=device))
        submit(p, message(0), raw=b"{}")
        c = p.counters
        self.assertEqual(c.received, c.accepted + c.rejected + c.duplicates + c.message_id_collisions)
        self.assertEqual((c.accepted, c.duplicates, c.rejected), (3 * 57, 25, 1))
        self.assertEqual(c.duplicates_by_check[DuplicateCheck.IDENTICAL_BYTES], 25)
        self.assertEqual(c.recovered_sequences, c.out_of_order)
        self.assertEqual(c.missing_sequences_detected - c.recovered_sequences, p.missing_count())
        self.assertEqual(p.missing_count(), 3 * 3)                  # séquences 9, 26, 43 de chaque appareil
        self.assertEqual(set(c.as_dict()), {
            "received", "accepted", "rejected", "rejected_by_reason", "duplicates", "duplicates_by_check",
            "message_id_collisions", "gaps_detected", "initial_gaps", "missing_sequences_detected",
            "recovered_sequences", "gaps_closed", "out_of_order", "late_messages"})

    def test_statuses_and_events_are_stable(self):
        self.assertEqual({s.value for s in Status}, {"accepted", "duplicate", "message_id_collision", "rejected"})
        self.assertEqual({e.value for e in Event}, {"sequence_gap", "out_of_order", "recovered_gap", "late_message"})


if __name__ == "__main__":
    unittest.main()
