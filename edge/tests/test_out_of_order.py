"""Désordre (D153) : déterminé par sequence seulement, dans le contexte (run_id, device_id)."""
from __future__ import annotations

import unittest

from edge.models import Event, Status
from edge.processor import EdgeProcessor
from edge.tests import fixtures
from edge.tests.streams import feed, message, received


class OutOfOrderTest(unittest.TestCase):
    def test_reversed_block(self):
        p = EdgeProcessor()
        results = feed(p, [0, 5, 4, 3, 2, 1])
        self.assertEqual(results[1].events, (Event.SEQUENCE_GAP,))
        for r in results[2:]:
            self.assertEqual(r.events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP))
        self.assertTrue(results[-1].gap_closed)
        self.assertEqual((p.counters.out_of_order, p.counters.recovered_sequences, p.counters.gaps_closed), (4, 4, 1))
        self.assertEqual(p.missing_count(), 0)

    def test_interleaved_devices_do_not_disturb_each_other(self):
        p = EdgeProcessor()
        for s in range(5):
            feed(p, [s], device_id="MON-501")
            feed(p, [4 - s], device_id="MON-502")    # désordre sur MON-502 seulement
        self.assertEqual(p.open_gaps(fixtures.RUN_ID, "MON-501"), ())
        self.assertEqual(p.open_gaps(fixtures.RUN_ID, "MON-502"), ())   # 4,3,2,1,0 : trou initial 0..3 comblé
        self.assertEqual(p.counters.out_of_order, 4)
        self.assertEqual(p.counters.initial_gaps, 1)

    def test_event_time_is_not_used_to_order(self):
        # event_time incohérent avec la séquence : l'Edge ne s'en sert pas pour l'ordre (D93 : chronologie métier).
        p = EdgeProcessor()
        m1, m0 = message(1), message(0)
        m1["event_time"], m0["event_time"] = m0["event_time"], m1["event_time"]
        for m in (m0, m1):
            r = p.process(fixtures.topic_for(m), fixtures.payload(m), received_at=received(m))
            self.assertEqual((r.status, r.events), (Status.ACCEPTED, ()))
            self.assertEqual(r.message["event_time"], m["event_time"])    # transmis inchangé


if __name__ == "__main__":
    unittest.main()
