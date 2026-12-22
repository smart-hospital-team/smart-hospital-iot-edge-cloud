"""Suivi des séquences par contexte (run_id, device_id) (D48, D153) : trous, désordre, reprise."""
from __future__ import annotations

import unittest

from edge.models import Event, GapInterval, Status
from edge.processor import EdgeProcessor
from edge.sequence_tracker import SequenceTracker
from edge.tests.streams import OTHER_RUN_ID, feed

CTX = ("run", "MON-001")


class SequenceTrackerUnitTest(unittest.TestCase):
    def test_contains_and_register(self):
        t = SequenceTracker()
        self.assertFalse(t.contains(CTX, 0))
        self.assertEqual(t.register(CTX, 0).events, ())
        self.assertTrue(t.contains(CTX, 0))
        out = t.register(CTX, 4)
        self.assertEqual(out.events, (Event.SEQUENCE_GAP,))
        self.assertEqual(out.gap, GapInterval(1, 3))
        self.assertEqual(t.open_gaps(CTX), ((1, 3),))
        self.assertFalse(t.contains(CTX, 2))
        self.assertTrue(t.contains(CTX, 4))
        self.assertFalse(t.contains(CTX, 5))
        with self.assertRaises(ValueError):
            t.register(CTX, 4)

    def test_recovery_splits_interval(self):
        t = SequenceTracker()
        t.register(CTX, 0)
        t.register(CTX, 10)                       # trou 1..9
        out = t.register(CTX, 5)
        self.assertEqual(out.events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP))
        self.assertFalse(out.gap_closed)
        self.assertEqual(t.open_gaps(CTX), ((1, 4), (6, 9)))
        t.register(CTX, 1)
        t.register(CTX, 9)
        self.assertEqual(t.open_gaps(CTX), ((2, 4), (6, 8)))
        self.assertEqual(t.missing_count(), 6)
        for s, closes in ((2, False), (3, False), (6, False), (7, False), (8, True), (4, True)):
            with self.subTest(sequence=s):
                self.assertEqual(t.register(CTX, s).gap_closed, closes)
        self.assertEqual(t.open_gaps(CTX), ())
        self.assertEqual(t.highest(CTX), 10)

    def test_several_gaps_stay_sorted(self):
        t = SequenceTracker()
        for s in (0, 3, 7, 20):
            t.register(CTX, s)
        self.assertEqual(t.open_gaps(CTX), ((1, 2), (4, 6), (8, 19)))
        t.register(CTX, 5)
        self.assertEqual(t.open_gaps(CTX), ((1, 2), (4, 4), (6, 6), (8, 19)))

    def test_initial_gap(self):
        t = SequenceTracker()
        out = t.register(CTX, 3)
        self.assertEqual(out.gap, GapInterval(0, 2, initial=True))
        self.assertEqual(t.register(CTX, 5).gap, GapInterval(4, 4, initial=False))

    def test_forget_run_returns_open_gaps(self):
        t = SequenceTracker()
        t.register(("r1", "MON-001"), 2)
        t.register(("r1", "MON-002"), 0)
        t.register(("r2", "MON-001"), 0)
        self.assertEqual(t.forget_run("r1"), {("r1", "MON-001"): ((0, 1),), ("r1", "MON-002"): ()})
        self.assertEqual(t.contexts(), (("r2", "MON-001"),))


class SequenceScenarioTest(unittest.TestCase):
    """Scénarios du brief J2.5.1-B, § B2, sur EdgeProcessor."""

    def run_sequences(self, sequences, **kwargs):
        processor = EdgeProcessor()
        return processor, feed(processor, sequences, **kwargs)

    def test_in_order_0_1_2_3(self):
        p, results = self.run_sequences([0, 1, 2, 3])
        self.assertEqual([r.status for r in results], [Status.ACCEPTED] * 4)
        self.assertTrue(all(r.events == () for r in results))
        self.assertEqual(p.counters.gaps_detected, 0)
        self.assertEqual(p.missing_count(), 0)

    def test_gap_0_1_3(self):
        p, results = self.run_sequences([0, 1, 3])
        self.assertEqual(results[2].events, (Event.SEQUENCE_GAP,))
        self.assertEqual(results[2].gap, GapInterval(2, 2))
        self.assertEqual(p.open_gaps(results[0].run_id, "MON-501"), ((2, 2),))
        self.assertEqual((p.counters.gaps_detected, p.counters.missing_sequences_detected), (1, 1))
        self.assertEqual(p.counters.recovered_sequences, 0)    # aucune perte déclarée : le trou reste ouvert

    def test_swap_0_2_1(self):
        p, results = self.run_sequences([0, 2, 1])
        self.assertEqual(results[1].events, (Event.SEQUENCE_GAP,))
        self.assertEqual(results[2].events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP))
        self.assertTrue(results[2].gap_closed)
        self.assertEqual(p.missing_count(), 0)
        self.assertEqual((p.counters.out_of_order, p.counters.recovered_sequences, p.counters.gaps_closed), (1, 1, 1))

    def test_0_3_1_2(self):
        p, results = self.run_sequences([0, 3, 1, 2])
        self.assertEqual(results[1].gap, GapInterval(1, 2))
        self.assertEqual(results[2].events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP))
        self.assertFalse(results[2].gap_closed)
        self.assertEqual(results[3].events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP))
        self.assertTrue(results[3].gap_closed)
        self.assertEqual(p.counters.as_dict()["out_of_order"], 2)
        self.assertEqual(p.missing_count(), 0)

    def test_repeated_sequence_is_duplicate_and_does_not_change_state(self):
        p, results = self.run_sequences([0, 1, 1, 1, 2])
        self.assertEqual([r.status for r in results],
                         [Status.ACCEPTED, Status.ACCEPTED, Status.DUPLICATE, Status.DUPLICATE, Status.ACCEPTED])
        self.assertEqual(results[4].events, ())
        self.assertEqual(p.counters.duplicates, 2)

    def test_run_change_is_a_new_context(self):
        p = EdgeProcessor()
        feed(p, [0, 1, 2])
        results = feed(p, [0, 1], run_id=OTHER_RUN_ID)
        self.assertEqual([r.status for r in results], [Status.ACCEPTED, Status.ACCEPTED])
        self.assertTrue(all(r.events == () for r in results))
        self.assertEqual(p.counters.duplicates, 0)

    def test_device_change_is_a_new_context(self):
        p = EdgeProcessor()
        feed(p, [0, 1, 2], device_id="MON-501")
        results = feed(p, [0, 2], device_id="MON-502")
        self.assertEqual(results[0].events, ())
        self.assertEqual(results[1].gap, GapInterval(1, 1))
        self.assertEqual(p.open_gaps(results[0].run_id, "MON-501"), ())

    def test_resume_after_interruption_in_same_edge(self):
        # Coupure du flux (aucun message de 3 à 9), puis reprise : un trou ouvert, jamais déclaré perdu.
        p, results = self.run_sequences([0, 1, 2, 10, 11])
        self.assertEqual(results[3].gap, GapInterval(3, 9))
        self.assertEqual(p.missing_count(), 7)
        late = feed(p, [5])
        self.assertEqual(late[0].events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP))
        self.assertEqual(p.open_gaps(results[0].run_id, "MON-501"), ((3, 4), (6, 9)))

    def test_edge_restart_starts_with_initial_gap(self):
        # Redémarrage de l'Edge : état en mémoire perdu (D153). Le premier message reçu à s > 0 ouvre un trou initial.
        before = EdgeProcessor()
        feed(before, [0, 1, 2, 3])
        after = EdgeProcessor()
        results = feed(after, [2, 3, 4])
        self.assertEqual(results[0].status, Status.ACCEPTED)       # renvoi accepté de nouveau : aval (E-Q15 a)
        self.assertEqual(results[0].gap, GapInterval(0, 1, initial=True))
        self.assertEqual(after.counters.initial_gaps, 1)


if __name__ == "__main__":
    unittest.main()
