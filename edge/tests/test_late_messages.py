"""Retard (D153) : latence received_at − sent_time ; seuil configurable, désactivé par défaut (E-Q17 ouvert)."""
from __future__ import annotations

import unittest
from datetime import timedelta

from edge.config import DEFAULT_LATE_THRESHOLD_MS
from edge.models import Event, Status
from edge.processor import EdgeProcessor
from edge.tests import fixtures
from edge.tests.streams import START, iso, message, received


def submit(p, m, latency_ms):
    return p.process(fixtures.topic_for(m), fixtures.payload(m), received_at=received(m, latency_ms))


class LateMessageTest(unittest.TestCase):
    def test_disabled_by_default(self):
        self.assertIsNone(DEFAULT_LATE_THRESHOLD_MS)
        p = EdgeProcessor()
        r = submit(p, message(0), latency_ms=3_600_000)
        self.assertEqual(r.events, ())
        self.assertAlmostEqual(r.latency_ms, 3_600_000, places=3)
        self.assertEqual(p.counters.late_messages, 0)

    def test_threshold(self):
        p = EdgeProcessor(late_threshold_ms=500)
        on_time, at_limit, late = (submit(p, message(s), lat) for s, lat in ((0, 499), (1, 500), (2, 501)))
        self.assertEqual((on_time.events, at_limit.events), ((), ()))
        self.assertEqual(late.events, (Event.LATE_MESSAGE,))
        self.assertEqual(p.counters.late_messages, 1)

    def test_late_and_out_of_order_are_cumulative(self):
        p = EdgeProcessor(late_threshold_ms=500)
        submit(p, message(0), 10)
        submit(p, message(2), 10)
        r = submit(p, message(1), 2_000)
        self.assertEqual(r.events, (Event.OUT_OF_ORDER, Event.RECOVERED_GAP, Event.LATE_MESSAGE))
        self.assertEqual(r.status, Status.ACCEPTED)

    def test_latency_uses_sent_time_not_event_time(self):
        # Vitesse ≠ 1 : event_time peut être très éloigné du temps réel ; seul sent_time sert à la latence.
        p = EdgeProcessor(late_threshold_ms=500)
        m = message(0)
        m["event_time"] = iso(START - timedelta(days=30))
        r = submit(p, m, 20)
        self.assertEqual(r.events, ())
        self.assertAlmostEqual(r.latency_ms, 20, places=3)

    def test_negative_latency_reported_as_is(self):
        p = EdgeProcessor(late_threshold_ms=500)
        r = submit(p, message(0), -40)        # horloges décalées : signalé tel quel, jamais corrigé
        self.assertAlmostEqual(r.latency_ms, -40, places=3)
        self.assertEqual(r.events, ())

    def test_duplicate_is_never_late(self):
        p = EdgeProcessor(late_threshold_ms=500)
        submit(p, message(0), 10)
        r = submit(p, message(0), 10_000)
        self.assertEqual((r.status, r.events), (Status.DUPLICATE, ()))
        self.assertEqual(p.counters.late_messages, 0)

    def test_default_clock_used_when_no_reception_time(self):
        p = EdgeProcessor(clock=lambda: START + timedelta(seconds=1))
        m = message(0)
        r = p.process(fixtures.topic_for(m), fixtures.payload(m))
        self.assertEqual(r.received_at, START + timedelta(seconds=1))
        self.assertAlmostEqual(r.latency_ms, 995, places=3)


if __name__ == "__main__":
    unittest.main()
