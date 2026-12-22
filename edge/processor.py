"""Traitement Edge d'un message reçu (J2.5.1-B, D153) : contrôles de J2.5.1-A, puis déduplication et séquences.

Ordre :
1. MessageChecker (sans état) : topic, décodage, contrat, cohérence et identité. En cas d'échec, statut
   « rejected » : aucun état n'est modifié.
2. Séquence déjà acceptée dans le contexte (run_id, device_id) : « duplicate » (octets ou contenu identiques, ou
   non vérifiable hors fenêtre), ou « message_id_collision » (contenu différent). Aucun état n'est modifié.
3. Sinon, « accepted », avec les événements cumulables sequence_gap, out_of_order, recovered_gap et, si un seuil
   est configuré, late_message.

Chaque résultat conserve la charge utile originale et le topic : l'Edge ne supprime rien (E-Q18, ouverte).
Pas de réseau, pas de délai d'attente, pas de perte déclarée. L'état est en mémoire seulement (E-Q15, option a).
"""
from __future__ import annotations

import hashlib
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

from edge.checker import MessageChecker
from edge.config import DEFAULT_DUPLICATE_WINDOW, DEFAULT_LATE_THRESHOLD_MS
from edge.deduplication import DuplicateWindow
from edge.models import EdgeResult, Event, Status
from edge.sequence_tracker import Context, SequenceTracker
from edge.validator import parse_contract_time


@dataclass
class EdgeCounters:
    """Compteurs de l'Edge, distincts des compteurs de scénario de D147.

    Invariant : received = accepted + rejected + duplicates + message_id_collisions.
    """

    received: int = 0
    accepted: int = 0
    rejected: int = 0
    rejected_by_reason: Counter = field(default_factory=Counter)
    duplicates: int = 0
    duplicates_by_check: Counter = field(default_factory=Counter)
    message_id_collisions: int = 0
    gaps_detected: int = 0             # événements sequence_gap (dont les trous initiaux)
    initial_gaps: int = 0
    missing_sequences_detected: int = 0   # séquences comprises dans les trous détectés
    recovered_sequences: int = 0       # séquences reçues après leur trou (recovered_gap)
    gaps_closed: int = 0               # intervalles entièrement comblés
    out_of_order: int = 0
    late_messages: int = 0

    def as_dict(self) -> dict:
        data = {k: v for k, v in vars(self).items() if not isinstance(v, Counter)}
        data["rejected_by_reason"] = {k.value: n for k, n in sorted(self.rejected_by_reason.items())}
        data["duplicates_by_check"] = {k.value: n for k, n in sorted(self.duplicates_by_check.items())}
        return data


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class EdgeProcessor:
    def __init__(self, checker: MessageChecker | None = None, *, duplicate_window: int = DEFAULT_DUPLICATE_WINDOW,
                 late_threshold_ms: float | None = DEFAULT_LATE_THRESHOLD_MS,
                 clock: Callable[[], datetime] = _utc_now):
        self.checker = checker or MessageChecker()
        self.sequences = SequenceTracker()
        self.window = DuplicateWindow(duplicate_window)
        self.late_threshold_ms = late_threshold_ms
        self.clock = clock
        self.counters = EdgeCounters()

    def process(self, topic: str, payload: bytes | bytearray | memoryview | str,
                received_at: datetime | None = None) -> EdgeResult:
        received_at = received_at or self.clock()
        raw = payload.encode("utf-8") if isinstance(payload, str) else bytes(payload)
        common = dict(topic=topic, payload=raw, payload_sha256=hashlib.sha256(raw).hexdigest(),
                      received_at=received_at)
        self.counters.received += 1
        decision = self.checker.check(topic, raw)
        if not decision.accepted:
            self.counters.rejected += 1
            self.counters.rejected_by_reason[decision.reason] += 1
            return EdgeResult(status=Status.REJECTED, rejection=decision.rejection, **common)

        message = decision.message
        context: Context = (message["run_id"], message["device_id"])
        sequence = message["sequence"]
        latency_ms = (received_at - parse_contract_time(message["sent_time"])).total_seconds() * 1000.0
        identity = dict(message_id=message["message_id"], run_id=context[0], device_id=context[1],
                        sequence=sequence, message=message, latency_ms=latency_ms)

        if self.sequences.contains(context, sequence):
            outcome = self.window.classify(context, message["message_id"], raw, message)
            if outcome.status is Status.DUPLICATE:
                self.counters.duplicates += 1
                self.counters.duplicates_by_check[outcome.check] += 1
            else:
                self.counters.message_id_collisions += 1
            return EdgeResult(status=outcome.status, duplicate_check=outcome.check,
                              differing_fields=outcome.differing_fields, **identity, **common)

        seq = self.sequences.register(context, sequence)
        self.window.remember(context, message["message_id"], raw)
        events = list(seq.events)
        if self.late_threshold_ms is not None and latency_ms > self.late_threshold_ms:
            events.append(Event.LATE_MESSAGE)
        c = self.counters
        c.accepted += 1
        if seq.gap:
            c.gaps_detected += 1
            c.initial_gaps += seq.gap.initial
            c.missing_sequences_detected += seq.gap.size
        if Event.RECOVERED_GAP in events:
            c.recovered_sequences += 1
            c.gaps_closed += seq.gap_closed
        c.out_of_order += Event.OUT_OF_ORDER in events
        c.late_messages += Event.LATE_MESSAGE in events
        return EdgeResult(status=Status.ACCEPTED, events=tuple(events), gap=seq.gap, gap_closed=seq.gap_closed,
                          **identity, **common)

    def open_gaps(self, run_id: str, device_id: str) -> tuple[tuple[int, int], ...]:
        return self.sequences.open_gaps((run_id, device_id))

    def missing_count(self) -> int:
        """Séquences encore manquantes (trous ouverts), tous contextes confondus : jamais déclarées perdues."""
        return self.sequences.missing_count()

    def forget_run(self, run_id: str) -> dict[Context, tuple[tuple[int, int], ...]]:
        """Fin de run (déclencheur : E-Q17, ouvert) : libère l'état ; rend les trous encore ouverts par appareil."""
        self.window.forget_run(run_id)
        return self.sequences.forget_run(run_id)
