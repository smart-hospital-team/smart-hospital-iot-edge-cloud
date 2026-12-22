"""Suivi des séquences par contexte (run_id, device_id) (D48, D153). Aucun délai, aucune perte déclarée.

Pour chaque contexte : la plus haute séquence acceptée et la liste triée des intervalles manquants (bornes
incluses). Une séquence est « déjà acceptée » si elle est inférieure ou égale à la plus haute et hors de tout
intervalle manquant. La mémoire est bornée par le nombre d'intervalles ouverts, et non par la longueur du run.
Un trou reste ouvert tant que la séquence n'est pas reçue : aucun délai d'attente (E-Q17, ouvert).
"""
from __future__ import annotations

import bisect
from dataclasses import dataclass, field

from edge.models import Event, GapInterval

Context = tuple[str, str]   # (run_id, device_id)


@dataclass
class _ContextState:
    highest: int = -1
    starts: list[int] = field(default_factory=list)   # débuts des intervalles manquants, triés
    ends: list[int] = field(default_factory=list)     # fins correspondantes (incluses)

    def find(self, sequence: int) -> int | None:
        i = bisect.bisect_right(self.starts, sequence) - 1
        if i >= 0 and self.starts[i] <= sequence <= self.ends[i]:
            return i
        return None


@dataclass(frozen=True)
class SequenceOutcome:
    """Effet de l'acceptation d'une nouvelle séquence."""

    events: tuple[Event, ...] = ()
    gap: GapInterval | None = None   # trou ouvert par cette séquence
    gap_closed: bool = False         # l'intervalle comblé par cette séquence est désormais vide


class SequenceTracker:
    def __init__(self) -> None:
        self._states: dict[Context, _ContextState] = {}

    def contains(self, context: Context, sequence: int) -> bool:
        """Vrai si la séquence a déjà été acceptée dans ce contexte."""
        state = self._states.get(context)
        return state is not None and sequence <= state.highest and state.find(sequence) is None

    def register(self, context: Context, sequence: int) -> SequenceOutcome:
        """Enregistre une séquence jamais acceptée. Appelant : vérifier contains() avant (sinon ValueError)."""
        if self.contains(context, sequence):
            raise ValueError(f"séquence {sequence} déjà acceptée pour {context}")
        state = self._states.setdefault(context, _ContextState())
        if sequence > state.highest:
            gap = None
            if sequence > state.highest + 1:
                gap = GapInterval(state.highest + 1, sequence - 1, initial=state.highest == -1)
                state.starts.append(gap.first)   # au-delà de tous les intervalles existants : la liste reste triée
                state.ends.append(gap.last)
            state.highest = sequence
            return SequenceOutcome(events=(Event.SEQUENCE_GAP,) if gap else (), gap=gap)
        i = state.find(sequence)   # inférieure à la plus haute et jamais acceptée : dans un intervalle manquant
        first, last = state.starts[i], state.ends[i]
        pieces = [(a, b) for a, b in ((first, sequence - 1), (sequence + 1, last)) if a <= b]
        state.starts[i:i + 1] = [a for a, _ in pieces]
        state.ends[i:i + 1] = [b for _, b in pieces]
        return SequenceOutcome(events=(Event.OUT_OF_ORDER, Event.RECOVERED_GAP), gap_closed=not pieces)

    def highest(self, context: Context) -> int | None:
        state = self._states.get(context)
        return state.highest if state else None

    def open_gaps(self, context: Context) -> tuple[tuple[int, int], ...]:
        state = self._states.get(context)
        return tuple(zip(state.starts, state.ends)) if state else ()

    def missing_count(self) -> int:
        """Nombre total de séquences encore manquantes, tous contextes confondus (trous ouverts)."""
        return sum(b - a + 1 for s in self._states.values() for a, b in zip(s.starts, s.ends))

    def contexts(self) -> tuple[Context, ...]:
        return tuple(self._states)

    def forget_run(self, run_id: str) -> dict[Context, tuple[tuple[int, int], ...]]:
        """Libère l'état d'un run ; rend les trous encore ouverts par appareil (traçabilité)."""
        dropped = {}
        for context in [c for c in self._states if c[0] == run_id]:
            dropped[context] = self.open_gaps(context)
            del self._states[context]
        return dropped
