"""Classification des doublons (D56, D153).

La couverture des séquences (SequenceTracker) dit si un message_id a déjà été accepté : grâce au contrôle UUIDv5
(edge/identity.py), un message_id correspond à exactement un triplet (run_id, device_id, sequence). La mémoire de
déduplication couvre donc tout le run. Seule la comparaison du contenu est bornée : les octets des W derniers
messages acceptés de chaque contexte sont retenus (fenêtre, 256 par défaut). Au-delà, un doublon est déclaré
« non vérifié » : une collision ne peut plus y être reconnue.
"""
from __future__ import annotations

import json
from collections import OrderedDict
from dataclasses import dataclass

from edge.config import DEFAULT_DUPLICATE_WINDOW
from edge.models import DuplicateCheck, Status
from edge.sequence_tracker import Context


@dataclass(frozen=True)
class DuplicateOutcome:
    status: Status                         # DUPLICATE ou MESSAGE_ID_COLLISION
    check: DuplicateCheck | None           # pour un doublon
    differing_fields: tuple[str, ...] = () # pour une collision : chemins des champs différents


def _leaves(value, prefix: str = ""):
    if isinstance(value, dict):
        for key, child in value.items():
            yield from _leaves(child, f"{prefix}.{key}" if prefix else key)
    else:
        yield prefix, value


_ABSENT = object()


def _typed(value):
    # Le type compte : 66 et 66.0 ne sont pas le même contenu JSON pour l'Edge.
    return _ABSENT if value is _ABSENT else (type(value), value)


def differing_fields(previous: dict, current: dict) -> tuple[str, ...]:
    """Chemins (notation pointée) des champs dont la valeur ou le type diffère, ou qui n'existent que d'un côté."""
    a, b = dict(_leaves(previous)), dict(_leaves(current))
    return tuple(sorted(k for k in a.keys() | b.keys() if _typed(a.get(k, _ABSENT)) != _typed(b.get(k, _ABSENT))))


class DuplicateWindow:
    """Octets des derniers messages acceptés, par contexte, pour caractériser un doublon."""

    def __init__(self, size: int = DEFAULT_DUPLICATE_WINDOW):
        if size < 0:
            raise ValueError("la taille de la fenêtre doit être positive ou nulle")
        self.size = size
        self._windows: dict[Context, OrderedDict[str, bytes]] = {}

    def remember(self, context: Context, message_id: str, payload: bytes) -> None:
        if self.size == 0:
            return
        window = self._windows.setdefault(context, OrderedDict())
        window[message_id] = payload
        while len(window) > self.size:
            window.popitem(last=False)

    def classify(self, context: Context, message_id: str, payload: bytes, message: dict) -> DuplicateOutcome:
        """Message dont la séquence est déjà acceptée : doublon (vérifié ou non) ou collision."""
        previous = self._windows.get(context, {}).get(message_id)
        if previous is None:
            return DuplicateOutcome(Status.DUPLICATE, DuplicateCheck.UNVERIFIED)
        if previous == payload:
            return DuplicateOutcome(Status.DUPLICATE, DuplicateCheck.IDENTICAL_BYTES)
        diff = differing_fields(json.loads(previous), message)
        if not diff:
            return DuplicateOutcome(Status.DUPLICATE, DuplicateCheck.IDENTICAL_CONTENT)
        return DuplicateOutcome(Status.MESSAGE_ID_COLLISION, None, diff)

    def forget_run(self, run_id: str) -> None:
        for context in [c for c in self._windows if c[0] == run_id]:
            del self._windows[context]
