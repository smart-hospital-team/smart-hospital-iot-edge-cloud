"""Sélection des patients Replay (J2.4.2, D108 à D113).

La sélection est appliquée APRÈS les contrôles du jeu complet (SHA-256, format, correspondance exacte
entre la source et les affectations, D111) et AVANT la construction de ReplayRunner. Elle ne modifie
ni les enregistrements, ni les affectations, ni les CSV : elle renvoie de nouveaux dictionnaires,
dans l'ordre numérique des patients (D108).

Stratégies (exclusives) :
    all    tous les patients (défaut, sans option) ;
    count  les N premiers patients dans l'ordre numérique de Patient_id (--replay-patients N) ;
    ids    une liste explicite (--replay-patient-ids), émise dans l'ordre numérique.

Syntaxe de la liste (D109) : les arguments sont réunis par une espace, puis découpés aux virgules ;
chaque segment contient un ou plusieurs identifiants séparés par des espaces. Un segment vide (deux
virgules consécutives, virgule en tête ou en fin de liste) est refusé. Aucune correction, aucun
dédoublonnage, aucun plafonnement (D110).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Mapping

from simulator.source import PATIENT_ID_RE, patient_number

STRATEGY_ALL = "all"
STRATEGY_COUNT = "count"
STRATEGY_IDS = "ids"


class SelectionError(ValueError):
    """Sélection invalide : le simulateur ne publie rien (code 2, D110)."""


@dataclass(frozen=True)
class ReplaySelection:
    """Description de la sélection, reportée dans le manifeste (élément replay_selection, D113)."""
    strategy: str
    requested: int | tuple[str, ...] | None
    patient_ids: tuple[str, ...]      # ordre numérique
    device_ids: tuple[str, ...]       # même ordre que patient_ids

    @property
    def count(self) -> int:
        return len(self.patient_ids)

    def to_dict(self) -> dict:
        requested = list(self.requested) if isinstance(self.requested, tuple) else self.requested
        return {"strategy": self.strategy, "requested": requested, "patient_ids": list(self.patient_ids),
                "device_ids": list(self.device_ids), "count": self.count}


def parse_patient_ids(values: Iterable[str]) -> tuple[str, ...]:
    """Découpe et contrôle syntaxique d'une liste d'identifiants (D109, D110) ; ordre saisi conservé.

    Accepte « Patient_23,Patient_5 », « Patient_23 Patient_5 », « Patient_23, Patient_5 » (deux
    arguments sous PowerShell, « Patient_23, » puis « Patient_5 » sous bash). Lève SelectionError pour
    une liste vide, un segment vide, un identifiant malformé ou un doublon. Ne lit aucun fichier.
    """
    # Une chaîne seule est un argument unique (et non une suite de caractères).
    values = [values] if isinstance(values, str) else list(values)
    text = " ".join(values)
    if not text.strip():
        raise SelectionError("liste de patients vide")
    ids: list[str] = []
    for segment in text.split(","):
        tokens = segment.split()
        if not tokens:
            raise SelectionError(f"élément vide dans la liste de patients {text!r} "
                                 "(virgules consécutives, ou virgule en tête ou en fin de liste)")
        ids.extend(tokens)
    malformed = [i for i in ids if not PATIENT_ID_RE.match(i)]
    if malformed:
        raise SelectionError(f"identifiant(s) de patient malformé(s) {malformed} : motif attendu Patient_n "
                             "(n sans zéro en tête), par exemple Patient_5")
    duplicates = sorted({i for i in ids if ids.count(i) > 1}, key=patient_number)
    if duplicates:
        raise SelectionError(f"identifiant(s) en double dans la liste de patients : {duplicates}")
    return tuple(ids)


def select_replay_patients(recordings: Mapping[str, tuple], assignments: Mapping[str, object], *,
                           count: int | None = None, patient_ids: Iterable[str] | None = None,
                           ) -> tuple[dict, dict, ReplaySelection]:
    """Renvoie (enregistrements filtrés, affectations filtrées, sélection), en ordre numérique.

    recordings et assignments doivent avoir passé les contrôles du jeu complet (resolve). Ils ne sont
    pas modifiés. count et patient_ids sont exclusifs ; sans l'un ni l'autre, tous les patients sont
    retenus. Lève SelectionError (code 2) : stratégies combinées, N hors de [1, nombre de patients],
    liste invalide, identifiant inconnu de la source.
    """
    if count is not None and patient_ids is not None:
        raise SelectionError("--replay-patients et --replay-patient-ids sont exclusifs")
    available = sorted(recordings, key=patient_number)
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise SelectionError(f"nombre de patients entier attendu (reçu : {count!r})")
        if not 1 <= count <= len(available):
            raise SelectionError(f"nombre de patients hors bornes : {count} (de 1 à {len(available)}, "
                                 "nombre de patients de la source)")
        strategy, requested, chosen = STRATEGY_COUNT, count, available[:count]
    elif patient_ids is not None:
        requested = parse_patient_ids(patient_ids)
        unknown = [i for i in requested if i not in recordings]
        if unknown:
            raise SelectionError(f"patient(s) absent(s) de la source : {unknown}")
        strategy, chosen = STRATEGY_IDS, sorted(requested, key=patient_number)
    else:
        strategy, requested, chosen = STRATEGY_ALL, None, available
    missing = [p for p in chosen if p not in assignments]
    if missing:  # garanti par resolve ; contrôle défensif
        raise SelectionError(f"patient(s) sans affectation : {missing}")
    selection = ReplaySelection(strategy, requested, tuple(chosen),
                                tuple(assignments[p].device_id for p in chosen))
    return ({p: recordings[p] for p in chosen}, {p: assignments[p] for p in chosen}, selection)


def selection_of(recordings: Mapping[str, tuple], assignments: Mapping[str, object]) -> ReplaySelection:
    """Sélection « all » des enregistrements reçus (valeur par défaut du manifeste, D113)."""
    return select_replay_patients(recordings, assignments)[2]
