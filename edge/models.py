"""Résultats structurés de l'Edge : motifs de rejet stables, décisions (J2.5.1-A), statuts et événements (J2.5.1-B)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class Reason(str, Enum):
    """Motifs de rejet stables : leurs valeurs sont destinées aux composants Edge et Kafka ultérieurs."""

    INVALID_TOPIC = "invalid_topic"                                    # topic hors du motif de production v2
    INVALID_ENCODING = "invalid_encoding"                              # octets non UTF-8
    INVALID_JSON = "invalid_json"                                      # vide, syntaxe invalide, NaN ou Infinity
    NOT_A_JSON_OBJECT = "not_a_json_object"                            # racine JSON autre qu'un objet
    UNSUPPORTED_SCHEMA_VERSION = "unsupported_schema_version"          # schema_version absente ou différente (D93)
    SCHEMA_VALIDATION_FAILED = "schema_validation_failed"              # non conforme au schéma 2.0.0
    STRICT_PATTERN_VALIDATION_FAILED = "strict_pattern_validation_failed"   # motif non satisfait selon ECMA-262
    TOPIC_DEVICE_MISMATCH = "topic_device_mismatch"                    # device_id du topic différent du message
    DUPLICATE_JSON_KEY = "duplicate_json_key"                          # clé répétée dans un objet JSON (D152)
    INVALID_DATE_TIME = "invalid_date_time"                            # date-time calendaire impossible (D152)
    MESSAGE_ID_MISMATCH = "message_id_mismatch"                        # message_id différent de l'UUIDv5 (D42, D153)
    TEST_FLOW_ON_PRODUCTION = "test_flow_on_production"                # simulation.speed != 1.0 en production (D177)


class Stage(str, Enum):
    """Étape à laquelle un message est rejeté (cadrage J2.5.1, § 5)."""

    TOPIC = "topic"             # E0
    DECODING = "decoding"       # E1 : erreur de décodage, distincte d'une erreur de contrat
    CONTRACT = "contract"       # E2 : version, schéma, motifs stricts
    CONSISTENCY = "consistency"  # E3 : cohérence entre le topic et le message, identité du message_id


@dataclass(frozen=True)
class Rejection:
    reason: Reason
    stage: Stage
    detail: str
    path: str | None = None     # chemin JSON en échec (par exemple "vitals/hr_bpm"), si connu


@dataclass(frozen=True)
class Decision:
    """Décision de l'Edge pour un message : accepté (message renseigné) ou rejeté (rejection renseignée).

    Le message accepté est l'objet décodé tel quel : l'Edge ne normalise ni ne corrige aucune donnée.
    """

    topic: str
    accepted: bool
    message: dict | None = None
    rejection: Rejection | None = None

    @property
    def reason(self) -> Reason | None:
        return self.rejection.reason if self.rejection else None


class EdgeRejection(Exception):
    """Levée par les étapes internes ; convertie en Decision par MessageChecker."""

    def __init__(self, rejection: Rejection):
        super().__init__(f"{rejection.reason.value}: {rejection.detail}")
        self.rejection = rejection


class Status(str, Enum):
    """Statut exclusif d'un message traité par EdgeProcessor (D153)."""

    ACCEPTED = "accepted"                          # nouvelle séquence du contexte (run_id, device_id)
    DUPLICATE = "duplicate"                        # séquence déjà acceptée, même contenu (ou non vérifiable)
    MESSAGE_ID_COLLISION = "message_id_collision"  # séquence déjà acceptée, contenu différent : anomalie grave
    REJECTED = "rejected"                          # contrôle technique en échec (motif dans rejection)


class Event(str, Enum):
    """Événements cumulables d'un message accepté (D153). Aucun ne déclare une perte définitive."""

    SEQUENCE_GAP = "sequence_gap"      # séquences manquantes avant celle-ci : trou ouvert
    OUT_OF_ORDER = "out_of_order"      # séquence inférieure à la plus haute déjà acceptée
    RECOVERED_GAP = "recovered_gap"    # la séquence comble (partiellement ou totalement) un trou ouvert
    LATE_MESSAGE = "late_message"      # latence received_at − sent_time au-delà du seuil configuré


class DuplicateCheck(str, Enum):
    """Comment un doublon a été reconnu (D153)."""

    IDENTICAL_BYTES = "identical_bytes"      # octets identiques à la copie retenue (cas des renvois QoS 1)
    IDENTICAL_CONTENT = "identical_content"  # octets différents, contenu JSON identique (sérialisation)
    UNVERIFIED = "unverified"                # copie retenue sortie de la fenêtre : contenu non comparé


@dataclass(frozen=True)
class GapInterval:
    """Intervalle de séquences manquantes, bornes incluses."""

    first: int
    last: int
    initial: bool = False   # premier message du contexte reçu avec une séquence supérieure à 0

    @property
    def size(self) -> int:
        return self.last - self.first + 1


@dataclass(frozen=True)
class EdgeResult:
    """Résultat d'EdgeProcessor pour un message reçu.

    La charge utile originale (payload, octets reçus) et le topic sont toujours conservés, quel que soit le
    statut : l'Edge ne modifie ni ne supprime rien (destination des doublons : E-Q18, ouverte).
    """

    topic: str
    payload: bytes
    payload_sha256: str
    received_at: datetime                       # métadonnée de l'Edge (horloge de réception), pas event_time
    status: Status
    events: tuple[Event, ...] = ()
    message_id: str | None = None
    run_id: str | None = None
    device_id: str | None = None
    sequence: int | None = None
    message: dict | None = None                 # objet décodé tel quel, si le décodage et le contrat ont réussi
    rejection: Rejection | None = None
    latency_ms: float | None = None             # received_at − sent_time ; peut être négative (horloges)
    gap: GapInterval | None = None              # trou ouvert par ce message (événement sequence_gap)
    gap_closed: bool = False                    # recovered_gap : l'intervalle comblé est désormais vide
    duplicate_check: DuplicateCheck | None = None
    differing_fields: tuple[str, ...] = field(default=())   # collision : chemins des champs différents

    @property
    def reason(self) -> Reason | None:
        return self.rejection.reason if self.rejection else None
