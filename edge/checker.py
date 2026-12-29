"""Enchaînement des contrôles du sous-jalon A pour un message reçu (cadrage J2.5.1, § 5).

E0 topic v2 de l'instance (production par défaut, D92 ; test, D172) → E1 décodage (clés uniques, D152) → E2 contrat
(version, schéma, motifs stricts, dates calendaires, D152) → E3 cohérence entre le topic et device_id, identité
du message_id (D42, D153), puis seconde barrière sur simulation.speed en production (D177).
Le premier contrôle en échec donne le motif de rejet. Fonction pure : ni réseau, ni état, ni horloge.
La déduplication et les séquences (avec état) relèvent d'EdgeProcessor (edge/processor.py, J2.5.1-B).
"""
from __future__ import annotations

from edge.config import INSTANCE_PRODUCTION, INSTANCES
from edge.decoder import decode_payload
from edge.identity import check_message_id
from edge.models import Decision, EdgeRejection, Reason, Rejection, Stage
from edge.topics import check_topic_device, instance_topic_device
from edge.validator import ContractValidator


def check_production_speed(message: dict) -> None:
    """Seconde barrière sur la vitesse en production (D177) : rejette simulation.speed != 1.0."""
    speed = message["simulation"]["speed"]
    if isinstance(speed, bool) or speed != 1.0:
        raise EdgeRejection(Rejection(
            Reason.TEST_FLOW_ON_PRODUCTION, Stage.CONSISTENCY,
            f"flux de test (simulation.speed = {speed!r}) présenté à l'instance de production : "
            "seule la vitesse 1.0 est acceptée (D177)",
            "simulation/speed"))


class MessageChecker:
    """Contrôle d'un message (topic et charge utile) ; le validateur du contrat est construit une seule fois.

    `instance` détermine la racine de topic acceptée à l'étape E0 (production ou test, D172) et l'application
    de la seconde barrière sur simulation.speed à l'étape E3 en production uniquement (D177).
    """

    def __init__(self, validator: ContractValidator | None = None, *, instance: str = INSTANCE_PRODUCTION):
        if instance not in INSTANCES:
            raise ValueError(f"instance {instance!r} inconnue : {INSTANCES}")
        self.validator = validator or ContractValidator()
        self.instance = instance

    def check(self, topic: str, payload: bytes | bytearray | memoryview | str) -> Decision:
        try:
            topic_device = instance_topic_device(topic, self.instance)   # E0
            message = decode_payload(payload)                             # E1
            self.validator.validate(message)                              # E2
            check_topic_device(topic_device, message)                     # E3 : topic et device_id
            check_message_id(message)                                     # E3 : identité UUIDv5 (D42)
            if self.instance == INSTANCE_PRODUCTION:
                check_production_speed(message)                           # E3 : vitesse 1.0 en production (D177)
        except EdgeRejection as exc:
            return Decision(topic=topic, accepted=False, rejection=exc.rejection)
        return Decision(topic=topic, accepted=True, message=message)
