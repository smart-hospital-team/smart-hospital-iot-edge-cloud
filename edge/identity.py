"""Identité d'un message (étape E3, D42, D153) : message_id = UUIDv5 de (run_id, device_id, sequence).

Contrôle sans état. Il rend équivalentes la déduplication par message_id (D56) et la couverture des séquences
par contexte (run_id, device_id) : un message_id accepté désigne exactement un triplet (run, appareil, séquence).
"""
from __future__ import annotations

import uuid

from edge.config import NAMESPACE_MESSAGE_ID
from edge.models import EdgeRejection, Reason, Rejection, Stage


def expected_message_id(run_id: str, device_id: str, sequence: int) -> str:
    return str(uuid.uuid5(NAMESPACE_MESSAGE_ID, f"{run_id}:{device_id}:{sequence}"))


def check_message_id(message: dict) -> None:
    """Lève EdgeRejection(message_id_mismatch) si message_id n'est pas l'UUIDv5 attendu (message déjà conforme)."""
    expected = expected_message_id(message["run_id"], message["device_id"], message["sequence"])
    if message["message_id"] != expected:
        raise EdgeRejection(Rejection(
            Reason.MESSAGE_ID_MISMATCH, Stage.CONSISTENCY,
            f"message_id {message['message_id']!r} différent de l'UUIDv5 de "
            f"{message['run_id']}:{message['device_id']}:{message['sequence']} ({expected}, D42)", "message_id"))
