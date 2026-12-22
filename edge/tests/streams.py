"""Flux de messages fabriqués pour les tests de J2.5.1-B, à partir des exemples du contrat (fixtures.py).

Le message_id est recalculé ici selon la règle du contrat 2.0.0, § 5 (D42), avec l'espace de noms recopié du
contrat, indépendamment du code testé (edge/identity.py). Aucun import de simulator/ (D151).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from edge.tests import fixtures

CONTRACT_NAMESPACE = uuid.UUID("ec3d2514-05b8-5d48-a09c-852cf02c9cf1")   # contrat 2.0.0, § 5
START = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)
OTHER_RUN_ID = "9d0c4b1e-2f3a-4c5d-8e6f-7a8b9c0d1e2f"


def iso(instant: datetime) -> str:
    return instant.strftime("%Y-%m-%dT%H:%M:%S.") + f"{instant.microsecond // 1000:03d}Z"


def contract_message_id(run_id: str, device_id: str, sequence: int) -> str:
    return str(uuid.uuid5(CONTRACT_NAMESPACE, f"{run_id}:{device_id}:{sequence}"))


def message(sequence: int, *, device_id: str = "MON-501", run_id: str = fixtures.RUN_ID,
            sent_delay_ms: int = 5) -> dict:
    """Message Synthetic (contrat § 9.5) de la séquence donnée, cohérent (tick, temps, message_id)."""
    m = fixtures.synthetic()
    m.update(run_id=run_id, device_id=device_id, sequence=sequence,
             patient_id=f"Patient_{1000 + int(device_id.removeprefix('MON-')) - 500}",
             event_time=iso(START + timedelta(seconds=sequence)),
             sent_time=iso(START + timedelta(seconds=sequence, milliseconds=sent_delay_ms)),
             message_id=contract_message_id(run_id, device_id, sequence))
    m["simulation"]["tick"] = sequence
    return m


def received(m: dict, latency_ms: float = 10.0) -> datetime:
    """Instant de réception simulé : sent_time + latence."""
    sent = datetime.strptime(m["sent_time"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
    return sent + timedelta(milliseconds=latency_ms)


def feed(processor, sequences, **kwargs):
    """Soumet les séquences dans l'ordre donné ; rend les résultats."""
    results = []
    for s in sequences:
        m = message(s, **kwargs)
        results.append(processor.process(fixtures.topic_for(m), fixtures.payload(m), received_at=received(m)))
    return results
