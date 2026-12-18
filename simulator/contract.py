"""Construction des messages conformes à docs/contrat_json_v1.md (schéma 1.0.0).

Fonctions pures : aucune lecture de fichier, aucune horloge. sent_time est fourni par l'appelant.
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from simulator.source import SourceSample

SCHEMA_VERSION = "1.0.0"
MESSAGE_TYPE = "vital_signs"
SOURCE_DATASET = "BIDMC"
SOURCE_FILE = "Numerics.csv"

# D42 : constante fixe = uuid5(NAMESPACE_URL, "urn:smart-hospital:message-id"). Ne jamais régénérer.
NAMESPACE_MESSAGE_ID = uuid.UUID("ec3d2514-05b8-5d48-a09c-852cf02c9cf1")

# D30 (production) et D69/D70 (isolation des flux accélérés).
PRODUCTION_TOPIC_ROOT = "smart-hospital"
TEST_TOPIC_ROOT = "smart-hospital-test"
TOPIC_TEMPLATE = "{root}/v1/devices/{device_id}/vitals"

MQTT_QOS = 1          # D31
MQTT_RETAIN = False   # D31


def topic_for(device_id: str, *, test_mode: bool) -> str:
    root = TEST_TOPIC_ROOT if test_mode else PRODUCTION_TOPIC_ROOT
    return TOPIC_TEMPLATE.format(root=root, device_id=device_id)


def new_run_id() -> str:
    """D43 : UUID v4, généré une seule fois par exécution."""
    return str(uuid.uuid4())


def message_id(run_id: str, device_id: str, sequence: int) -> str:
    """D42 : UUID v5 déterministe de "{run_id}:{device_id}:{sequence}"."""
    return str(uuid.uuid5(NAMESPACE_MESSAGE_ID, f"{run_id}:{device_id}:{sequence}"))


def _require_utc(dt: datetime) -> None:
    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise ValueError(f"horodatage UTC attendu : {dt!r}")


def truncate_to_ms(dt: datetime) -> datetime:
    _require_utc(dt)
    return dt.replace(microsecond=dt.microsecond - dt.microsecond % 1000)


def format_utc_ms(dt: datetime) -> str:
    """RFC 3339 UTC, suffixe Z, exactement 3 décimales (D52). isoformat() produirait +00:00."""
    _require_utc(dt)
    return f"{dt:%Y-%m-%dT%H:%M:%S}.{dt.microsecond // 1000:03d}Z"


def parse_utc_ms(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class RunContext:
    run_id: str
    replay_start: datetime  # instant UTC unique du run, tronqué à la milliseconde
    speed: float

    def __post_init__(self) -> None:
        _require_utc(self.replay_start)
        if self.replay_start.microsecond % 1000:
            raise ValueError("replay_start doit être tronqué à la milliseconde")
        if uuid.UUID(self.run_id).version != 4 or str(uuid.UUID(self.run_id)) != self.run_id:
            raise ValueError(f"run_id doit être un UUID v4 canonique : {self.run_id!r}")


def event_time(replay_start: datetime, sample_index: int) -> datetime:
    """D46 : replay_start + sample_index secondes, indépendamment de time_s et de speed."""
    return replay_start + timedelta(seconds=sample_index)


def build_message(ctx: RunContext, device_id: str, sample: SourceSample, sequence: int,
                  sent_time: datetime) -> dict:
    """Message V1 ; l'ordre des clés suit le contrat. Les mesures sont copiées sans transformation."""
    return {
        "schema_version": SCHEMA_VERSION,
        "message_type": MESSAGE_TYPE,
        "message_id": message_id(ctx.run_id, device_id, sequence),
        "run_id": ctx.run_id,
        "device_id": device_id,
        "patient_id": sample.patient_id,
        "sequence": sequence,
        "event_time": format_utc_ms(event_time(ctx.replay_start, sample.sample_index)),
        "sent_time": format_utc_ms(truncate_to_ms(sent_time)),
        "vitals": {
            "hr_bpm": sample.hr,
            "pulse_bpm": sample.pulse,
            "resp_rpm": sample.resp,
            "spo2_pct": sample.spo2,
        },
        "source": {
            "dataset": SOURCE_DATASET,
            "file": SOURCE_FILE,
            "line": sample.line,
            "time_s": sample.time_s,
            "sample_index": sample.sample_index,
        },
        "replay": {"speed": float(ctx.speed)},
    }


def serialize(message: dict) -> bytes:
    """JSON compact UTF-8. allow_nan=False : aucun NaN/Infinity ne peut être émis."""
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
