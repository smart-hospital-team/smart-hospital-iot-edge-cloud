"""Construction des messages conformes à docs/contrat_json_v2.md (schéma 2.0.0, D89 à D91).

Fonctions pures : aucune lecture de fichier, aucune horloge. tick et sent_time sont fournis par
l'appelant. Le contrat V1 (docs/contrat_json_v1.md) est archivé : il n'est plus émis (D89).
"""
from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from simulator.source import SourceSample

SCHEMA_VERSION = "2.0.0"
MESSAGE_TYPE = "vital_signs"
SOURCE_DATASET = "BIDMC"
SOURCE_FILE = "Numerics.csv"

# D90 : source discriminée par source.kind.
SOURCE_KIND_REPLAY = "replay"
SOURCE_KIND_SYNTHETIC = "synthetic"      # variante du contrat ; messages construits par build_synthetic_message
SYNTHETIC_GENERATOR = "smart-hospital-synthetic"

# D42 : constante fixe = uuid5(NAMESPACE_URL, "urn:smart-hospital:message-id"). Ne jamais régénérer.
NAMESPACE_MESSAGE_ID = uuid.UUID("ec3d2514-05b8-5d48-a09c-852cf02c9cf1")

# D92 : segment de version = version majeure du contrat ; racine selon la vitesse (D69, D72).
PRODUCTION_TOPIC_ROOT = "smart-hospital"
TEST_TOPIC_ROOT = "smart-hospital-test"
TOPIC_TEMPLATE = "{root}/v2/devices/{device_id}/vitals"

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


def event_time(replay_start: datetime, tick: int) -> datetime:
    """D77, D91 : replay_start + tick secondes, indépendamment de time_s et de speed.

    tick est le compteur global du run (simulation.tick). En passage unique, tick = sample_index.
    """
    return replay_start + timedelta(seconds=tick)


def build_message(ctx: RunContext, device_id: str, sample: SourceSample, sequence: int, *,
                  tick: int, sent_time: datetime) -> dict:
    """Message Replay 2.0.0 ; l'ordre des clés suit le contrat (D90). Mesures copiées sans transformation.

    Trois grandeurs distinctes (D91) : tick (temps simulé du run, donne event_time), sequence (rang
    du message pour l'appareil, donne message_id) et sample.sample_index (position dans la source).
    tick est obligatoire : aucune valeur par défaut ne le remplace par sample_index.
    """
    if isinstance(tick, bool) or not isinstance(tick, int) or tick < 0:
        raise ValueError(f"tick doit être un entier >= 0 : {tick!r}")
    if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
        raise ValueError(f"sequence doit être un entier >= 0 : {sequence!r}")
    return {
        "schema_version": SCHEMA_VERSION,
        "message_type": MESSAGE_TYPE,
        "message_id": message_id(ctx.run_id, device_id, sequence),
        "run_id": ctx.run_id,
        "device_id": device_id,
        "patient_id": sample.patient_id,
        "sequence": sequence,
        "event_time": format_utc_ms(event_time(ctx.replay_start, tick)),
        "sent_time": format_utc_ms(truncate_to_ms(sent_time)),
        "vitals": {
            "hr_bpm": sample.hr,
            "pulse_bpm": sample.pulse,
            "resp_rpm": sample.resp,
            "spo2_pct": sample.spo2,
        },
        "source": {
            "kind": SOURCE_KIND_REPLAY,
            "dataset": SOURCE_DATASET,
            "file": SOURCE_FILE,
            "line": sample.line,
            "time_s": sample.time_s,
            "sample_index": sample.sample_index,
        },
        "simulation": {"tick": tick, "speed": float(ctx.speed)},
    }


GENERATOR_VERSION_RE = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")   # x.y.z (D90)
_VITALS_FIELDS = (("hr_bpm", "hr"), ("pulse_bpm", "pulse"), ("resp_rpm", "resp"), ("spo2_pct", "spo2"))


def _require_counter(name: str, value) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} doit être un entier >= 0 : {value!r}")


def build_synthetic_message(ctx: RunContext, device_id: str, patient_id: str, vitals, sequence: int, *,
                            tick: int, sent_time: datetime, generator_version: str) -> dict:
    """Message Synthetic 2.0.0 (D122) ; l'ordre des clés suit le contrat (§ 9.5). build_message est inchangé.

    vitals : objet doté des attributs hr, pulse, resp et spo2 (entier ou None), par exemple SyntheticVitals.
    generator_version est fourni par l'appelant (simulator.synthetic.GENERATOR_VERSION) : contract ne dépend
    pas du générateur. Seuls les champs du contrat 2.0.0 sont émis ; la source ne contient aucun champ BIDMC.
    """
    _require_counter("tick", tick)
    _require_counter("sequence", sequence)
    if not isinstance(generator_version, str) or not GENERATOR_VERSION_RE.match(generator_version):
        raise ValueError(f"generator_version doit suivre le format x.y.z : {generator_version!r}")
    values = {}
    for key, attr in _VITALS_FIELDS:
        value = getattr(vitals, attr)
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise ValueError(f"vitals.{attr} doit être un entier ou None : {value!r}")
        values[key] = value
    return {
        "schema_version": SCHEMA_VERSION,
        "message_type": MESSAGE_TYPE,
        "message_id": message_id(ctx.run_id, device_id, sequence),
        "run_id": ctx.run_id,
        "device_id": device_id,
        "patient_id": patient_id,
        "sequence": sequence,
        "event_time": format_utc_ms(event_time(ctx.replay_start, tick)),
        "sent_time": format_utc_ms(truncate_to_ms(sent_time)),
        "vitals": values,
        "source": {
            "kind": SOURCE_KIND_SYNTHETIC,
            "generator": SYNTHETIC_GENERATOR,
            "generator_version": generator_version,
        },
        "simulation": {"tick": tick, "speed": float(ctx.speed)},
    }


def serialize(message: dict) -> bytes:
    """JSON compact UTF-8. allow_nan=False : aucun NaN/Infinity ne peut être émis."""
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
