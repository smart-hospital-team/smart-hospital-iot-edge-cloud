"""Messages d'essai : exemples du contrat 2.0.0 (docs/contrat_json_v2.md, § 9), recopiés tels quels.

Aucun import de simulator/ (D151). Chaque appel rend une copie profonde, modifiable par le test.
"""
from __future__ import annotations

import copy
import json

RUN_ID = "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d"

# § 9.3 : Replay, anomalie conservée (Patient_13, RESP = 0, SpO2 = 100).
_REPLAY_RESP_ZERO = {
    "schema_version": "2.0.0", "message_type": "vital_signs",
    "message_id": "a76cc708-8588-524f-b876-4e1238fcc701", "run_id": RUN_ID,
    "device_id": "MON-013", "patient_id": "Patient_13", "sequence": 63,
    "event_time": "2026-12-17T10:01:03.000Z", "sent_time": "2026-12-17T10:01:03.002Z",
    "vitals": {"hr_bpm": 66, "pulse_bpm": 66, "resp_rpm": 0, "spo2_pct": 100},
    "source": {"kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 5837, "time_s": 63,
               "sample_index": 63},
    "simulation": {"tick": 63, "speed": 1.0},
}

# § 9.2 : Replay, message partiel (Patient_19, PULSE et SpO2 absents).
_REPLAY_PARTIAL = {
    "schema_version": "2.0.0", "message_type": "vital_signs",
    "message_id": "01972203-cd6e-5ab1-98ab-a9c4cc736da1", "run_id": RUN_ID,
    "device_id": "MON-019", "patient_id": "Patient_19", "sequence": 0,
    "event_time": "2026-12-17T10:00:00.000Z", "sent_time": "2026-12-17T10:00:00.003Z",
    "vitals": {"hr_bpm": 74, "pulse_bpm": None, "resp_rpm": 15, "spo2_pct": None},
    "source": {"kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 8660, "time_s": 0,
               "sample_index": 0},
    "simulation": {"tick": 0, "speed": 1.0},
}

# § 9.1 : Replay, Patient_23, time_s = -1.
_REPLAY_TIME_NEGATIVE = {
    "schema_version": "2.0.0", "message_type": "vital_signs",
    "message_id": "86e55fe4-073c-5543-a424-66080b0c1c06", "run_id": RUN_ID,
    "device_id": "MON-023", "patient_id": "Patient_23", "sequence": 0,
    "event_time": "2026-12-17T10:00:00.000Z", "sent_time": "2026-12-17T10:00:00.004Z",
    "vitals": {"hr_bpm": 63, "pulse_bpm": 63, "resp_rpm": 18, "spo2_pct": 97},
    "source": {"kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 10584, "time_s": -1,
               "sample_index": 0},
    "simulation": {"tick": 0, "speed": 1.0},
}

# § 9.5 : Synthetic, premier message du patient synthétique 1 (MON-501).
_SYNTHETIC = {
    "schema_version": "2.0.0", "message_type": "vital_signs",
    "message_id": "3272e60f-4797-5ee5-b24b-6e2f4ebe5cb2", "run_id": RUN_ID,
    "device_id": "MON-501", "patient_id": "Patient_1001", "sequence": 0,
    "event_time": "2026-12-17T10:00:00.000Z", "sent_time": "2026-12-17T10:00:00.005Z",
    "vitals": {"hr_bpm": 78, "pulse_bpm": 77, "resp_rpm": 16, "spo2_pct": 98},
    "source": {"kind": "synthetic", "generator": "smart-hospital-synthetic", "generator_version": "1.0.0"},
    "simulation": {"tick": 0, "speed": 1.0},
}


def replay() -> dict:
    return copy.deepcopy(_REPLAY_RESP_ZERO)


def replay_partial() -> dict:
    return copy.deepcopy(_REPLAY_PARTIAL)


def replay_time_negative() -> dict:
    return copy.deepcopy(_REPLAY_TIME_NEGATIVE)


def synthetic() -> dict:
    return copy.deepcopy(_SYNTHETIC)


def topic_for(message_or_device) -> str:
    device_id = message_or_device if isinstance(message_or_device, str) else message_or_device["device_id"]
    return f"smart-hospital/v2/devices/{device_id}/vitals"


def payload(message: dict) -> bytes:
    """Sérialisation compacte UTF-8, comme le simulateur (séparateurs sans espace)."""
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
