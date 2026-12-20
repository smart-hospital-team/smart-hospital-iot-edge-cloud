"""Outils partagés par les tests du simulateur (aucun réseau, aucun broker)."""
from __future__ import annotations

import functools
import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from simulator.config import AUDITED_SOURCE_SHA256  # noqa: E402
from simulator.publisher import FlushResult  # noqa: E402
from simulator.source import SourceIntegrity, load_numerics  # noqa: E402

NUMERICS_CSV = PROJECT_ROOT / "data" / "raw" / "bidmc" / "Numerics.csv"
REFERENCE_DIR = PROJECT_ROOT / "data" / "reference" / "synthetic"
# Contrat actif : 2.0.0 (D89). Le contrat V1 est archivé ; ses chemins servent à la projection (D95).
SCHEMA_PATH = PROJECT_ROOT / "schemas" / "vital_signs_v2.schema.json"
CONTRACT_DOC = PROJECT_ROOT / "docs" / "contrat_json_v2.md"
SCHEMA_V1_PATH = PROJECT_ROOT / "schemas" / "vital_signs_v1.schema.json"
CONTRACT_V1_DOC = PROJECT_ROOT / "docs" / "contrat_json_v1.md"
RAW_AVAILABLE = NUMERICS_CSV.exists()
SKIP_RAW = "data/raw non disponible (non versionné dans git)"

EXAMPLE_RUN_ID = "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d"
EXAMPLE_REPLAY_START = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)


def schema_validator(path: Path = SCHEMA_PATH):
    """Validateur officiel jsonschema (Draft 2020-12) sur le véritable fichier de schéma (D64).

    Par défaut, le schéma du contrat actif (2.0.0) ; SCHEMA_V1_PATH pour l'archive V1.
    jsonschema est une dépendance de test obligatoire (requirements-dev.txt) : son absence est
    une erreur, pas un test ignoré.
    """
    from jsonschema import Draft202012Validator, FormatChecker

    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


@functools.lru_cache(maxsize=1)
def recordings():
    return load_numerics(NUMERICS_CSV)


def audited_integrity() -> SourceIntegrity:
    return SourceIntegrity(AUDITED_SOURCE_SHA256, AUDITED_SOURCE_SHA256, True, False)


def contract_examples(doc_path: Path = CONTRACT_DOC) -> list[dict]:
    """Messages JSON du § 9 d'un document de contrat, dans l'ordre du document."""
    doc = doc_path.read_text(encoding="utf-8")
    start = doc.index("## 9. Exemples")
    section = doc[start:doc.index("## 10.", start)]
    return [json.loads(b) for b in re.findall(r"```json\n(.*?)\n```", section, flags=re.S)]


def compact(obj) -> bytes:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


V2_TOPIC_RE = re.compile(r"^(smart-hospital|smart-hospital-test)/v2/devices/(MON-[0-9]{3})/vitals$")
V1_ROOT_KEYS = ("message_type", "message_id", "run_id", "device_id", "patient_id", "sequence",
                "event_time", "sent_time", "vitals")
V1_SOURCE_KEYS = ("dataset", "file", "line", "time_s", "sample_index")


def project_v1(topic: str, payload: bytes) -> tuple[str, bytes]:
    """Projection d'un message Replay 2.0.0 d'un passage unique vers sa représentation V1 (D95).

    Outil de test, jamais un format de production : il permet de retrouver les empreintes V1 de
    référence (D83). Refuse tout message qui n'a pas d'équivalent V1 exact : version autre que
    2.0.0, source synthétique, ou tick différent de sample_index (boucle).
    """
    m = json.loads(payload)
    match = V2_TOPIC_RE.match(topic)
    if match is None or match.group(2) != m["device_id"]:
        raise ValueError(f"topic 2.0.0 inattendu : {topic}")
    if m["schema_version"] != "2.0.0" or m["source"]["kind"] != "replay":
        raise ValueError("seuls les messages Replay 2.0.0 ont une représentation V1")
    if m["simulation"]["tick"] != m["source"]["sample_index"]:
        raise ValueError("projection V1 limitée au passage unique (tick == sample_index)")
    v1 = {"schema_version": "1.0.0", **{k: m[k] for k in V1_ROOT_KEYS},
          "source": {k: m["source"][k] for k in V1_SOURCE_KEYS},
          "replay": {"speed": m["simulation"]["speed"]}}
    return f"{match.group(1)}/v1/devices/{m['device_id']}/vitals", compact(v1)


class FakeClock:
    """Horloge simulée : sleep() avance le temps instantanément ; on peut injecter des retards."""

    def __init__(self, start: datetime = datetime(2026, 12, 17, 9, 0, 0, 123456, tzinfo=timezone.utc)):
        self.start = start
        self.t = 1000.0
        self.t_origin = self.t
        self.sleeps: list[float] = []
        self.on_monotonic = None

    def monotonic(self) -> float:
        if self.on_monotonic:
            self.on_monotonic(self)
        return self.t

    def now_utc(self) -> datetime:
        return self.start + timedelta(seconds=self.t - self.t_origin)

    def sleep(self, seconds: float, stop) -> None:
        self.sleeps.append(seconds)
        self.t += seconds


class DriftingClock(FakeClock):
    """L'horloge système avance moins vite que l'horloge monotone (facteur rate < 1),
    comme observé sous Windows (environ −213 ppm) : sent_time finit par précéder event_time."""

    def __init__(self, rate: float, start: datetime = datetime(2026, 12, 17, 9, 0, 0, tzinfo=timezone.utc)):
        super().__init__(start)
        self.rate = rate

    def now_utc(self) -> datetime:
        return self.start + timedelta(seconds=(self.t - self.t_origin) * self.rate)


class RecordingPublisher:
    def __init__(self, *, raise_at: int | None = None, exc=KeyboardInterrupt, pending: int = 0, failed: int = 0,
                 mqtt_stats: dict | None = None):
        self.messages: list[tuple[str, bytes, int, bool]] = []
        self.raise_at, self.exc, self.pending, self.failed = raise_at, exc, pending, failed
        self.flush_timeouts: list[float] = []
        self.mqtt_stats = mqtt_stats  # None : publieur sans connexion réseau (comme JSONL)

    def describe(self) -> dict:
        return {"type": "recording"}

    def connect(self) -> None:
        pass

    def publish(self, topic: str, payload: bytes, *, qos: int, retain: bool) -> None:
        if self.raise_at is not None and len(self.messages) + 1 == self.raise_at:
            raise self.exc()
        self.messages.append((topic, payload, qos, retain))

    def flush(self, timeout_s: float) -> FlushResult:
        self.flush_timeouts.append(timeout_s)
        n = len(self.messages)
        return FlushResult(n, n - self.pending, self.pending, self.failed)

    def connection_stats(self) -> dict | None:
        return None if self.mqtt_stats is None else dict(self.mqtt_stats)

    def close(self) -> None:
        pass
