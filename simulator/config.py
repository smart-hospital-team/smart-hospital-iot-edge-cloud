"""Configuration du simulateur (valeurs par défaut et contrôles de cohérence)."""
from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path

from simulator.selection import SelectionError, parse_patient_ids

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_SOURCE = PROJECT_ROOT / "data" / "raw" / "bidmc" / "Numerics.csv"
DEFAULT_REFERENCE_DIR = PROJECT_ROOT / "data" / "reference" / "synthetic"
DEFAULT_RUNS_DIR = PROJECT_ROOT / "runs"

# Empreinte de la source auditée (reports/audit_sources.md, section 1) : vérifiée par défaut (D66).
AUDITED_SOURCE_SHA256 = "0f68a409b9ed01ab9f606a8382d631f7737be9fecfd4366f6f2df40b9c0fd968"

NORMAL_SPEED = 1.0
DEFAULT_FLUSH_TIMEOUT_S = 10.0
DEFAULT_SKEW_WARNING_MS = 250.0  # D71 : avertissement si sent_time précède event_time de plus de 250 ms
# D76 : 127.0.0.1 plutôt que localhost. Le broker local ne publie son port que sur
# 127.0.0.1 (D73) ; sous Windows, « localhost » essaie d'abord ::1 et chaque connexion (ou
# reconnexion) perd alors environ 2 s.
DEFAULT_BROKER_HOST = "127.0.0.1"
DEFAULT_BROKER_PORT = 1883
DEFAULT_CONNECT_TIMEOUT_S = 10.0  # D74 : connexion initiale (TCP + CONNACK)

# Replay Loop (J2.4.1-B).
DEFAULT_LOOPS = 1                 # D97 : un passage par défaut ; None = boucle infinie (MQTT seulement, D79)
LOOPS_INFINITE_TOKEN = "infinite"  # D107 : valeur de --loops pour la boucle infinie
# D101 : protection contre l'accumulation des messages non acquittés (MQTT).
DEFAULT_MAX_PENDING = 50_000
MAX_PENDING_MIN, MAX_PENDING_MAX = 100, 64_000   # 64 000 + 999 appareils < 65 535 mid de paho
DEFAULT_MAX_DISCONNECTED_S = 300.0
CHECKPOINT_INTERVAL_S = 60.0      # D104 : points de contrôle du manifeste (secondes de l'échéancier)

OUTPUT_JSONL = "jsonl"
OUTPUT_MQTT = "mqtt"


class ConfigError(ValueError):
    """Configuration invalide : le simulateur ne démarre pas."""


@dataclass(frozen=True)
class SimulatorConfig:
    source_path: Path = DEFAULT_SOURCE
    reference_dir: Path = DEFAULT_REFERENCE_DIR
    runs_dir: Path = DEFAULT_RUNS_DIR
    output_mode: str = OUTPUT_JSONL           # JSONL par défaut (D67) : MQTT seulement sur demande
    output_path: Path | None = None           # JSONL : par défaut runs/<run_id>.messages.jsonl
    broker_host: str = DEFAULT_BROKER_HOST
    broker_port: int = DEFAULT_BROKER_PORT
    connect_timeout_s: float = DEFAULT_CONNECT_TIMEOUT_S
    speed: float = NORMAL_SPEED
    max_ticks: int | None = None
    allow_source_mismatch: bool = False
    expected_source_sha256: str = AUDITED_SOURCE_SHA256
    flush_timeout_s: float = DEFAULT_FLUSH_TIMEOUT_S
    skew_warning_ms: float = DEFAULT_SKEW_WARNING_MS
    loops: int | None = DEFAULT_LOOPS         # None : boucle infinie (D97, D107)
    max_pending: int = DEFAULT_MAX_PENDING    # D101 ; sans effet en JSONL
    max_disconnected_s: float = DEFAULT_MAX_DISCONNECTED_S  # D101 ; sans effet en JSONL
    replay_patients: int | None = None                # D108 : les N premiers patients (ordre numérique)
    replay_patient_ids: tuple[str, ...] | None = None  # D108, D109 : liste explicite, normalisée ici

    def __post_init__(self) -> None:
        if not isinstance(self.speed, (int, float)) or not math.isfinite(self.speed) or self.speed <= 0:
            raise ConfigError(f"speed doit être un nombre fini > 0 (reçu : {self.speed!r})")
        object.__setattr__(self, "speed", float(self.speed))
        if self.output_mode not in (OUTPUT_JSONL, OUTPUT_MQTT):
            raise ConfigError(f"output_mode inconnu : {self.output_mode!r}")
        if self.max_ticks is not None and self.max_ticks < 1:
            raise ConfigError("max_ticks doit être >= 1")
        if not 1 <= self.broker_port <= 65535:
            raise ConfigError("broker_port hors plage 1..65535")
        if not math.isfinite(self.connect_timeout_s) or self.connect_timeout_s <= 0:
            raise ConfigError("connect_timeout_s doit être un nombre fini > 0")
        if not math.isfinite(self.flush_timeout_s) or self.flush_timeout_s < 0:
            raise ConfigError("flush_timeout_s doit être >= 0")
        if not math.isfinite(self.skew_warning_ms) or self.skew_warning_ms <= 0:
            raise ConfigError("skew_warning_ms doit être un nombre fini > 0")
        if self.loops is not None and (isinstance(self.loops, bool) or not isinstance(self.loops, int)
                                       or self.loops < 1):
            raise ConfigError(f"loops doit être un entier >= 1 ou {LOOPS_INFINITE_TOKEN!r} (reçu : {self.loops!r})")
        if self.loops is None and self.output_mode == OUTPUT_JSONL:
            # D79, D107 : refus dans tous les cas, même avec max_ticks (aucun fichier sans borne).
            raise ConfigError("boucle infinie interdite en sortie JSONL (D79) : utiliser --output-mode mqtt, "
                              "ou un nombre fini de passages (--loops N), éventuellement avec --max-ticks")
        if (isinstance(self.max_pending, bool) or not isinstance(self.max_pending, int)
                or not MAX_PENDING_MIN <= self.max_pending <= MAX_PENDING_MAX):
            raise ConfigError(f"max_pending doit être un entier de {MAX_PENDING_MIN} à {MAX_PENDING_MAX} "
                              f"(reçu : {self.max_pending!r})")
        if not math.isfinite(self.max_disconnected_s) or self.max_disconnected_s <= 0:
            raise ConfigError("max_disconnected_s doit être un nombre fini > 0")
        # D110 : contrôles syntaxiques de la sélection, avant toute lecture de fichier. La borne de N et
        # les identifiants inconnus dépendent de la source : ils sont contrôlés après son chargement.
        if self.replay_patients is not None and self.replay_patient_ids is not None:
            raise ConfigError("--replay-patients et --replay-patient-ids sont exclusifs (D108)")
        if self.replay_patients is not None and (isinstance(self.replay_patients, bool)
                                                 or not isinstance(self.replay_patients, int)
                                                 or self.replay_patients < 1):
            raise ConfigError(f"replay_patients doit être un entier >= 1 (reçu : {self.replay_patients!r})")
        if self.replay_patient_ids is not None:
            try:
                ids = parse_patient_ids(self.replay_patient_ids)
            except SelectionError as exc:
                raise ConfigError(str(exc)) from None
            object.__setattr__(self, "replay_patient_ids", ids)

    @property
    def test_mode(self) -> bool:
        """Isolation D69 : toute vitesse différente de 1.0 est un flux de test."""
        return self.speed != NORMAL_SPEED
