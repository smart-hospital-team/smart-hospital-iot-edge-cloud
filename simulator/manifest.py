"""Manifeste de run (D54), écrit en JSON local runs/<run_id>.json (D62).

Le manifeste est réécrit au démarrage (status "running") puis à la fin ("completed" ou
"incomplete"). Dans les runs à plusieurs passages ou infinis, il est aussi réécrit à chaque point
de contrôle (D104). Son transport vers l'Edge n'est pas encore conçu (D55).

Additivité stricte (D100) : aucune clé existante ne change de forme ; les informations de J2.4.1-B
sont dans de nouveaux éléments (updated_at, plan, termination, limits, liveness, stats.protection,
stats.clock) ; J2.4.2 ajoute replay_selection (D113). J2.4.3 (D123) : mode "replay" ou "synthetic" ;
en Synthetic, source et replay_selection valent null et le bloc synthetic décrit le générateur ; en
Replay, le seul ajout est synthetic = null (dernière clé), les autres clés et valeurs sont inchangées.
J2.4.4 (D135) : mode "hybrid" ; source, replay_selection et synthetic sont tous renseignés ; aucune
clé nouvelle, les manifestes Replay et Synthetic restent inchangés.
J2.5.2-A (D148, D164) : clé « scenario », en dernière position, SEULEMENT si un scénario est actif. Un run
ordinaire n'a ni clé « scenario » ni « scenario: null » : son manifeste est inchangé.

Verrou de vivacité (D103) : runs/<run_id>.lock, tenu pendant le run ; classify_run() reconnaît, en
lecture seule, un run actif, terminé, orphelin ou indéterminé. Le statut "abandoned" est réservé :
le simulateur ne l'écrit jamais.
"""
from __future__ import annotations

import copy
import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from simulator import SIMULATOR_VERSION
from simulator.config import DEFAULT_SKEW_WARNING_MS
from simulator.contract import SCHEMA_VERSION, SOURCE_DATASET, SOURCE_FILE, format_utc_ms

MODE_REPLAY = "replay"
MODE_SYNTHETIC = "synthetic"    # D123
MODE_HYBRID = "hybrid"          # D135 : Replay et Synthetic dans le même run

STATUS_RUNNING = "running"
STATUS_COMPLETED = "completed"
STATUS_INCOMPLETE = "incomplete"
STATUS_ABANDONED = "abandoned"   # D103 : réservé (marquage explicite futur), jamais écrit par le simulateur

REASON_INTERRUPTED = "interrupted"
REASON_MAX_TICKS = "max_ticks_limit"
REASON_UNACKNOWLEDGED = "unacknowledged_messages"
REASON_PUBLISH_FAILURES = "publish_failures"
REASON_INTERNAL_ERROR = "internal_error"            # D100 (nom proposé par D81)
REASON_PENDING_LIMIT = "pending_limit_exceeded"     # D101
REASON_BROKER_UNAVAILABLE = "broker_unavailable"    # D101

# Cause de fin de la production (termination.cause, D100).
CAUSE_PLAN_COMPLETED = "plan_completed"
CAUSE_MAX_TICKS = "max_ticks"
CAUSE_STOP_REQUESTED = "stop_requested"
CAUSE_PENDING_LIMIT = REASON_PENDING_LIMIT
CAUSE_BROKER_UNAVAILABLE = REASON_BROKER_UNAVAILABLE
CAUSE_INTERNAL_ERROR = REASON_INTERNAL_ERROR
CAUSE_INTERRUPTED = "interrupted"

# Classes de classify_run (D103).
RUN_TERMINATED = "terminated"
RUN_ACTIVE = "active"
RUN_ORPHANED = "orphaned"
RUN_INDETERMINATE = "indeterminate"


@dataclass
class SkewStats:
    """Écart sent_time - event_time (ms) des messages publiés.

    Il peut être négatif à vitesse 1.0 : les tops suivent l'horloge monotone alors que
    sent_time est lu sur l'horloge système (D71). Simple observation : n'influence pas le rejeu.
    """
    warning_threshold_ms: float = DEFAULT_SKEW_WARNING_MS
    min_ms: int | None = None
    max_ms: int | None = None
    negative_count: int = 0
    beyond_warning_count: int = 0

    def record(self, skew_ms: int) -> bool:
        """Enregistre un écart ; renvoie True s'il dépasse le seuil d'avertissement (écart négatif)."""
        self.min_ms = skew_ms if self.min_ms is None else min(self.min_ms, skew_ms)
        self.max_ms = skew_ms if self.max_ms is None else max(self.max_ms, skew_ms)
        if skew_ms < 0:
            self.negative_count += 1
        if skew_ms < -self.warning_threshold_ms:
            self.beyond_warning_count += 1
            return True
        return False

    def to_dict(self) -> dict:
        return {"min": self.min_ms, "max": self.max_ms, "negative_count": self.negative_count,
                "warning_threshold_ms": self.warning_threshold_ms,
                "beyond_warning_count": self.beyond_warning_count}


@dataclass
class ClockStats:
    """Surveillance du temps (D105, option B), indépendante de la vitesse de simulation.

    drift_ms : dérive de l'horloge système par rapport à l'horloge monotone depuis t0, mesurée au
    début de chaque tick : (système - système(t0)) - (monotone - t0). L'accélération volontaire
    n'y apparaît pas. Simple observation : aucune correction de l'horloge (D80).
    sent_minus_event_last_ms : dernier écart sent_time - event_time (complète stats.sent_minus_event_ms).
    """
    drift_min_ms: int | None = None
    drift_max_ms: int | None = None
    drift_last_ms: int | None = None
    drift_beyond_warning_count: int = 0
    sent_minus_event_last_ms: int | None = None

    def record_drift(self, drift_ms: int, threshold_ms: float) -> bool:
        """Enregistre une dérive ; renvoie True si |dérive| dépasse le seuil."""
        self.drift_min_ms = drift_ms if self.drift_min_ms is None else min(self.drift_min_ms, drift_ms)
        self.drift_max_ms = drift_ms if self.drift_max_ms is None else max(self.drift_max_ms, drift_ms)
        self.drift_last_ms = drift_ms
        if abs(drift_ms) > threshold_ms:
            self.drift_beyond_warning_count += 1
            return True
        return False

    def to_dict(self) -> dict:
        return {"drift_ms": {"min": self.drift_min_ms, "max": self.drift_max_ms, "last": self.drift_last_ms,
                             "beyond_warning_count": self.drift_beyond_warning_count},
                "sent_minus_event_last_ms": self.sent_minus_event_last_ms}


@dataclass
class RunStats:
    ticks_planned: int | None = 0         # None : boucle infinie sans --max-ticks (D100)
    ticks_started: int = 0
    ticks_completed: int = 0
    messages_published: int = 0
    messages_acknowledged: int = 0
    messages_pending: int = 0
    messages_failed: int = 0
    max_tick_lag_ms: float = 0.0
    # Messages PRODUITS par appareil, refus de paho compris (dette DT2 de l'audit, D100 : invariant C1).
    messages_published_per_device: dict[str, int] = field(default_factory=dict)
    sent_minus_event: SkewStats = field(default_factory=SkewStats)
    # D74 : compteurs de connexion MQTT (disconnections, reconnections, failed_reconnect_attempts) ;
    # None hors MQTT (JSONL).
    mqtt: dict | None = None
    # D101 : max_pending_observed, max_disconnected_s_observed ; None si la protection est désactivée.
    protection: dict | None = None
    clock: ClockStats = field(default_factory=ClockStats)   # D105


@dataclass
class RunManifest:
    run_id: str
    replay_start: datetime
    speed: float
    test_mode: bool
    topic_root: str
    source_sha256: str | None                   # None en mode Synthetic (aucune source lue, D123)
    expected_source_sha256: str | None
    source_sha256_matches_expected: bool | None
    source_sha256_mismatch_accepted: bool | None
    expected_messages_per_device: dict[str, int] | None   # None : run infini en cours (D100)
    publisher: dict
    started_at: datetime
    status: str = STATUS_RUNNING
    incomplete_reasons: list[str] = field(default_factory=list)
    ended_at: datetime | None = None
    stats: RunStats = field(default_factory=RunStats)
    # J2.4.1-B (D100, D103, D104), éléments additifs :
    updated_at: datetime | None = None    # instant de la dernière écriture
    plan: dict = field(default_factory=dict)          # loops_requested, ticks_per_loop, ticks_planned, ...
    termination: dict | None = None       # cause, signal, error ; None pendant le run
    limits: dict | None = None            # max_pending, max_disconnected_s, flush_timeout_s ; None sans protection
    liveness: dict = field(default_factory=dict)      # lock_file, pid, checkpoint_interval_s
    # J2.4.2 (D113), élément additif toujours présent : strategy, requested, patient_ids, device_ids, count.
    # None en mode Synthetic (D123, amende D113 : la clé reste présente).
    replay_selection: dict | None = field(default_factory=dict)
    # J2.4.3 (D123) : mode du run et description du générateur (None en Replay).
    mode: str = MODE_REPLAY
    synthetic: dict | None = None
    # J2.5.2-A (D148, D164) : bloc du scénario actif ; None = run ordinaire, et aucune clé n'est écrite.
    scenario: dict | None = None

    @property
    def expected_messages_total(self) -> int | None:
        if self.expected_messages_per_device is None:
            return None
        return sum(self.expected_messages_per_device.values())

    def to_dict(self) -> dict:
        s = self.stats
        d = {
            "run_id": self.run_id,
            "mode": self.mode,
            "status": self.status,
            "incomplete_reasons": list(self.incomplete_reasons),
            "schema_version": SCHEMA_VERSION,
            "simulator_version": SIMULATOR_VERSION,
            "replay_start": format_utc_ms(self.replay_start),
            "speed": self.speed,
            "isolation": {"test_mode": self.test_mode, "topic_root": self.topic_root},
            "source": {
                "dataset": SOURCE_DATASET,
                "file": SOURCE_FILE,
                "sha256": self.source_sha256,
                "expected_sha256": self.expected_source_sha256,
                "sha256_matches_expected": self.source_sha256_matches_expected,
                "sha256_mismatch_accepted": self.source_sha256_mismatch_accepted,
            } if self.mode in (MODE_REPLAY, MODE_HYBRID) else None,          # D123, D135 : dès qu'il y a du Replay
            "expected_messages_total": self.expected_messages_total,
            "expected_messages_per_device": (dict(self.expected_messages_per_device)
                                             if self.expected_messages_per_device is not None else None),
            "publisher": dict(self.publisher),
            "started_at": format_utc_ms(self.started_at),
            "ended_at": format_utc_ms(self.ended_at) if self.ended_at else None,
            "stats": {
                "ticks_planned": s.ticks_planned,
                "ticks_started": s.ticks_started,
                "ticks_completed": s.ticks_completed,
                "messages_published": s.messages_published,
                "messages_acknowledged": s.messages_acknowledged,
                "messages_pending": s.messages_pending,
                "messages_failed": s.messages_failed,
                "max_tick_lag_ms": round(s.max_tick_lag_ms, 3),
                "sent_minus_event_ms": s.sent_minus_event.to_dict(),
                "mqtt": dict(s.mqtt) if s.mqtt is not None else None,
                "messages_published_per_device": dict(s.messages_published_per_device),
                "protection": dict(s.protection) if s.protection is not None else None,
                "clock": s.clock.to_dict(),
            },
            "updated_at": format_utc_ms(self.updated_at) if self.updated_at else None,
            "plan": dict(self.plan),
            "termination": dict(self.termination) if self.termination is not None else None,
            "limits": dict(self.limits) if self.limits is not None else None,
            "liveness": dict(self.liveness),
            "replay_selection": dict(self.replay_selection) if self.replay_selection is not None else None,
            "synthetic": copy.deepcopy(self.synthetic),
        }
        if self.scenario is not None:          # D148 : exception explicite à « clé toujours présente »
            d["scenario"] = copy.deepcopy(self.scenario)
        return d


def manifest_path(runs_dir: Path, run_id: str) -> Path:
    return runs_dir / f"{run_id}.json"


def write_manifest(manifest: RunManifest, path: Path) -> None:
    """Écriture atomique (fichier temporaire puis remplacement)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest.to_dict(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


# -- Verrou de vivacité (D103) ------------------------------------------------------------------
def lock_path(runs_dir: Path, run_id: str) -> Path:
    return runs_dir / f"{run_id}.lock"


def _try_lock(f) -> bool:
    """Verrou exclusif non bloquant sur le premier octet du fichier ; False s'il est détenu ailleurs."""
    f.seek(0)
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _unlock(f) -> None:
    f.seek(0)
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)


class LockError(OSError):
    """Le verrou d'un run est déjà détenu."""


class RunLock:
    """Verrou exclusif runs/<run_id>.lock, tenu pendant tout le run (D103).

    Le système d'exploitation le libère à la mort du processus, quelle qu'en soit la cause. Sous
    Windows, le fichier verrouillé ne peut pas être supprimé par un autre processus.
    """

    def __init__(self, path: Path):
        self.path = path
        self._file = None

    @property
    def held(self) -> bool:
        return self._file is not None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        f = open(self.path, "a+b")
        if not _try_lock(f):
            f.close()
            raise LockError(f"verrou déjà détenu : {self.path}")
        self._file = f

    def release(self) -> None:
        """Relâche le verrou puis supprime le fichier (après l'écriture finale du manifeste). Idempotent."""
        f, self._file = self._file, None
        if f is None:
            return
        try:
            _unlock(f)
        finally:
            f.close()
        self.path.unlink(missing_ok=True)


def classify_run(runs_dir: Path, run_id: str) -> str:
    """Classe un run en LECTURE SEULE (D103) : aucun fichier n'est créé, modifié ni supprimé.

    - RUN_TERMINATED : statut final (completed, incomplete ou abandoned) ;
    - RUN_ACTIVE : statut running et verrou détenu par un processus vivant ;
    - RUN_ORPHANED : statut running et verrou libre : le processus est mort sans écriture finale ;
    - RUN_INDETERMINATE : statut running sans fichier de verrou (copie, ancienne version, suppression).
    Aucune règle fondée sur l'âge d'un fichier. Fiable sur la machine du run seulement.
    """
    manifest = manifest_path(runs_dir, run_id)

    def status() -> str:
        return json.loads(manifest.read_text(encoding="utf-8")).get("status")

    if status() != STATUS_RUNNING:
        return RUN_TERMINATED
    try:
        f = open(lock_path(runs_dir, run_id), "rb")   # lecture seule : jamais de création
    except FileNotFoundError:
        return RUN_INDETERMINATE
    with f:
        if not _try_lock(f):
            return RUN_ACTIVE
        try:
            # Verrou obtenu : le détenteur l'a relâché. S'il s'est terminé normalement, son écriture
            # finale précède la libération ; on relit donc le statut avant de conclure.
            return RUN_ORPHANED if status() == STATUS_RUNNING else RUN_TERMINATED
        finally:
            _unlock(f)
