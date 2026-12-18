"""Manifeste de run (D54), écrit en JSON local runs/<run_id>.json (D62).

Le manifeste est réécrit au démarrage (status "running") puis à la fin ("completed" ou
"incomplete"). Son transport vers l'Edge n'est pas encore conçu (D55).
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from simulator import SIMULATOR_VERSION
from simulator.config import DEFAULT_SKEW_WARNING_MS
from simulator.contract import SCHEMA_VERSION, SOURCE_DATASET, SOURCE_FILE, format_utc_ms

STATUS_RUNNING = "running"
STATUS_COMPLETED = "completed"
STATUS_INCOMPLETE = "incomplete"

REASON_INTERRUPTED = "interrupted"
REASON_MAX_TICKS = "max_ticks_limit"
REASON_UNACKNOWLEDGED = "unacknowledged_messages"
REASON_PUBLISH_FAILURES = "publish_failures"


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
class RunStats:
    ticks_planned: int = 0
    ticks_started: int = 0
    ticks_completed: int = 0
    messages_published: int = 0
    messages_acknowledged: int = 0
    messages_pending: int = 0
    messages_failed: int = 0
    max_tick_lag_ms: float = 0.0
    messages_published_per_device: dict[str, int] = field(default_factory=dict)
    sent_minus_event: SkewStats = field(default_factory=SkewStats)
    # D74 : compteurs de connexion MQTT (disconnections, reconnections, failed_reconnect_attempts) ;
    # None hors MQTT (JSONL).
    mqtt: dict | None = None


@dataclass
class RunManifest:
    run_id: str
    replay_start: datetime
    speed: float
    test_mode: bool
    topic_root: str
    source_sha256: str
    expected_source_sha256: str
    source_sha256_matches_expected: bool
    source_sha256_mismatch_accepted: bool
    expected_messages_per_device: dict[str, int]
    publisher: dict
    started_at: datetime
    status: str = STATUS_RUNNING
    incomplete_reasons: list[str] = field(default_factory=list)
    ended_at: datetime | None = None
    stats: RunStats = field(default_factory=RunStats)

    @property
    def expected_messages_total(self) -> int:
        return sum(self.expected_messages_per_device.values())

    def to_dict(self) -> dict:
        s = self.stats
        return {
            "run_id": self.run_id,
            "mode": "replay",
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
            },
            "expected_messages_total": self.expected_messages_total,
            "expected_messages_per_device": dict(self.expected_messages_per_device),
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
            },
        }


def manifest_path(runs_dir: Path, run_id: str) -> Path:
    return runs_dir / f"{run_id}.json"


def write_manifest(manifest: RunManifest, path: Path) -> None:
    """Écriture atomique (fichier temporaire puis remplacement)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest.to_dict(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)
