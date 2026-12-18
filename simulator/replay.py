"""Orchestration du rejeu : une seule boucle d'horloge pour les 53 flux (audit J2.2, § 6).

Au top k (k = 0, 1, ...), chaque appareil émet son échantillon k (démarrage simultané, D36).
Échéances absolues sur horloge monotone : top k à t0 + k / speed (pas de dérive cumulée).
Un top en retard est publié immédiatement : aucun échantillon n'est jamais sauté.
event_time ne dépend que de replay_start et sample_index (D46) ; sent_time est lu à la
sérialisation (D47). Ctrl+C : arrêt de la production, attente des accusés, run incomplet (D68).
"""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Protocol

from simulator.contract import (MQTT_QOS, MQTT_RETAIN, PRODUCTION_TOPIC_ROOT, TEST_TOPIC_ROOT, RunContext,
                                build_message, event_time, new_run_id, serialize, topic_for, truncate_to_ms)
from simulator.config import DEFAULT_SKEW_WARNING_MS
from simulator.manifest import (REASON_INTERRUPTED, REASON_MAX_TICKS, REASON_PUBLISH_FAILURES,
                                REASON_UNACKNOWLEDGED, STATUS_COMPLETED, STATUS_INCOMPLETE, RunManifest,
                                SkewStats)
from simulator.publisher import Publisher
from simulator.reference import DeviceAssignment
from simulator.source import SourceIntegrity, SourceSample, patient_number

log = logging.getLogger(__name__)


class Clock(Protocol):
    def monotonic(self) -> float: ...
    def now_utc(self) -> datetime: ...
    def sleep(self, seconds: float, stop: threading.Event) -> None: ...


class SystemClock:
    SLICE_S = 0.1  # sommeil découpé : réactif à Ctrl+C (Windows) et aux demandes d'arrêt

    def monotonic(self) -> float:
        return time.monotonic()

    def now_utc(self) -> datetime:
        return datetime.now(timezone.utc)

    def sleep(self, seconds: float, stop: threading.Event) -> None:
        end = time.monotonic() + seconds
        while not stop.is_set():
            remaining = end - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(remaining, self.SLICE_S))


@dataclass(frozen=True)
class Stream:
    assignment: DeviceAssignment
    samples: tuple[SourceSample, ...]
    topic: str


class ReplayRunner:
    def __init__(self, recordings: dict[str, tuple[SourceSample, ...]],
                 assignments: dict[str, DeviceAssignment], publisher: Publisher, integrity: SourceIntegrity,
                 *, speed: float, test_mode: bool, max_ticks: int | None = None,
                 flush_timeout_s: float = 10.0, skew_warning_ms: float = DEFAULT_SKEW_WARNING_MS,
                 clock: Clock | None = None,
                 on_manifest: Callable[[RunManifest], None] | None = None,
                 run_id_factory: Callable[[], str] = new_run_id):
        if test_mode != (speed != 1.0):
            raise ValueError("isolation D69 : test_mode doit être vrai si et seulement si speed != 1.0")
        self.publisher = publisher
        self.integrity = integrity
        self.speed = float(speed)
        self.test_mode = test_mode
        self.max_ticks = max_ticks
        self.flush_timeout_s = flush_timeout_s
        if not skew_warning_ms > 0:
            raise ValueError("skew_warning_ms doit être > 0")
        self.skew_warning_ms = float(skew_warning_ms)
        self.clock = clock or SystemClock()
        self.on_manifest = on_manifest or (lambda manifest: None)
        self.run_id_factory = run_id_factory
        self._stop = threading.Event()
        # Ordre déterministe : patients triés par numéro.
        self.streams = [
            Stream(assignments[pid], recordings[pid], topic_for(assignments[pid].device_id, test_mode=test_mode))
            for pid in sorted(recordings, key=patient_number)
        ]

    def request_stop(self) -> None:
        self._stop.set()

    def run(self) -> RunManifest:
        clock = self.clock
        started_at = clock.now_utc()
        ctx = RunContext(self.run_id_factory(), truncate_to_ms(started_at), self.speed)
        full_ticks = max(len(s.samples) for s in self.streams)
        planned = min(full_ticks, self.max_ticks) if self.max_ticks else full_ticks
        manifest = RunManifest(
            run_id=ctx.run_id, replay_start=ctx.replay_start, speed=self.speed, test_mode=self.test_mode,
            topic_root=TEST_TOPIC_ROOT if self.test_mode else PRODUCTION_TOPIC_ROOT,
            source_sha256=self.integrity.sha256, expected_source_sha256=self.integrity.expected_sha256,
            source_sha256_matches_expected=self.integrity.matches_expected,
            source_sha256_mismatch_accepted=self.integrity.mismatch_accepted,
            expected_messages_per_device={s.assignment.device_id: len(s.samples) for s in self.streams},
            publisher=self.publisher.describe(), started_at=started_at)
        stats = manifest.stats
        stats.ticks_planned = planned
        stats.messages_published_per_device = {s.assignment.device_id: 0 for s in self.streams}
        stats.sent_minus_event = skew = SkewStats(warning_threshold_ms=self.skew_warning_ms)
        stats.mqtt = self.publisher.connection_stats()
        sequences = {s.assignment.device_id: 0 for s in self.streams}
        self.on_manifest(manifest)
        log.info("run %s démarré : %d appareils, %d tops, speed=%s, racine de topic=%s",
                 ctx.run_id, len(self.streams), planned, self.speed, manifest.topic_root)

        interrupted = False
        t0 = clock.monotonic()
        try:
            for k in range(planned):
                deadline = t0 + k / self.speed
                delay = deadline - clock.monotonic()
                if delay > 0:
                    clock.sleep(delay, self._stop)
                if self._stop.is_set():
                    interrupted = True
                    break
                stats.max_tick_lag_ms = max(stats.max_tick_lag_ms, (clock.monotonic() - deadline) * 1000)
                stats.ticks_started += 1
                for stream in self.streams:
                    if k >= len(stream.samples):
                        continue
                    device_id = stream.assignment.device_id
                    sample = stream.samples[k]
                    sequence = sequences[device_id]
                    if sequence != sample.sample_index:  # D49 (invariant V1)
                        raise AssertionError(f"{device_id} : sequence {sequence} != sample_index {sample.sample_index}")
                    sent_time = truncate_to_ms(clock.now_utc())
                    payload = serialize(build_message(ctx, device_id, sample, sequence, sent_time=sent_time))
                    self.publisher.publish(stream.topic, payload, qos=MQTT_QOS, retain=MQTT_RETAIN)
                    sequences[device_id] = sequence + 1
                    stats.messages_published_per_device[device_id] += 1
                    # Observation seulement (D71) : aucun effet sur la cadence ni sur les horloges.
                    skew_ms = round((sent_time - event_time(ctx.replay_start, sample.sample_index))
                                    .total_seconds() * 1000)
                    if skew.record(skew_ms) and skew.beyond_warning_count == 1:
                        log.warning("sent_time précède event_time de %d ms (%s, sequence %d) : au-delà du seuil "
                                    "de %.0f ms. Dérive horloge système / horloge monotone ; le rejeu continue.",
                                    -skew_ms, device_id, sequence, self.skew_warning_ms)
                stats.ticks_completed += 1
        except KeyboardInterrupt:
            interrupted = True
            log.warning("interruption (Ctrl+C) : arrêt de la production de messages")

        try:
            result = self.publisher.flush(self.flush_timeout_s)
        except KeyboardInterrupt:
            interrupted = True
            log.warning("seconde interruption pendant l'attente des accusés : abandon de l'attente")
            result = self.publisher.flush(0)
        stats.messages_published = result.published
        stats.messages_acknowledged = result.acknowledged
        stats.messages_pending = result.pending
        stats.messages_failed = result.failed
        stats.mqtt = mqtt = self.publisher.connection_stats()  # après l'attente des accusés (D74)
        if mqtt and (mqtt["disconnections"] or mqtt["reconnections"] or mqtt["failed_reconnect_attempts"]):
            log.warning("connexion MQTT pendant le run : %d déconnexion(s), %d reconnexion(s), "
                        "%d tentative(s) de reconnexion échouée(s)", mqtt["disconnections"],
                        mqtt["reconnections"], mqtt["failed_reconnect_attempts"])

        reasons = []
        if interrupted:
            reasons.append(REASON_INTERRUPTED)
        elif stats.ticks_completed < full_ticks:
            reasons.append(REASON_MAX_TICKS)
        if result.pending:
            reasons.append(REASON_UNACKNOWLEDGED)
        if result.failed:
            reasons.append(REASON_PUBLISH_FAILURES)
        if skew.beyond_warning_count:
            log.warning("%d message(s) avec sent_time antérieur à event_time de plus de %.0f ms (écart minimal %d ms)",
                        skew.beyond_warning_count, self.skew_warning_ms, skew.min_ms)
        manifest.incomplete_reasons = reasons
        manifest.status = STATUS_INCOMPLETE if reasons else STATUS_COMPLETED
        manifest.ended_at = clock.now_utc()
        self.on_manifest(manifest)
        log.info("run %s terminé : %s %s ; publiés=%d acquittés=%d en attente=%d échecs=%d ; retard max=%.1f ms",
                 ctx.run_id, manifest.status, reasons or "", result.published, result.acknowledged,
                 result.pending, result.failed, stats.max_tick_lag_ms)
        return manifest
