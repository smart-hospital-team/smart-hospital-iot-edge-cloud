"""Orchestration du rejeu : une seule boucle d'horloge pour tous les flux (audit J2.2, § 6 ; J2.4.1-B).

Plan de run (D97) : un passage dure L ticks, où L est la longueur du plus long enregistrement. Au
tick k, chaque appareil émet son échantillon i = k mod L s'il existe ; sinon il se tait (silence,
D99), et tous reprennent ensemble au passage suivant. Un passage par défaut, N passages, ou une
boucle infinie (MQTT seulement, D79). --max-ticks plafonne k.

Échéances absolues sur horloge monotone : tick k à t0 + k / speed (pas de dérive cumulée, t0 unique).
Un tick en retard est publié immédiatement : aucun échantillon n'est jamais sauté.
Le tick k est transmis dans simulation.tick (D91) : event_time = replay_start + k s (D77) ;
sent_time est lu à la sérialisation (D47).

Frontière de tick, avant toute production (D101, D102, D104) : protection contre l'accumulation,
puis arrêt demandé, puis point de contrôle du manifeste. Un arrêt n'y produit jamais de tick partiel.
Toute exception conduit à une fermeture contrôlée (D81) : attente des accusés, manifeste final,
raison internal_error (D100). KeyboardInterrupt (second signal, ou Ctrl+C hors du fil principal)
reste un arrêt forcé (D68, D102).
"""
from __future__ import annotations

import logging
import math
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Protocol

from simulator.contract import (MQTT_QOS, MQTT_RETAIN, PRODUCTION_TOPIC_ROOT, TEST_TOPIC_ROOT, RunContext,
                                build_message, event_time, new_run_id, serialize, topic_for, truncate_to_ms)
from simulator.config import CHECKPOINT_INTERVAL_S, DEFAULT_LOOPS, DEFAULT_SKEW_WARNING_MS, NORMAL_SPEED
from simulator.manifest import (CAUSE_BROKER_UNAVAILABLE, CAUSE_INTERNAL_ERROR, CAUSE_INTERRUPTED,
                                CAUSE_MAX_TICKS, CAUSE_PENDING_LIMIT, CAUSE_PLAN_COMPLETED,
                                CAUSE_STOP_REQUESTED, REASON_INTERNAL_ERROR, REASON_INTERRUPTED,
                                REASON_MAX_TICKS, REASON_PUBLISH_FAILURES, REASON_UNACKNOWLEDGED,
                                STATUS_COMPLETED, STATUS_INCOMPLETE, ClockStats, RunManifest, SkewStats)
from simulator.publisher import FlushResult, Publisher
from simulator.reference import DeviceAssignment
from simulator.selection import selection_of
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
                 run_id_factory: Callable[[], str] = new_run_id,
                 loops: int | None = DEFAULT_LOOPS,
                 max_pending: int | None = None, max_disconnected_s: float | None = None,
                 checkpoint_interval_s: float = CHECKPOINT_INTERVAL_S,
                 lock_file: str | None = None,
                 replay_selection: dict | None = None):
        """Les paramètres de J2.4.1-B sont facultatifs ; leurs valeurs par défaut reproduisent le
        comportement d'un passage unique.

        loops : nombre de passages (D97), ou None pour une boucle infinie (refusée en JSONL, D79).
        max_pending, max_disconnected_s : protection contre l'accumulation (D101). None : limite
        désactivée (valeur par défaut ; la CLI les active en MQTT).
        checkpoint_interval_s : points de contrôle du manifeste, en secondes de l'échéancier (D104).
        lock_file : nom du fichier de verrou tenu par l'appelant (D103), reporté dans le manifeste.
        replay_selection : description de la sélection des patients (D113), reportée telle quelle dans le
        manifeste ; recordings et assignments sont alors déjà filtrés (simulator.selection). Sans elle,
        la sélection « all » des enregistrements reçus est enregistrée.
        """
        if test_mode != (speed != 1.0):
            raise ValueError("isolation D69 : test_mode doit être vrai si et seulement si speed != 1.0")
        if loops is not None and (isinstance(loops, bool) or not isinstance(loops, int) or loops < 1):
            raise ValueError("loops doit être un entier >= 1, ou None (boucle infinie)")
        if loops is None and publisher.describe().get("type") == "jsonl":
            raise ValueError("boucle infinie interdite en sortie JSONL (D79, D107)")
        if max_pending is not None and (isinstance(max_pending, bool) or not isinstance(max_pending, int)
                                        or max_pending < 1):
            raise ValueError("max_pending doit être un entier >= 1, ou None")
        if max_disconnected_s is not None and not (math.isfinite(max_disconnected_s) and max_disconnected_s > 0):
            raise ValueError("max_disconnected_s doit être un nombre fini > 0, ou None")
        if not (math.isfinite(checkpoint_interval_s) and checkpoint_interval_s > 0):
            raise ValueError("checkpoint_interval_s doit être un nombre fini > 0")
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
        self.loops = loops
        self.max_pending = max_pending
        self.max_disconnected_s = None if max_disconnected_s is None else float(max_disconnected_s)
        self.checkpoint_interval_s = float(checkpoint_interval_s)
        self.lock_file = lock_file
        self._stop = threading.Event()
        self._stop_signal: str | None = None
        # Ordre déterministe : patients triés par numéro.
        self.streams = [
            Stream(assignments[pid], recordings[pid], topic_for(assignments[pid].device_id, test_mode=test_mode))
            for pid in sorted(recordings, key=patient_number)
        ]
        # D113 : la sélection décrite doit être exactement celle des flux (même ordre numérique).
        self.replay_selection = dict(replay_selection) if replay_selection is not None else \
            selection_of(recordings, assignments).to_dict()
        if (self.replay_selection.get("patient_ids") != [s.assignment.patient_id for s in self.streams]
                or self.replay_selection.get("device_ids") != [s.assignment.device_id for s in self.streams]):
            raise ValueError("replay_selection incohérente avec les enregistrements reçus (D113)")

    def request_stop(self, signal_name: str | None = None) -> None:
        """Demande d'arrêt (D102) : la production s'arrête à la frontière du tick suivant.

        signal_name : nom du signal (SIGINT, SIGTERM, SIGBREAK), ou None pour un appel programmatique.
        """
        if not self._stop.is_set():
            self._stop_signal = signal_name
        self._stop.set()

    def _write(self, manifest: RunManifest) -> None:
        manifest.updated_at = self.clock.now_utc()
        self.on_manifest(manifest)

    def _flush_without_wait(self, stats) -> FlushResult:
        """Compteurs du publieur sans attente ; repli si le publieur lui-même est en défaut."""
        try:
            return self.publisher.flush(0)
        except Exception as exc:  # noqa: BLE001 : fermeture contrôlée, rien ne doit s'échapper
            produced = sum(stats.messages_published_per_device.values())
            log.critical("compteurs du publieur indisponibles (%s) : messages produits comptés comme non "
                         "acquittés", exc)
            return FlushResult(produced, 0, produced, 0)

    def _reasons(self, cause: str, error: BaseException | None, forced_in_flush: bool,
                 result: FlushResult) -> list[str]:
        """Ordre des raisons (D100), identique à l'existant pour les cas antérieurs à J2.4.1-B."""
        reasons = []
        if cause in (CAUSE_PENDING_LIMIT, CAUSE_BROKER_UNAVAILABLE):
            reasons.append(cause)
        if error is not None:
            reasons.append(REASON_INTERNAL_ERROR)
        interrupted = (cause == CAUSE_INTERRUPTED or forced_in_flush
                       or (cause == CAUSE_STOP_REQUESTED and self.loops is not None))  # D68 ; D78 pour l'infini
        if interrupted:
            reasons.append(REASON_INTERRUPTED)
        elif cause == CAUSE_MAX_TICKS:
            reasons.append(REASON_MAX_TICKS)
        if result.pending:
            reasons.append(REASON_UNACKNOWLEDGED)
        if result.failed:
            reasons.append(REASON_PUBLISH_FAILURES)
        return reasons

    def run(self) -> RunManifest:
        clock = self.clock
        started_at = clock.now_utc()
        ctx = RunContext(self.run_id_factory(), truncate_to_ms(started_at), self.speed)
        ticks_per_loop = max(len(s.samples) for s in self.streams)           # L (D97)
        infinite = self.loops is None
        plan_ticks = None if infinite else ticks_per_loop * self.loops
        bounds = [b for b in (plan_ticks, self.max_ticks) if b is not None]
        end_tick = min(bounds) if bounds else None                         # None : boucle infinie sans plafond
        periodic = self.loops != 1                                          # D104 : jamais en passage unique
        protection = self.max_pending is not None or self.max_disconnected_s is not None
        normal_speed = self.speed == NORMAL_SPEED
        manifest = RunManifest(
            run_id=ctx.run_id, replay_start=ctx.replay_start, speed=self.speed, test_mode=self.test_mode,
            topic_root=TEST_TOPIC_ROOT if self.test_mode else PRODUCTION_TOPIC_ROOT,
            source_sha256=self.integrity.sha256, expected_source_sha256=self.integrity.expected_sha256,
            source_sha256_matches_expected=self.integrity.matches_expected,
            source_sha256_mismatch_accepted=self.integrity.mismatch_accepted,
            # D97, D100 : len_d × N pour un run fini (non plafonné par max_ticks) ; produits pour un run infini.
            expected_messages_per_device=(None if infinite else
                                          {s.assignment.device_id: len(s.samples) * self.loops
                                           for s in self.streams}),
            publisher=self.publisher.describe(), started_at=started_at)
        manifest.plan = {"loops_requested": self.loops, "ticks_per_loop": ticks_per_loop,
                         "ticks_planned": plan_ticks, "max_ticks": self.max_ticks, "loops_completed": 0}
        manifest.limits = ({"max_pending": self.max_pending, "max_disconnected_s": self.max_disconnected_s,
                            "flush_timeout_s": self.flush_timeout_s} if protection else None)
        manifest.replay_selection = dict(self.replay_selection)              # D113
        manifest.liveness = {"lock_file": self.lock_file, "pid": os.getpid(),
                             "checkpoint_interval_s": self.checkpoint_interval_s if periodic else None}
        stats = manifest.stats
        stats.ticks_planned = end_tick
        stats.messages_published_per_device = {s.assignment.device_id: 0 for s in self.streams}
        stats.sent_minus_event = skew = SkewStats(warning_threshold_ms=self.skew_warning_ms)
        stats.protection = ({"max_pending_observed": 0, "max_disconnected_s_observed": 0.0}
                            if protection else None)
        stats.clock = cstats = ClockStats()
        stats.mqtt = self.publisher.connection_stats()
        sequences = {s.assignment.device_id: 0 for s in self.streams}

        cause: str | None = None
        error: BaseException | None = None
        k = 0
        try:
            self._write(manifest)                                           # écriture initiale (running)
            log.info("run %s démarré : %d appareils, %d ticks par passage, passages=%s, ticks prévus=%s, "
                     "speed=%s, racine de topic=%s", ctx.run_id, len(self.streams), ticks_per_loop,
                     self.loops if self.loops is not None else "infini", end_tick, self.speed, manifest.topic_root)
            t0 = clock.monotonic()
            utc0 = clock.now_utc()                    # lecture couplée avec t0 : origine de la dérive (D105)
            next_checkpoint_s = self.checkpoint_interval_s
            window_lag_ms = 0.0
            disconnected_since: float | None = None
            while end_tick is None or k < end_tick:
                deadline = t0 + k / self.speed
                delay = deadline - clock.monotonic()
                if delay > 0:
                    clock.sleep(delay, self._stop)
                now = clock.monotonic()
                # ---- frontière de tick : seuls points d'arrêt et d'écriture (D101, D102, D104) ----
                if protection:
                    pending = self.publisher.pending()
                    if self.publisher.is_connected():
                        disconnected_since = None
                    elif disconnected_since is None:
                        disconnected_since = now
                    disconnected_s = 0.0 if disconnected_since is None else now - disconnected_since
                    prot = stats.protection
                    prot["max_pending_observed"] = max(prot["max_pending_observed"], pending)
                    prot["max_disconnected_s_observed"] = max(prot["max_disconnected_s_observed"],
                                                              round(disconnected_s, 3))
                    if self.max_pending is not None and pending >= self.max_pending:
                        cause = CAUSE_PENDING_LIMIT
                        log.error("arrêt protecteur avant le tick %d : %d messages non acquittés (seuil %d, D101)",
                                  k, pending, self.max_pending)
                        break
                    if self.max_disconnected_s is not None and disconnected_s >= self.max_disconnected_s:
                        cause = CAUSE_BROKER_UNAVAILABLE
                        log.error("arrêt protecteur avant le tick %d : broker injoignable depuis %.1f s (seuil "
                                  "%.0f s, D101) ; %d messages non acquittés", k, disconnected_s,
                                  self.max_disconnected_s, pending)
                        break
                if self._stop.is_set():
                    cause = CAUSE_STOP_REQUESTED
                    log.warning("arrêt demandé (%s) : production arrêtée avant le tick %d",
                                self._stop_signal or "appel programmatique", k)
                    break
                if periodic and k / self.speed >= next_checkpoint_s:
                    while next_checkpoint_s <= k / self.speed:
                        next_checkpoint_s += self.checkpoint_interval_s
                    snapshot = self.publisher.flush(0)                     # compteurs, sans attente
                    stats.messages_published, stats.messages_acknowledged = snapshot.published, snapshot.acknowledged
                    stats.messages_pending, stats.messages_failed = snapshot.pending, snapshot.failed
                    stats.mqtt = self.publisher.connection_stats()
                    manifest.plan["loops_completed"] = stats.ticks_completed // ticks_per_loop
                    self._write(manifest)
                    log.info("point de contrôle : tick %d, passage %d, %d messages produits, %d en attente ; "
                             "dérive d'horloge %s ms, dernier écart sent_time - event_time %s ms, retard max "
                             "%.1f ms (fenêtre)", k, k // ticks_per_loop,
                             sum(stats.messages_published_per_device.values()), snapshot.pending,
                             cstats.drift_last_ms, cstats.sent_minus_event_last_ms, window_lag_ms)
                    window_lag_ms = 0.0
                lag_ms = (now - deadline) * 1000
                stats.max_tick_lag_ms = max(stats.max_tick_lag_ms, lag_ms)
                window_lag_ms = max(window_lag_ms, lag_ms)
                # D105 : dérive de l'horloge système par rapport à l'horloge monotone, indépendante de speed.
                drift_ms = round(((clock.now_utc() - utc0).total_seconds() - (now - t0)) * 1000)
                if (cstats.record_drift(drift_ms, self.skew_warning_ms) and cstats.drift_beyond_warning_count == 1
                        and not normal_speed):
                    log.warning("dérive d'horloge de %d ms au tick %d (horloge système contre horloge monotone) : "
                                "au-delà du seuil de %.0f ms. Aucune correction (D80, D105) ; le rejeu continue.",
                                drift_ms, k, self.skew_warning_ms)
                stats.ticks_started += 1
                loop_index, i = divmod(k, ticks_per_loop)
                for stream in self.streams:
                    length = len(stream.samples)
                    if i >= length:
                        continue                                            # silence (D99, stratégie S2)
                    device_id = stream.assignment.device_id
                    sample = stream.samples[i]
                    sequence = sequences[device_id]
                    if sample.sample_index != i or sequence != loop_index * length + i:      # D99
                        raise AssertionError(f"{device_id} : tick {k}, passage {loop_index}, sample_index "
                                             f"{sample.sample_index} (attendu {i}), sequence {sequence} "
                                             f"(attendu {loop_index * length + i})")
                    sent_time = truncate_to_ms(clock.now_utc())
                    payload = serialize(build_message(ctx, device_id, sample, sequence, tick=k,
                                                      sent_time=sent_time))
                    self.publisher.publish(stream.topic, payload, qos=MQTT_QOS, retain=MQTT_RETAIN)
                    sequences[device_id] = sequence + 1
                    stats.messages_published_per_device[device_id] += 1
                    # Observation seulement (D71) : aucun effet sur la cadence ni sur les horloges.
                    skew_ms = round((sent_time - event_time(ctx.replay_start, k)).total_seconds() * 1000)
                    cstats.sent_minus_event_last_ms = skew_ms
                    # D105 : à une autre vitesse que 1.0, l'écart est structurel ; seule la dérive est signalée.
                    if skew.record(skew_ms) and skew.beyond_warning_count == 1 and normal_speed:
                        log.warning("sent_time précède event_time de %d ms (%s, sequence %d) : au-delà du seuil "
                                    "de %.0f ms. Dérive horloge système / horloge monotone ; le rejeu continue.",
                                    -skew_ms, device_id, sequence, self.skew_warning_ms)
                stats.ticks_completed += 1
                k += 1
            else:
                cause = CAUSE_PLAN_COMPLETED if plan_ticks is not None and k >= plan_ticks else CAUSE_MAX_TICKS
        except KeyboardInterrupt:
            cause = CAUSE_INTERRUPTED
            log.warning("interruption (Ctrl+C) : arrêt de la production de messages")
        except Exception as exc:  # noqa: BLE001 : D81, toute exception conduit à une fermeture contrôlée
            cause, error = CAUSE_INTERNAL_ERROR, exc
            log.error("erreur interne pendant le run (%s : %s) : arrêt de la production, fermeture contrôlée "
                      "(D81)", type(exc).__name__, exc, exc_info=True)

        # ---- fermeture contrôlée, toujours exécutée (D78, D81) ----
        forced_in_flush = False
        try:
            result = self.publisher.flush(self.flush_timeout_s)
        except KeyboardInterrupt:
            forced_in_flush = True
            log.warning("seconde interruption pendant l'attente des accusés : abandon de l'attente")
            result = self._flush_without_wait(stats)
        except Exception as exc:  # noqa: BLE001
            error = error or exc
            log.error("erreur pendant l'attente des accusés (%s : %s)", type(exc).__name__, exc, exc_info=True)
            result = self._flush_without_wait(stats)
        stats.messages_published = result.published
        stats.messages_acknowledged = result.acknowledged
        stats.messages_pending = result.pending
        stats.messages_failed = result.failed
        stats.mqtt = mqtt = self.publisher.connection_stats()  # après l'attente des accusés (D74)
        if mqtt and (mqtt["disconnections"] or mqtt["reconnections"] or mqtt["failed_reconnect_attempts"]):
            log.warning("connexion MQTT pendant le run : %d déconnexion(s), %d reconnexion(s), "
                        "%d tentative(s) de reconnexion échouée(s)", mqtt["disconnections"],
                        mqtt["reconnections"], mqtt["failed_reconnect_attempts"])
        if result.failed:
            log.error("%d publication(s) refusée(s) pendant le run (bilan final, D101)", result.failed)
        if skew.beyond_warning_count and normal_speed:
            log.warning("%d message(s) avec sent_time antérieur à event_time de plus de %.0f ms (écart minimal %d ms)",
                        skew.beyond_warning_count, self.skew_warning_ms, skew.min_ms)
        if cstats.drift_beyond_warning_count and not normal_speed:
            log.warning("%d tick(s) avec une dérive d'horloge au-delà de %.0f ms (dérive finale %s ms, extrêmes "
                        "%s / %s ms) ; aucune correction (D105)", cstats.drift_beyond_warning_count,
                        self.skew_warning_ms, cstats.drift_last_ms, cstats.drift_min_ms, cstats.drift_max_ms)

        def finalize() -> None:
            manifest.incomplete_reasons = self._reasons(cause, error, forced_in_flush, result)
            manifest.status = STATUS_INCOMPLETE if manifest.incomplete_reasons else STATUS_COMPLETED
            manifest.termination = {"cause": cause, "signal": self._stop_signal,
                                    "error": f"{type(error).__name__}: {error}" if error is not None else None}

        manifest.plan["loops_completed"] = stats.ticks_completed // ticks_per_loop
        if infinite:  # D100 : les messages attendus d'un run infini sont les messages produits
            manifest.expected_messages_per_device = dict(sequences)
        manifest.ended_at = clock.now_utc()
        finalize()
        try:
            self._write(manifest)
        except Exception as exc:  # noqa: BLE001
            error = error or exc
            finalize()
            log.critical("écriture finale du manifeste impossible (%s : %s) : le fichier garde son dernier état "
                         "écrit ; une fois le verrou relâché, le run sera reconnu comme orphelin (D103)",
                         type(exc).__name__, exc)
        log.info("run %s terminé : %s %s (%s) ; publiés=%d acquittés=%d en attente=%d échecs=%d ; ticks=%d, "
                 "passages complets=%d ; retard max=%.1f ms", ctx.run_id, manifest.status,
                 manifest.incomplete_reasons or "", cause, result.published, result.acknowledged, result.pending,
                 result.failed, stats.ticks_completed, manifest.plan["loops_completed"], stats.max_tick_lag_ms)
        return manifest
