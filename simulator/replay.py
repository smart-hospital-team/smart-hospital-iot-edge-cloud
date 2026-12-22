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

Flux de patient (J2.4.3-B, D121) : l'ordonnanceur consomme des PatientStream sans connaître leur origine.
ReplayStream lit un enregistrement (silence au-delà de sa longueur, contrôle D99, build_message inchangé) ;
SyntheticStream fait avancer un SyntheticSeries d'un pas par tick (sequence = tick, jamais de silence,
build_synthetic_message). Mode Synthetic : L = SYNTHETIC_TICKS_PER_LOOP, génération continue entre les
passages, aucun état sauvegardé.

Mode Hybrid (J2.4.4-A, D134) : enregistrements Replay et générateur Synthetic dans le même run. Une seule
liste de flux, ReplayStream (ordre numérique des patients) puis SyntheticStream (ordre des k_s), consommée
par la même boucle ; L est la longueur du plus long enregistrement Replay ; chaque flux Synthetic émet à
chaque tick du plan, un flux Replay plus court se tait au-delà de sa longueur (D99).

Scenario Engine (J2.5.2-A et B, D161 à D169) : avec un scénario, le run est un flux de test (racine de test à
toute vitesse, D146), fini, et il écrit la clé « scenario » du manifeste et la vérité terrain (on_ground_truth)
au démarrage, aux points de contrôle et à la fermeture contrôlée. Le publieur est alors enveloppé par
ScenarioPublisher, qui applique les injections techniques sur les octets sérialisés (D145, D168). J2.5.2-D (D174) :
si le scénario déclare des injections de données, DataInjector modifie une copie des mesures des seuls flux
Synthetic, entre sample_at et build ; les événements des deux mécanismes forment une seule liste, dans l'ordre de
traitement. Sans scénario, rien ne change : aucun décorateur, aucun appel supplémentaire dans la boucle des ticks.
"""
from __future__ import annotations

import dataclasses
import logging
import math
import os
import platform
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Protocol

from simulator import SIMULATOR_VERSION
from simulator.contract import (MQTT_QOS, MQTT_RETAIN, PRODUCTION_TOPIC_ROOT, SCHEMA_VERSION, TEST_TOPIC_ROOT,
                                RunContext, build_message, build_synthetic_message, event_time, format_utc_ms,
                                new_run_id, serialize, topic_for, truncate_to_ms)
from simulator.config import CHECKPOINT_INTERVAL_S, DEFAULT_LOOPS, DEFAULT_SKEW_WARNING_MS, NORMAL_SPEED
from simulator.manifest import (CAUSE_BROKER_UNAVAILABLE, CAUSE_INTERNAL_ERROR, CAUSE_INTERRUPTED,
                                CAUSE_MAX_TICKS, CAUSE_PENDING_LIMIT, CAUSE_PLAN_COMPLETED,
                                CAUSE_STOP_REQUESTED, MODE_HYBRID, MODE_REPLAY, MODE_SYNTHETIC,
                                REASON_INTERNAL_ERROR,
                                REASON_INTERRUPTED,
                                REASON_MAX_TICKS, REASON_PUBLISH_FAILURES, REASON_UNACKNOWLEDGED,
                                STATUS_COMPLETED, STATUS_INCOMPLETE, ClockStats, RunManifest, SkewStats)
from simulator.publisher import FlushResult, Publisher
from simulator.scenario import (GROUND_TRUTH_FINAL, GROUND_TRUTH_RUNNING, MECHANISM_DATA, Scenario,
                                ScenarioCounters, ground_truth_document, manifest_block)
from simulator.scenario_data import DataInjector
from simulator.scenario_publisher import ScenarioPublisher
from simulator.reference import DeviceAssignment
from simulator.selection import selection_of
from simulator.source import SourceIntegrity, SourceSample, patient_number
from simulator.synthetic import (DATA_NOTICE, DEFAULT_POPULATION, DERIVATION_SCHEME, GENERATOR_NAME,
                                 GENERATOR_VERSION, USAGES, SyntheticGenerator, SyntheticSeries, draw_profile)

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


SYNTHETIC_TICKS_PER_LOOP = 481          # D121 : longueur d'un passage en mode Synthetic (Q3 du cadrage J2.4.3)
SEED_ORIGINS = ("user", "generated")    # D119, D123


class PatientStream(Protocol):
    """Flux d'un patient (D121). La couture du futur Scenario Engine se situe entre sample_at et build (P30)."""
    assignment: DeviceAssignment          # patient_id, device_id ; assignment_id et room_id : logs seulement
    topic: str

    @property
    def length(self) -> int | None: ...   # longueur de l'enregistrement ; None : flux continu

    def sample_at(self, k: int, loop_index: int, i: int, sequence: int): ...
    def build(self, ctx: RunContext, sample, sequence: int, *, tick: int, sent_time: datetime) -> dict: ...


@dataclass(frozen=True)
class ReplayStream:
    """Flux Replay (remplace Stream) : comportement identique à celui de J2.4.2."""
    assignment: DeviceAssignment
    samples: tuple[SourceSample, ...]
    topic: str

    @property
    def length(self) -> int:
        return len(self.samples)

    def sample_at(self, k: int, loop_index: int, i: int, sequence: int) -> SourceSample | None:
        length = len(self.samples)
        if i >= length:
            return None                                                     # silence (D99, stratégie S2)
        sample = self.samples[i]
        if sample.sample_index != i or sequence != loop_index * length + i:          # D99
            raise AssertionError(f"{self.assignment.device_id} : tick {k}, passage {loop_index}, sample_index "
                                 f"{sample.sample_index} (attendu {i}), sequence {sequence} "
                                 f"(attendu {loop_index * length + i})")
        return sample

    def build(self, ctx: RunContext, sample: SourceSample, sequence: int, *, tick: int, sent_time: datetime) -> dict:
        return build_message(ctx, self.assignment.device_id, sample, sequence, tick=tick, sent_time=sent_time)


class SyntheticStream:
    """Flux Synthetic : un échantillon à chaque tick, jamais de silence ; sequence = tick = pas du générateur."""
    length = None

    def __init__(self, series: SyntheticSeries, topic: str):
        identity = series.identity
        self.series = series
        self.assignment = DeviceAssignment(identity.assignment_id, identity.patient_id, identity.device_id,
                                           identity.room_id)
        self.topic = topic

    def sample_at(self, k: int, loop_index: int, i: int, sequence: int):
        if not sequence == k == self.series.tick:                                    # D121
            raise AssertionError(f"{self.assignment.device_id} : tick {k}, sequence {sequence}, pas du générateur "
                                 f"{self.series.tick} (attendu : trois valeurs égales)")
        return self.series.next_vitals()

    def build(self, ctx: RunContext, sample, sequence: int, *, tick: int, sent_time: datetime) -> dict:
        return build_synthetic_message(ctx, self.assignment.device_id, self.assignment.patient_id, sample, sequence,
                                       tick=tick, sent_time=sent_time, generator_version=GENERATOR_VERSION)


def describe_synthetic(generator: SyntheticGenerator, seed_origin: str) -> dict:
    """Bloc synthetic du manifeste (D123), à partir de SyntheticGenerator.describe() (J2.4.3-A).

    population : lois de tirage par défaut de la version du générateur ; profile_source indique, pour chaque
    patient, si son profil a été tiré de ces lois (« drawn ») ou imposé par le code (« imposed », EX-SYN-14)."""
    d = generator.describe()
    for patient, series in zip(d["patients"], generator.series):
        drawn = draw_profile(generator.seed, series.identity.k_s) == series.profile
        patient["profile_source"] = "drawn" if drawn else "imposed"
    return {
        "generator": d["generator"],
        "generator_version": d["generator_version"],
        "seed": d["seed"],
        "seed_origin": seed_origin,
        "seed_derivation": (f"sha256(\"{GENERATOR_NAME}/{DERIVATION_SCHEME}/{{usage}}/{{seed}}/{{k_s}}\")[:8], "
                            f"entier non signé gros-boutiste ; usages : {', '.join(USAGES)}"),
        "patients_count": d["patients_count"],
        "python_version": platform.python_version(),
        "data_notice": DATA_NOTICE,
        "population": dataclasses.asdict(DEFAULT_POPULATION),
        "patients": d["patients"],
    }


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
                 replay_selection: dict | None = None,
                 synthetic: SyntheticGenerator | None = None, synthetic_seed_origin: str = "user",
                 scenario: Scenario | None = None,
                 on_ground_truth: Callable[[dict], None] | None = None):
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
        synthetic : générateur de J2.4.3-A, neuf (tick 0). Seul (recordings et assignments vides, integrity
        None) : run Synthetic (D121). Avec des enregistrements Replay et integrity : run Hybrid (D134), flux
        Replay puis flux Synthetic. synthetic_seed_origin : "user" ou "generated" (D123).
        """
        if synthetic is not None:
            if not isinstance(synthetic, SyntheticGenerator):
                raise ValueError("synthetic doit être un SyntheticGenerator")
            if recordings or assignments:                                   # Hybrid (D134)
                if not recordings:
                    raise ValueError("mode Hybrid : affectations Replay sans enregistrement Replay (D134)")
                if integrity is None:
                    raise ValueError("integrity est obligatoire dès qu'il y a du Replay (D66, D134)")
            elif replay_selection is not None:
                raise ValueError("replay_selection est sans objet en mode Synthetic (D123)")
            if synthetic.tick != 0:
                raise ValueError("le générateur Synthetic doit être neuf (tick 0) : aucune reprise (D106)")
            if synthetic_seed_origin not in SEED_ORIGINS:
                raise ValueError(f"synthetic_seed_origin doit valoir {' ou '.join(SEED_ORIGINS)}")
        elif not recordings:
            raise ValueError("aucun flux : ni enregistrement Replay, ni générateur Synthetic")
        elif integrity is None:
            raise ValueError("integrity est obligatoire en mode Replay (D66)")
        if scenario is not None and not isinstance(scenario, Scenario):
            raise ValueError("scenario doit être un Scenario (simulator.scenario.load_scenario)")
        # D69, D146, D162 : le mode test est fixé explicitement par le contexte du run, et vérifié ici. Sans
        # scénario, la règle historique (test si et seulement si speed != 1.0) est inchangée.
        if test_mode != (speed != 1.0 or scenario is not None):
            raise ValueError("isolation D69, D146 : test_mode doit être vrai si et seulement si speed != 1.0 ou "
                             "si un scénario est actif")
        if scenario is not None and loops is None:
            raise ValueError("un run avec scénario est fini : boucle infinie refusée (D161)")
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
        # J2.5.2-A : scénario actif (None : run ordinaire) et ses compteurs, à zéro (D147, D164).
        self.scenario = scenario
        self.scenario_counters = ScenarioCounters() if scenario is not None else None
        self.on_ground_truth = on_ground_truth or (lambda document: None)
        # J2.5.2-B (D168) : décorateur du publieur, seulement avec un scénario ; sinon, le publieur reçu est utilisé.
        self.scenario_publisher = (ScenarioPublisher(publisher, scenario, self.scenario_counters)
                                   if scenario is not None else None)
        if self.scenario_publisher is not None:
            self.publisher = self.scenario_publisher
        self._stop = threading.Event()
        self._stop_signal: str | None = None
        # Flux Replay : patients triés par numéro (ordre déterministe) ; vides en mode Synthetic.
        replay_streams = [
            ReplayStream(assignments[pid], recordings[pid], topic_for(assignments[pid].device_id, test_mode=test_mode))
            for pid in sorted(recordings, key=patient_number)
        ]
        # D121 : un flux par patient synthétique, dans l'ordre des k_s ; vides en mode Replay.
        synthetic_streams = [
            SyntheticStream(series, topic_for(series.identity.device_id, test_mode=test_mode))
            for series in (synthetic.series if synthetic is not None else ())
        ]
        if replay_streams:
            # D113 : la sélection décrite doit être exactement celle des flux Replay (même ordre numérique).
            self.replay_selection = dict(replay_selection) if replay_selection is not None else \
                selection_of(recordings, assignments).to_dict()
            if (self.replay_selection.get("patient_ids") != [s.assignment.patient_id for s in replay_streams]
                    or self.replay_selection.get("device_ids") != [s.assignment.device_id for s in replay_streams]):
                raise ValueError("replay_selection incohérente avec les enregistrements reçus (D113)")
        else:
            self.replay_selection = None                                    # D123
        # D134 : une seule liste, flux Replay puis flux Synthetic ; la boucle ignore l'origine des flux.
        self.streams: list[PatientStream] = replay_streams + synthetic_streams
        self.mode = (MODE_HYBRID if replay_streams and synthetic_streams
                     else MODE_SYNTHETIC if synthetic_streams else MODE_REPLAY)
        # D123, D135 : description du générateur pour le manifeste ; None sans Synthetic.
        self.synthetic = describe_synthetic(synthetic, synthetic_seed_origin) if synthetic is not None else None
        # D120 : aucun appareil ni patient en double dans un run, toutes sources confondues.
        for label, ids in (("device_id", [s.assignment.device_id for s in self.streams]),
                           ("patient_id", [s.assignment.patient_id for s in self.streams])):
            duplicates = sorted({x for x in ids if ids.count(x) > 1})
            if duplicates:
                raise ValueError(f"{label} en double dans le run (D120) : {duplicates}")
        # D174 : appareils de chaque source, pour la vérité terrain ; couture de données seulement s'il y a des
        # injections de données, et seulement sur des appareils Synthetic (D144).
        self.devices = {"replay": [s.assignment.device_id for s in replay_streams],
                        "synthetic": [s.assignment.device_id for s in synthetic_streams]}
        self.data_injector = None
        if scenario is not None and any(s.mechanism == MECHANISM_DATA for s in scenario.injections):
            self.data_injector = DataInjector(scenario, self.scenario_counters, self.scenario_publisher.events)

    def request_stop(self, signal_name: str | None = None) -> None:
        """Demande d'arrêt (D102) : la production s'arrête à la frontière du tick suivant.

        signal_name : nom du signal (SIGINT, SIGTERM, SIGBREAK), ou None pour un appel programmatique.
        """
        if not self._stop.is_set():
            self._stop_signal = signal_name
        self._stop.set()

    def _write(self, manifest: RunManifest) -> None:
        manifest.updated_at = self.clock.now_utc()
        if self.scenario is not None:                     # D164 : compteurs du scénario à jour à chaque écriture
            manifest.scenario = manifest_block(self.scenario, manifest.run_id, self.scenario_counters)
        self.on_manifest(manifest)

    def planned_end_tick(self) -> int | None:
        """Fin prévue du run (tick exclu), comme dans run() ; None : boucle infinie sans --max-ticks."""
        replay_lengths = [s.length for s in self.streams if s.length is not None]
        ticks_per_loop = max(replay_lengths) if replay_lengths else SYNTHETIC_TICKS_PER_LOOP
        plan = None if self.loops is None else ticks_per_loop * self.loops
        bounds = [b for b in (plan, self.max_ticks) if b is not None]
        return min(bounds) if bounds else None

    def _write_ground_truth(self, manifest: RunManifest, status: str, invariant: dict | None = None) -> None:
        """Vérité terrain du run (D144, D163, D169) : « running » au démarrage et aux points de contrôle (événements
        connus à cet instant), « final » à la fermeture contrôlée, avec l'invariant de D147."""
        final = status == GROUND_TRUTH_FINAL
        self.on_ground_truth(ground_truth_document(
            self.scenario, run_id=manifest.run_id, status=status, mode=manifest.mode, speed=manifest.speed,
            topic_root=manifest.topic_root, simulator_version=SIMULATOR_VERSION, schema_version=SCHEMA_VERSION,
            started_at=format_utc_ms(manifest.started_at),
            ended_at=format_utc_ms(manifest.ended_at) if final and manifest.ended_at else None,
            run_status=manifest.status if final else None, counters=self.scenario_counters,
            events=[dict(e) for e in self.scenario_publisher.events], invariant=invariant, devices=self.devices))

    def _scenario_invariant(self, stats, result: FlushResult) -> dict:
        """D147 : N_construits = N_publiés + N_échecs + N_perdus_volontairement − N_copies_supplémentaires, plus les
        messages retenus non relâchés (arrêt forcé seulement, D168)."""
        c = self.scenario_counters
        constructed = sum(stats.messages_published_per_device.values())
        unreleased = self.scenario_publisher.held
        satisfied = constructed == result.published + result.failed + c.dropped - c.duplicated + unreleased
        return {"formula": "constructed = published + failed + dropped - duplicated + unreleased",
                "constructed": constructed, "published": result.published, "failed": result.failed,
                "dropped": c.dropped, "duplicated": c.duplicated, "unreleased": unreleased, "satisfied": satisfied}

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
        # D174 : garde-fou de l'API, avant toute entrée-sortie. La CLI refuse ce cas plus tôt, par
        # check_run_compatibility (code 2, aucun fichier) ; une injection de données ne vise que le Synthetic (D144).
        if self.data_injector is not None:
            outside = sorted(self.data_injector.device_ids - set(self.devices["synthetic"]))
            if outside:
                raise ValueError(f"anomalies de données réservées aux appareils Synthetic du run (D144, D174) : "
                                 f"{outside}")
        clock = self.clock
        started_at = clock.now_utc()
        ctx = RunContext(self.run_id_factory(), truncate_to_ms(started_at), self.speed)
        # L : plus long enregistrement Replay (D97, D112 ; Hybrid : D134) ; sans Replay, SYNTHETIC_TICKS_PER_LOOP
        # (D121). Les flux continus (length None) n'entrent pas dans le calcul.
        replay_lengths = [s.length for s in self.streams if s.length is not None]
        ticks_per_loop = max(replay_lengths) if replay_lengths else SYNTHETIC_TICKS_PER_LOOP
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
            source_sha256=self.integrity.sha256 if self.integrity else None,
            expected_source_sha256=self.integrity.expected_sha256 if self.integrity else None,
            source_sha256_matches_expected=self.integrity.matches_expected if self.integrity else None,
            source_sha256_mismatch_accepted=self.integrity.mismatch_accepted if self.integrity else None,
            # D97, D100 : len_d × N pour un run fini (non plafonné par max_ticks) ; produits pour un run infini.
            # D123 : un flux continu (Synthetic) émet à chaque tick, soit L × N.
            expected_messages_per_device=(None if infinite else
                                          {s.assignment.device_id: (ticks_per_loop if s.length is None
                                                                    else s.length) * self.loops
                                           for s in self.streams}),
            publisher=self.publisher.describe(), started_at=started_at)
        manifest.plan = {"loops_requested": self.loops, "ticks_per_loop": ticks_per_loop,
                         "ticks_planned": plan_ticks, "max_ticks": self.max_ticks, "loops_completed": 0}
        manifest.limits = ({"max_pending": self.max_pending, "max_disconnected_s": self.max_disconnected_s,
                            "flush_timeout_s": self.flush_timeout_s} if protection else None)
        manifest.replay_selection = (dict(self.replay_selection)             # D113 ; None en Synthetic (D123)
                                     if self.replay_selection is not None else None)
        manifest.mode, manifest.synthetic = self.mode, self.synthetic        # D123
        if self.scenario is not None:                                       # D148, D164 : sinon, aucune clé
            manifest.scenario = manifest_block(self.scenario, ctx.run_id, self.scenario_counters)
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
            if self.scenario is not None:
                self._write_ground_truth(manifest, GROUND_TRUTH_RUNNING)    # D163 : avant le premier manifeste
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
                    if self.scenario is not None:
                        self._write_ground_truth(manifest, GROUND_TRUTH_RUNNING)   # D169 : événements connus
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
                if self.scenario_publisher is not None:
                    self.scenario_publisher.begin_tick(k)                  # D168 : retards arrivés à échéance
                for stream in self.streams:
                    device_id = stream.assignment.device_id
                    sequence = sequences[device_id]
                    sample = stream.sample_at(k, loop_index, i, sequence)  # contrôle D99 (Replay) ou D121
                    if sample is None:
                        continue                                            # silence (D99, stratégie S2)
                    if self.data_injector is not None and isinstance(stream, SyntheticStream):
                        sample = self.data_injector.apply(ctx.run_id, device_id, stream.assignment.patient_id,
                                                          stream.topic, sample, k, sequence)   # D174 : copie
                    sent_time = truncate_to_ms(clock.now_utc())
                    payload = serialize(stream.build(ctx, sample, sequence, tick=k, sent_time=sent_time))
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
            if self.scenario_publisher is not None:
                self.scenario_publisher.release_all()                      # D168 : aucun message retenu perdu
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
        if self.scenario is not None:
            try:
                self.scenario_publisher.finalize_events()
                if self.data_injector is not None:
                    self.data_injector.finalize_events()               # D174 : liens avec les injections techniques
                invariant = self._scenario_invariant(stats, result)
                if not invariant["satisfied"]:                 # jamais déclaré complet (D169) : erreur interne
                    error = error or RuntimeError(f"invariant des runs avec scénario non vérifié (D147) : {invariant}")
                    finalize()
                    log.error("invariant des runs avec scénario non vérifié (D147) : %s", invariant)
                log.info("scénario %s : %d événement(s) ; compteurs %s", self.scenario.id,
                         len(self.scenario_publisher.events), self.scenario_counters.to_dict())
                self._write_ground_truth(manifest, GROUND_TRUTH_FINAL, invariant)   # D163 : avant le manifeste final
            except Exception as exc:  # noqa: BLE001
                error = error or exc
                finalize()
                log.critical("écriture finale de la vérité terrain impossible (%s : %s) : le fichier garde son "
                             "dernier état (running)", type(exc).__name__, exc)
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
