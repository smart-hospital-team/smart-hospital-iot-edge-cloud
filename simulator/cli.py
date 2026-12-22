"""Ligne de commande du simulateur (python -m simulator).

Codes de sortie :
    0  run terminé comme demandé (complet ; limité volontairement par --max-ticks ; ou boucle
       infinie arrêtée sur demande avec tous les messages acquittés, D78)
    1  run incomplet (messages non acquittés, publications refusées, erreur interne, arrêt
       protecteur pending_limit_exceeded ou broker_unavailable)
    2  configuration, source ou référentiel invalide, sélection de patients invalide (D110), options du
       mode Synthetic invalides ou incompatibles avec le mode (D126, D127, D133), référentiel manquant ou
       invalide, collision entre identités Synthetic et référentiels (D129), connexion MQTT ou verrou
       impossible, boucle infinie demandée en JSONL, scénario invalide, incompatible avec le run ou demandé
       avec une boucle infinie (D161) : rien n'a été publié

Mode Hybrid (J2.4.4-B, D133, D134) : contrôles Replay du mode Replay, puis contrôles Synthetic du mode
Synthetic (collisions, graine, générateur), tous avant la création du moindre fichier ; un seul ReplayRunner.

Scénario (J2.5.2-A et B, D161 à D169) : --scenario <fichier.json> charge et valide une définition (format 1).
Ordre des contrôles, sans aucun fichier ni aucune publication avant la connexion :
    1. arguments, puis SimulatorConfig (options ; scénario avec boucle infinie refusé) ;
    2. chargement et validation de la définition (format, champs, actions, règles de composition) ;
    3. contrôles préalables existants (source, référentiels, sélection, Synthetic) ;
    4. construction de l'ordonnanceur (aucune entrée-sortie), puis compatibilité du scénario avec le run
       (appareils ciblés, données en Synthetic seulement, fenêtres dans le plan) ;
    5. connexion du publieur (création du fichier JSONL ou connexion MQTT), verrou, puis run : vérité terrain
       « running », manifeste « running », publication.
Le run est un flux de test, à toute vitesse (D146), fini, avec la clé « scenario » du manifeste et la vérité
terrain runs/<run_id>.scenario.json. Les injections techniques sont appliquées par ScenarioPublisher (D168).
    130 interruption : arrêt demandé d'un run fini (Ctrl+C, SIGTERM, Ctrl+Break), ou arrêt forcé
"""
from __future__ import annotations

import argparse
import contextlib
import logging
import signal
import sys
import threading
from pathlib import Path

from simulator import SIMULATOR_VERSION
from simulator.config import (DEFAULT_BROKER_HOST, DEFAULT_BROKER_PORT, DEFAULT_CONNECT_TIMEOUT_S,
                              DEFAULT_FLUSH_TIMEOUT_S, DEFAULT_LOOPS, DEFAULT_MAX_DISCONNECTED_S,
                              DEFAULT_MAX_PENDING, DEFAULT_REFERENCE_DIR, DEFAULT_RUNS_DIR,
                              DEFAULT_SKEW_WARNING_MS, LOOPS_INFINITE_TOKEN, MAX_PENDING_MAX, MAX_PENDING_MIN,
                              MODE_HYBRID, MODE_REPLAY, MODE_SYNTHETIC, MODES, OUTPUT_JSONL, OUTPUT_MQTT,
                              ConfigError,
                              SimulatorConfig)
from simulator.contract import new_run_id
from simulator.manifest import (REASON_INTERRUPTED, REASON_MAX_TICKS, STATUS_COMPLETED, RunLock, lock_path,
                                manifest_path, write_manifest)
from simulator.publisher import JsonlPublisher, MqttPublisher, PublishError
from simulator.reference import ReferenceDataError, find_collisions, load_assignments, load_reference_ids, resolve
from simulator.replay import SEED_ORIGINS, ReplayRunner
from simulator.scenario import (ScenarioError, check_run_compatibility, ground_truth_path, load_scenario,
                                write_ground_truth)
from simulator.selection import SelectionError, select_replay_patients
from simulator.source import SourceError, load_numerics, verify_integrity
from simulator.synthetic import (MAX_PATIENTS, SyntheticError, SyntheticGenerator, identity_for, new_seed)

log = logging.getLogger("simulator")

EXIT_OK, EXIT_INCOMPLETE, EXIT_INVALID, EXIT_INTERRUPTED = 0, 1, 2, 130
SEED_ORIGIN_USER, SEED_ORIGIN_GENERATED = SEED_ORIGINS    # D128 : "user", "generated"

STOP_SIGNALS = ("SIGINT", "SIGTERM", "SIGBREAK")  # D102 ; SIGBREAK (Ctrl+Break) n'existe que sous Windows


def parse_loops(value: str) -> int | None:
    """--loops : entier (borne vérifiée par SimulatorConfig) ou « infinite » (D107) ; None = infini."""
    if value == LOOPS_INFINITE_TOKEN:
        return None
    try:
        return int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"entier >= 1 ou {LOOPS_INFINITE_TOKEN!r} attendu (reçu : {value!r})") from None


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m simulator",
        description="Simulateur de signes vitaux selon le contrat JSON 2.0.0 (schéma vital_signs_v2). Trois modes : "
                    "rejeu de Numerics.csv (--mode replay, défaut ; tous les patients, ou une sélection par "
                    "--replay-patients ou --replay-patient-ids), génération synthétique (--mode synthetic, "
                    "--synthetic-patients K ; données de simulation logicielle, non cliniques), ou les deux "
                    "dans le même run (--mode hybrid : patients Replay sélectionnés, puis K patients "
                    "synthétiques, même cadence). Un passage par défaut, N passages ou boucle infinie (MQTT "
                    "seulement).")
    p.add_argument("--version", action="version", version=f"simulator {SIMULATOR_VERSION}")
    p.add_argument("--mode", choices=MODES, default=MODE_REPLAY,
                   help="source des données : replay (rejeu de Numerics.csv, défaut), synthetic (générateur "
                        "smart-hospital-synthetic ; données de simulation logicielle, non cliniques) ou hybrid "
                        "(les deux dans le même run, flux Replay puis flux Synthetic)")
    p.add_argument("--source", type=Path, default=None,
                   help="chemin de Numerics.csv (modes replay et hybrid ; défaut : data/raw/bidmc/Numerics.csv). "
                        "Refusée en mode synthetic, qui ne lit aucune source")
    p.add_argument("--reference-dir", type=Path, default=DEFAULT_REFERENCE_DIR)
    p.add_argument("--runs-dir", type=Path, default=DEFAULT_RUNS_DIR,
                   help="manifestes, verrous de run et sorties JSONL")
    p.add_argument("--output-mode", choices=(OUTPUT_JSONL, OUTPUT_MQTT), default=OUTPUT_JSONL,
                   help="jsonl (défaut, aucun réseau) ou mqtt (publication réelle)")
    p.add_argument("--output", type=Path, default=None, help="fichier JSONL (défaut : <runs-dir>/<run_id>.messages.jsonl)")
    p.add_argument("--broker-host", default=DEFAULT_BROKER_HOST)
    p.add_argument("--broker-port", type=int, default=DEFAULT_BROKER_PORT)
    p.add_argument("--connect-timeout", type=float, default=DEFAULT_CONNECT_TIMEOUT_S,
                   help="délai maximal de la connexion MQTT initiale, TCP + CONNACK (secondes, défaut 10) ; "
                        "en cas d'échec, rien n'est publié (code 2)")
    p.add_argument("--speed", type=float, default=1.0,
                   help="1.0 = temps réel (topic normal). Toute autre valeur publie sous la racine de test (D69).")
    p.add_argument("--loops", type=parse_loops, default=DEFAULT_LOOPS, metavar=f"N|{LOOPS_INFINITE_TOKEN}",
                   help="nombre de passages de la source (entier >= 1, défaut 1). Le tick global, la sequence "
                        "de chaque appareil et event_time continuent d'un passage à l'autre ; sample_index "
                        f"revient à 0. '{LOOPS_INFINITE_TOKEN}' : boucle jusqu'à l'arrêt (Ctrl+C, SIGTERM, "
                        "Ctrl+Break), en MQTT seulement : refusée en JSONL, même avec --max-ticks (D79)")
    p.add_argument("--max-ticks", type=int, default=None,
                   help="plafond du tick global (essais). Combiné avec --loops, le run s'arrête au premier des "
                        "deux ; les messages attendus restent ceux du plan (raison max_ticks_limit, code 0)")
    p.add_argument("--max-pending", type=int, default=DEFAULT_MAX_PENDING,
                   help=f"MQTT : arrêt protecteur (code 1) si les messages non acquittés atteignent N "
                        f"({MAX_PENDING_MIN} à {MAX_PENDING_MAX}, défaut {DEFAULT_MAX_PENDING}) ; "
                        "sans effet en JSONL")
    p.add_argument("--max-disconnected", type=float, default=DEFAULT_MAX_DISCONNECTED_S,
                   help="MQTT : arrêt protecteur (code 1) après N secondes de déconnexion continue du broker "
                        "(nombre > 0, défaut 300) ; sans effet en JSONL")
    selection = p.add_mutually_exclusive_group()  # D108 : stratégies exclusives
    selection.add_argument("--replay-patients", type=int, default=None, metavar="N",
                           help="rejouer seulement les N premiers patients dans l'ordre numérique de Patient_id "
                                "(de 1 au nombre de patients de la source ; défaut : tous)")
    selection.add_argument("--replay-patient-ids", nargs="+", default=None, metavar="ID",
                           help="rejouer seulement les patients listés (Patient_n), séparés par des virgules "
                                "et/ou des espaces : Patient_23,Patient_5 ou Patient_23 Patient_5. Émission "
                                "toujours dans l'ordre numérique ; doublon, identifiant inconnu ou malformé : "
                                "refus (code 2)")
    p.add_argument("--synthetic-patients", type=int, default=None, metavar="K",
                   help=f"modes synthetic et hybrid, obligatoire : nombre de patients synthétiques (1 à "
                        f"{MAX_PATIENTS}), identifiés Patient_1001…, MON-501…, sans collision avec les "
                        "référentiels (sinon code 2)")
    p.add_argument("--synthetic-seed", type=int, default=None, metavar="S",
                   help="modes synthetic et hybrid : graine (entier de 0 à 2^53 - 1). Absente : tirée au hasard, "
                        "journalisée et enregistrée dans le manifeste (seed_origin = generated). La même graine et "
                        "le même K reproduisent les mêmes séries")
    p.add_argument("--allow-source-mismatch", action="store_true",
                   help="DÉROGATION : accepter une source dont le SHA-256 diffère de la source auditée "
                        "(enregistré dans le manifeste et les logs)")
    p.add_argument("--flush-timeout", type=float, default=DEFAULT_FLUSH_TIMEOUT_S,
                   help="délai maximal d'attente des accusés QoS 1 en fin de run (secondes)")
    p.add_argument("--skew-warning-ms", type=float, default=DEFAULT_SKEW_WARNING_MS,
                   help="seuil d'avertissement en ms (défaut 250), sans jamais interrompre le rejeu : à vitesse "
                        "1.0, sent_time antérieur à event_time de plus de N ms ; à une autre vitesse, dérive de "
                        "l'horloge système par rapport à l'horloge monotone de plus de N ms")
    p.add_argument("--scenario", type=Path, default=None, metavar="FICHIER",
                   help="définition de scénario JSON (format 1), de scenarios/ ou externe. Le run publie alors "
                        "sous la racine de test, même à la vitesse 1.0 (D146), doit être fini, et écrit "
                        "runs/<run_id>.scenario.json (vérité terrain). Injections techniques drop, duplicate, delay, "
                        "reorder et alter ; version 0.10.0 : anomalies de données set_null, freeze et jump (Q-01, "
                        "Q-03, Q-04), sur les seuls appareils Synthetic (D174)")
    p.add_argument("--log-level", default="INFO", choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    try:
        config = SimulatorConfig(
            source_path=args.source, reference_dir=args.reference_dir, runs_dir=args.runs_dir,
            output_mode=args.output_mode, output_path=args.output, broker_host=args.broker_host,
            broker_port=args.broker_port, connect_timeout_s=args.connect_timeout, speed=args.speed,
            max_ticks=args.max_ticks,
            allow_source_mismatch=args.allow_source_mismatch, flush_timeout_s=args.flush_timeout,
            skew_warning_ms=args.skew_warning_ms, loops=args.loops, max_pending=args.max_pending,
            max_disconnected_s=args.max_disconnected, replay_patients=args.replay_patients,
            replay_patient_ids=tuple(args.replay_patient_ids) if args.replay_patient_ids is not None else None,
            mode=args.mode, synthetic_patients=args.synthetic_patients, synthetic_seed=args.synthetic_seed,
            scenario_path=args.scenario)
    except ConfigError as exc:
        log.error("configuration invalide : %s", exc)
        return EXIT_INVALID
    return run(config)


@contextlib.contextmanager
def stop_on_signals(runner: ReplayRunner):
    """D102 : convertit SIGINT, SIGTERM et SIGBREAK en demande d'arrêt pendant le run.

    Installé uniquement dans le fil principal (signal.signal lève ValueError ailleurs) ; ailleurs,
    le comportement antérieur est conservé (KeyboardInterrupt). Premier signal : la production
    s'arrête à la frontière du tick suivant. Second signal : KeyboardInterrupt (arrêt forcé).
    Les gestionnaires précédents sont toujours restaurés.
    """
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    received: list[str] = []

    def handler(signum, frame):
        name = signal.Signals(signum).name
        if received:
            raise KeyboardInterrupt
        received.append(name)
        log.warning("%s reçu : arrêt de la production au tick suivant, puis attente des accusés "
                    "(un second signal force l'arrêt)", name)
        runner.request_stop(name)

    previous = {}
    try:
        for name in STOP_SIGNALS:
            sig = getattr(signal, name, None)
            if sig is not None:
                previous[sig] = signal.signal(sig, handler)
        yield
    finally:
        for sig, old in previous.items():
            signal.signal(sig, old)


def prepare_synthetic(config: SimulatorConfig) -> tuple[SyntheticGenerator, str] | None:
    """Mode Synthetic : contrôle des collisions (D129), puis graine (D128) et générateur, avant tout fichier.

    Ne lit ni Numerics.csv ni aucune source (D127). Rend None si le lancement est impossible (déjà journalisé)."""
    count = config.synthetic_patients
    identities = [identity_for(k_s) for k_s in range(1, count + 1)]
    try:
        collisions = find_collisions(identities, load_reference_ids(config.reference_dir))
    except ReferenceDataError as exc:
        log.error("référentiel manquant ou invalide, contrôle des collisions impossible (D129) : %s", exc)
        return None
    if collisions:
        detail = " ; ".join(f"{namespace} {values}" for namespace, values in collisions.items())
        log.error("collision entre identités Synthetic et référentiels (D129) : %s ; rien n'a été publié", detail)
        return None
    if config.synthetic_seed is not None:
        seed, origin = config.synthetic_seed, SEED_ORIGIN_USER
    else:
        seed, origin = new_seed(), SEED_ORIGIN_GENERATED
    try:
        generator = SyntheticGenerator(count, seed)
    except SyntheticError as exc:
        log.error("générateur Synthetic : %s", exc)
        return None
    log.info("mode Synthetic : %d patient(s), de %s (%s) à %s (%s) ; graine %d (%s) : --synthetic-seed %d "
             "reproduit les mêmes séries (D128)", count, identities[0].patient_id, identities[0].device_id,
             identities[-1].patient_id, identities[-1].device_id, generator.seed, origin, generator.seed)
    return generator, origin


def run(config: SimulatorConfig) -> int:
    # 0. Scénario (D161) : chargé et validé avant tout autre contrôle et avant la création du moindre fichier.
    scenario = None
    if config.scenario_active:
        try:
            scenario = load_scenario(config.scenario_path)
        except ScenarioError as exc:
            log.error("scénario invalide : %s ; rien n'a été publié", exc)
            return EXIT_INVALID
    # 1. Contrôles préalables : rien n'est publié si l'un d'eux échoue (D65, D66 ; D129 en Synthetic et Hybrid).
    if config.mode == MODE_SYNTHETIC:
        prepared = prepare_synthetic(config)
        if prepared is None:
            return EXIT_INVALID
        generator, seed_origin = prepared
        recordings, assignments, integrity, replay_selection = {}, {}, None, None
    else:
        try:
            integrity = verify_integrity(config.source_path, config.expected_source_sha256,
                                         allow_mismatch=config.allow_source_mismatch)
            if integrity.mismatch_accepted:
                log.warning("DÉROGATION --allow-source-mismatch : SHA-256 %s différent de la source auditée %s",
                            integrity.sha256, integrity.expected_sha256)
            recordings = load_numerics(config.source_path)
            assignments = resolve(recordings, load_assignments(config.reference_dir))
            # D111 : sélection APRÈS les contrôles du jeu complet, AVANT la construction du runner.
            recordings, assignments, selection = select_replay_patients(
                recordings, assignments, count=config.replay_patients, patient_ids=config.replay_patient_ids)
        except (SourceError, ReferenceDataError, SelectionError) as exc:
            log.error("%s", exc)
            return EXIT_INVALID
        log.info("sélection Replay (%s) : %d patient(s), de %s (%s) à %s (%s)", selection.strategy,
                 selection.count, selection.patient_ids[0], selection.device_ids[0], selection.patient_ids[-1],
                 selection.device_ids[-1])
        generator, seed_origin, replay_selection = None, SEED_ORIGIN_USER, selection.to_dict()
        if config.mode == MODE_HYBRID:
            # D133, D134 : après les contrôles Replay du jeu complet et la sélection, contrôles Synthetic
            # (collisions D129, graine D128, générateur), toujours avant la création du moindre fichier.
            prepared = prepare_synthetic(config)
            if prepared is None:
                return EXIT_INVALID
            generator, seed_origin = prepared
    if scenario is not None:
        log.warning("scénario %s %s actif (graine %d, %d injection(s)) : flux de TEST, publié uniquement sous la "
                    "racine de topic de test, quelle que soit la vitesse (D146)", scenario.id, scenario.version,
                    scenario.seed, len(scenario.injections))
    elif config.test_mode:
        log.warning("speed=%s : flux de TEST, publié uniquement sous la racine de topic de test (D69)", config.speed)

    # 2. Publication.
    run_id = new_run_id()
    mqtt = config.output_mode == OUTPUT_MQTT
    if config.output_mode == OUTPUT_JSONL:
        publisher = JsonlPublisher(config.output_path or config.runs_dir / f"{run_id}.messages.jsonl")
    else:
        publisher = MqttPublisher(config.broker_host, config.broker_port, client_id=f"simulator-{run_id}",
                                  connect_timeout_s=config.connect_timeout_s)
    path = manifest_path(config.runs_dir, run_id)
    lock = RunLock(lock_path(config.runs_dir, run_id))
    runner = ReplayRunner(recordings, assignments, publisher, integrity, speed=config.speed,
                          test_mode=config.test_mode, max_ticks=config.max_ticks,
                          flush_timeout_s=config.flush_timeout_s, skew_warning_ms=config.skew_warning_ms,
                          on_manifest=lambda m: write_manifest(m, path), run_id_factory=lambda: run_id,
                          loops=config.loops,
                          # D101 : protection activée en MQTT ; sans objet en JSONL (rien n'y est en attente).
                          max_pending=config.max_pending if mqtt else None,
                          max_disconnected_s=config.max_disconnected_s if mqtt else None,
                          lock_file=lock.path.name, replay_selection=replay_selection,
                          synthetic=generator, synthetic_seed_origin=seed_origin,       # D121, D128
                          scenario=scenario,                                            # D161 ; None : inchangé
                          on_ground_truth=((lambda d: write_ground_truth(d, ground_truth_path(config.runs_dir, run_id)))
                                           if scenario is not None else None))
    if scenario is not None:
        # D167 : compatibilité avec le run (appareils, données en Synthetic, fenêtres dans le plan), après la
        # construction de l'ordonnanceur (sans aucune entrée-sortie) et avant la connexion ou tout fichier.
        try:
            check_run_compatibility(
                scenario, mode=config.mode, replay_device_ids=[a.device_id for a in assignments.values()],
                synthetic_device_ids=[s.identity.device_id for s in generator.series] if generator else [],
                end_tick=runner.planned_end_tick())
        except ScenarioError as exc:
            log.error("scénario incompatible avec le run : %s ; rien n'a été publié", exc)
            return EXIT_INVALID
    try:
        publisher.connect()  # en cas d'échec, le publieur est déjà fermé (D74)
    except PublishError as exc:
        log.error("%s : rien n'a été publié", exc)
        return EXIT_INVALID
    try:
        lock.acquire()       # D103 : après la connexion, avant la première écriture du manifeste
    except OSError as exc:
        log.error("verrou de run impossible (%s) : rien n'a été publié", exc)
        publisher.close()
        return EXIT_INVALID
    try:
        with stop_on_signals(runner):
            manifest = runner.run()  # se termine par l'attente des accusés QoS 1 (flush)
    finally:
        publisher.close()            # déconnexion seulement APRÈS cette attente
        lock.release()               # après l'écriture finale du manifeste
    log.info("manifeste : %s", path)

    if manifest.status == STATUS_COMPLETED or manifest.incomplete_reasons == [REASON_MAX_TICKS]:
        return EXIT_OK
    if REASON_INTERRUPTED in manifest.incomplete_reasons:
        return EXIT_INTERRUPTED
    return EXIT_INCOMPLETE


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
