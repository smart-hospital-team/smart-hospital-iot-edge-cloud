"""Ligne de commande du simulateur (python -m simulator).

Codes de sortie :
    0  run terminé comme demandé (complet ; limité volontairement par --max-ticks ; ou boucle
       infinie arrêtée sur demande avec tous les messages acquittés, D78)
    1  run incomplet (messages non acquittés, publications refusées, erreur interne, arrêt
       protecteur pending_limit_exceeded ou broker_unavailable)
    2  configuration, source ou référentiel invalide, sélection de patients invalide (D110), connexion
       MQTT ou verrou impossible, boucle infinie demandée en JSONL : rien n'a été publié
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
                              DEFAULT_SKEW_WARNING_MS, DEFAULT_SOURCE, LOOPS_INFINITE_TOKEN, MAX_PENDING_MAX,
                              MAX_PENDING_MIN, OUTPUT_JSONL, OUTPUT_MQTT, ConfigError, SimulatorConfig)
from simulator.contract import new_run_id
from simulator.manifest import (REASON_INTERRUPTED, REASON_MAX_TICKS, STATUS_COMPLETED, RunLock, lock_path,
                                manifest_path, write_manifest)
from simulator.publisher import JsonlPublisher, MqttPublisher, PublishError
from simulator.reference import ReferenceDataError, load_assignments, resolve
from simulator.replay import ReplayRunner
from simulator.selection import SelectionError, select_replay_patients
from simulator.source import SourceError, load_numerics, verify_integrity

log = logging.getLogger("simulator")

EXIT_OK, EXIT_INCOMPLETE, EXIT_INVALID, EXIT_INTERRUPTED = 0, 1, 2, 130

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
        description="Rejeu de Numerics.csv selon le contrat JSON 2.0.0 (schéma vital_signs_v2) : un passage "
                    "par défaut, N passages ou boucle infinie (MQTT seulement) ; tous les patients par défaut, "
                    "ou une sélection (--replay-patients, --replay-patient-ids).")
    p.add_argument("--version", action="version", version=f"simulator {SIMULATOR_VERSION}")
    p.add_argument("--source", type=Path, default=DEFAULT_SOURCE, help="chemin de Numerics.csv")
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
    p.add_argument("--allow-source-mismatch", action="store_true",
                   help="DÉROGATION : accepter une source dont le SHA-256 diffère de la source auditée "
                        "(enregistré dans le manifeste et les logs)")
    p.add_argument("--flush-timeout", type=float, default=DEFAULT_FLUSH_TIMEOUT_S,
                   help="délai maximal d'attente des accusés QoS 1 en fin de run (secondes)")
    p.add_argument("--skew-warning-ms", type=float, default=DEFAULT_SKEW_WARNING_MS,
                   help="seuil d'avertissement en ms (défaut 250), sans jamais interrompre le rejeu : à vitesse "
                        "1.0, sent_time antérieur à event_time de plus de N ms ; à une autre vitesse, dérive de "
                        "l'horloge système par rapport à l'horloge monotone de plus de N ms")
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
            replay_patient_ids=tuple(args.replay_patient_ids) if args.replay_patient_ids is not None else None)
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


def run(config: SimulatorConfig) -> int:
    # 1. Contrôles préalables : rien n'est publié si l'un d'eux échoue (D65, D66).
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
    log.info("sélection Replay (%s) : %d patient(s), de %s (%s) à %s (%s)", selection.strategy, selection.count,
             selection.patient_ids[0], selection.device_ids[0], selection.patient_ids[-1], selection.device_ids[-1])
    if config.test_mode:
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
                          lock_file=lock.path.name, replay_selection=selection.to_dict())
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
