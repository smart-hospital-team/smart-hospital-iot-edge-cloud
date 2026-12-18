"""Ligne de commande du simulateur (python -m simulator).

Codes de sortie :
    0  run terminé comme demandé (complet, ou limité volontairement par --max-ticks)
    1  run incomplet (messages non acquittés ou publications refusées)
    2  configuration, source ou référentiel invalide : rien n'a été publié
    130 interruption (Ctrl+C)
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from simulator import SIMULATOR_VERSION
from simulator.config import (DEFAULT_BROKER_HOST, DEFAULT_BROKER_PORT, DEFAULT_CONNECT_TIMEOUT_S,
                              DEFAULT_FLUSH_TIMEOUT_S, DEFAULT_REFERENCE_DIR, DEFAULT_RUNS_DIR,
                              DEFAULT_SKEW_WARNING_MS, DEFAULT_SOURCE, OUTPUT_JSONL, OUTPUT_MQTT, ConfigError,
                              SimulatorConfig)
from simulator.contract import new_run_id
from simulator.manifest import (REASON_INTERRUPTED, REASON_MAX_TICKS, STATUS_COMPLETED, manifest_path,
                                write_manifest)
from simulator.publisher import JsonlPublisher, MqttPublisher, PublishError
from simulator.reference import ReferenceDataError, load_assignments, resolve
from simulator.replay import ReplayRunner
from simulator.source import SourceError, load_numerics, verify_integrity

log = logging.getLogger("simulator")

EXIT_OK, EXIT_INCOMPLETE, EXIT_INVALID, EXIT_INTERRUPTED = 0, 1, 2, 130


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m simulator",
                                description="Rejeu de Numerics.csv selon le contrat JSON V1 (schéma 1.0.0).")
    p.add_argument("--version", action="version", version=f"simulator {SIMULATOR_VERSION}")
    p.add_argument("--source", type=Path, default=DEFAULT_SOURCE, help="chemin de Numerics.csv")
    p.add_argument("--reference-dir", type=Path, default=DEFAULT_REFERENCE_DIR)
    p.add_argument("--runs-dir", type=Path, default=DEFAULT_RUNS_DIR, help="manifestes et sorties JSONL")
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
    p.add_argument("--max-ticks", type=int, default=None, help="limiter le nombre de tops (essais)")
    p.add_argument("--allow-source-mismatch", action="store_true",
                   help="DÉROGATION : accepter une source dont le SHA-256 diffère de la source auditée "
                        "(enregistré dans le manifeste et les logs)")
    p.add_argument("--flush-timeout", type=float, default=DEFAULT_FLUSH_TIMEOUT_S,
                   help="délai maximal d'attente des accusés QoS 1 en fin de run (secondes)")
    p.add_argument("--skew-warning-ms", type=float, default=DEFAULT_SKEW_WARNING_MS,
                   help="avertir si sent_time précède event_time de plus de N ms (défaut 250) ; "
                        "n'interrompt jamais le rejeu")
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
            skew_warning_ms=args.skew_warning_ms)
    except ConfigError as exc:
        log.error("configuration invalide : %s", exc)
        return EXIT_INVALID
    return run(config)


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
    except (SourceError, ReferenceDataError) as exc:
        log.error("%s", exc)
        return EXIT_INVALID
    if config.test_mode:
        log.warning("speed=%s : flux de TEST, publié uniquement sous la racine de topic de test (D69)", config.speed)

    # 2. Publication.
    run_id = new_run_id()
    if config.output_mode == OUTPUT_JSONL:
        publisher = JsonlPublisher(config.output_path or config.runs_dir / f"{run_id}.messages.jsonl")
    else:
        publisher = MqttPublisher(config.broker_host, config.broker_port, client_id=f"simulator-{run_id}",
                                  connect_timeout_s=config.connect_timeout_s)
    path = manifest_path(config.runs_dir, run_id)
    runner = ReplayRunner(recordings, assignments, publisher, integrity, speed=config.speed,
                          test_mode=config.test_mode, max_ticks=config.max_ticks,
                          flush_timeout_s=config.flush_timeout_s, skew_warning_ms=config.skew_warning_ms,
                          on_manifest=lambda m: write_manifest(m, path), run_id_factory=lambda: run_id)
    try:
        publisher.connect()  # en cas d'échec, le publieur est déjà fermé (D74)
    except PublishError as exc:
        log.error("%s : rien n'a été publié", exc)
        return EXIT_INVALID
    try:
        manifest = runner.run()  # se termine par l'attente des accusés QoS 1 (flush)
    finally:
        publisher.close()        # déconnexion seulement APRÈS cette attente
    log.info("manifeste : %s", path)

    if manifest.status == STATUS_COMPLETED or manifest.incomplete_reasons == [REASON_MAX_TICKS]:
        return EXIT_OK
    if REASON_INTERRUPTED in manifest.incomplete_reasons:
        return EXIT_INTERRUPTED
    return EXIT_INCOMPLETE


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
