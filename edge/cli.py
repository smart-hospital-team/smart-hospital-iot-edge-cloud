"""Ligne de commande de l'Edge : python -m edge (J2.5.1-C ; instance de test : J2.5.2-C, D172).

Consommateur MQTT de longue durée : il tourne jusqu'à un arrêt demandé, par Ctrl+C (SIGINT), SIGTERM ou
Ctrl+Break (SIGBREAK, Windows), ou jusqu'à --max-messages réceptions traitées (essais).

Instances (D172) :
- --instance production (défaut) : inchangée depuis J2.5.1 (abonnement smart-hospital/v2/devices/+/vitals,
  identifiant smart-hospital-edge, sorties runs/edge) ;
- --instance test : abonnement smart-hospital-test/v2/devices/+/vitals, identifiant smart-hospital-edge-test,
  sorties runs/edge-test ; jamais de sortie vers Kafka. Avec --input-jsonl <fichier>, elle rejoue hors ligne un
  fichier JSONL du simulateur, sans MQTT (edge/offline.py).

- Premier signal : arrêt propre. La file est vidée (traitement, écriture, accusé), puis DISCONNECT.
- Second signal : arrêt après le lot en cours.
Les gestionnaires sont installés dans le fil principal seulement, comme pour le simulateur (D102), puis
restaurés.

Codes de sortie :
- 0 : statut completed ;
- 1 : statut incomplete (réceptions non traitées à l'arrêt) ou failed (erreur d'écriture, de traitement,
  d'abonnement) ;
- 2 : configuration invalide, ou connexion initiale impossible en --connect-timeout secondes.

Identifiants MQTT : variables SMART_HOSPITAL_EDGE_MQTT_USERNAME et SMART_HOSPITAL_EDGE_MQTT_PASSWORD, jamais en
argument ni dans le dépôt.
"""
from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from pathlib import Path

from edge import EDGE_VERSION
from edge.config import INSTANCE_PRODUCTION, INSTANCE_TEST, INSTANCES
from edge.kafka_producer import KAFKA_COMPRESSIONS
from edge.mqtt_config import ConfigError, EdgeMqttConfig, instance_defaults
from edge.offline import EdgeFileReplay
from edge.subscriber import COMPLETED, EdgeSubscriber

EXIT_OK, EXIT_INCOMPLETE, EXIT_INVALID = 0, 1, 2
log = logging.getLogger("edge.cli")


def build_parser() -> argparse.ArgumentParser:
    d = EdgeMqttConfig()
    p = argparse.ArgumentParser(
        prog="python -m edge",
        description="Edge minimal : abonné MQTT (QoS 1) de l'instance de production "
                    "(smart-hospital/v2/devices/+/vitals, défaut) ou de test "
                    "(smart-hospital-test/v2/devices/+/vitals) ; validation, déduplication et séquences, sorties "
                    "JSONL locales, accusé après écriture.")
    p.add_argument("--version", action="version", version=f"%(prog)s {EDGE_VERSION}")
    p.add_argument("--instance", choices=INSTANCES, default=INSTANCE_PRODUCTION,
                   help="production (défaut, D92) ou test (racine smart-hospital-test, sans Kafka, D172)")
    p.add_argument("--broker-host", default=d.host)
    p.add_argument("--broker-port", type=int, default=d.port)
    p.add_argument("--client-id", default=None,
                   help="identifiant MQTT stable : la session persistante du broker lui est attachée (défaut : "
                        "smart-hospital-edge ; instance de test : smart-hospital-edge-test)")
    p.add_argument("--keepalive", type=int, default=d.keepalive_s, help="secondes (défaut 60)")
    p.add_argument("--connect-timeout", type=float, default=d.connect_timeout_s,
                   help="délai de la connexion initiale et de l'abonnement (secondes, défaut 10 ; 0 = sans limite)")
    p.add_argument("--output-root", type=Path, default=None,
                   help="répertoire des runs de l'Edge (défaut : runs/edge ; instance de test : runs/edge-test) ; un "
                        "sous-répertoire par run")
    p.add_argument("--input-jsonl", type=Path, default=None,
                   help="instance de test seulement : rejeu hors ligne d'un fichier JSONL du simulateur, sans MQTT")
    p.add_argument("--queue-max", type=int, default=d.queue_max)
    p.add_argument("--batch-max", type=int, default=d.batch_max)
    p.add_argument("--duplicate-window", type=int, default=d.duplicate_window,
                   help="messages par contexte dont les octets sont retenus (défaut 256, D155)")
    p.add_argument("--late-threshold-ms", type=float, default=None,
                   help="seuil de late_message ; désactivé par défaut (D158)")
    p.add_argument("--max-messages", type=int, default=None, help="essais : arrêt après N réceptions traitées")
    p.add_argument("--kafka-bootstrap-servers", default=d.kafka_bootstrap_servers,
                   help="serveurs Kafka en production (défaut 127.0.0.1:9092, D76, D178)")
    p.add_argument("--kafka-topic-prefix", default=d.kafka_topic_prefix,
                   help="préfixe des topics Kafka (défaut smart-hospital.vitals, D179)")
    p.add_argument("--kafka-timeout", type=float, default=d.kafka_timeout_s,
                   help="délai maximal du flush Kafka par lot en secondes (défaut 10.0, D180)")
    p.add_argument("--kafka-compression", choices=KAFKA_COMPRESSIONS, default=d.kafka_compression,
                   help="compression du producteur Kafka (défaut none)")
    p.add_argument("--no-kafka", action="store_true",
                   help="désactive la publication Kafka sur l'instance de production (essais JSONL locaux)")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return p


def config_from_args(args, env=None) -> EdgeMqttConfig:
    defaults = instance_defaults(args.instance)
    client_id = defaults["client_id"] if args.client_id is None else args.client_id
    output_root = defaults["output_root"] if args.output_root is None else args.output_root
    kafka_enabled = False if args.no_kafka else defaults["kafka_enabled"]
    return EdgeMqttConfig.from_env(
        env, host=args.broker_host, port=args.broker_port, client_id=client_id, keepalive_s=args.keepalive,
        connect_timeout_s=args.connect_timeout, output_root=output_root, queue_max=args.queue_max,
        batch_max=args.batch_max, duplicate_window=args.duplicate_window, late_threshold_ms=args.late_threshold_ms,
        max_messages=args.max_messages, instance=args.instance, subscription=defaults["subscription"],
        kafka_enabled=kafka_enabled, kafka_bootstrap_servers=args.kafka_bootstrap_servers,
        kafka_topic_prefix=args.kafka_topic_prefix, kafka_timeout_s=args.kafka_timeout,
        kafka_compression=args.kafka_compression)


def exit_code(subscriber: EdgeSubscriber) -> int:
    if subscriber.status == COMPLETED:
        return EXIT_OK
    if subscriber.termination.get("reason") == "connect_failed":
        return EXIT_INVALID
    return EXIT_INCOMPLETE


def _install_signals(subscriber: EdgeSubscriber) -> dict:
    if threading.current_thread() is not threading.main_thread():
        return {}
    received = []

    def handler(signum, frame):
        name = signal.Signals(signum).name
        received.append(name)
        if len(received) == 1:
            log.warning("Edge : %s reçu, arrêt propre (vidange de la file) ; un second signal arrête après le lot "
                        "en cours", name)
            subscriber.request_stop("signal", signal_name=name)
        else:
            log.warning("Edge : second signal (%s) : arrêt après le lot en cours", name)
            subscriber.request_stop("signal", signal_name=name, force=True)

    previous = {}
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            previous[sig] = signal.signal(sig, handler)
    return previous


def main(argv: list[str] | None = None, env=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s %(message)s",
                        stream=sys.stderr)
    try:
        config = config_from_args(args, env)
        if args.input_jsonl is not None:
            if config.instance != INSTANCE_TEST:
                raise ConfigError("--input-jsonl est réservé à l'instance de test (--instance test, D172)")
            replay = EdgeFileReplay(config, args.input_jsonl)
    except ConfigError as exc:
        log.error("configuration invalide : %s", exc)
        return EXIT_INVALID
    if args.input_jsonl is not None:
        status = replay.run()
        code = EXIT_OK if status == COMPLETED else EXIT_INCOMPLETE
        print(f"edge_run_id={replay.edge_run_id} status={status} exit={code} directory={replay.directory}",
              flush=True)
        return code
    subscriber = EdgeSubscriber(config)
    previous = _install_signals(subscriber)
    try:
        status = subscriber.run()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    code = exit_code(subscriber)
    print(f"edge_run_id={subscriber.edge_run_id} status={status} exit={code} directory={subscriber.directory}",
          flush=True)
    return code
