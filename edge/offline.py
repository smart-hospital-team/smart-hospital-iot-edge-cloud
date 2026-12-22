"""Rejeu hors ligne d'un fichier JSONL du simulateur par l'instance de test (J2.5.2-C, A-06 (b), D172).

    python -m edge --instance test --input-jsonl <fichier>

Chaque ligne du fichier, au format du simulateur ({"topic":…,"qos":…,"retain":…,"payload":<octets du message>},
JsonlPublisher), est soumise à l'EdgeProcessor de l'instance de test, dans l'ordre du fichier. Le résultat est
écrit dans les mêmes sorties qu'un run MQTT (D157) : accepted.jsonl, rejected.jsonl, duplicates.jsonl,
manifest.json et metrics.json, avec les mêmes lignes (record_version 1).

- Aucune connexion MQTT et aucun accusé. Dans les lignes, `mqtt.qos` et `mqtt.retain` sont ceux de la ligne du
  fichier ; `mqtt.dup`, `mqtt.mid` et `mqtt.connection` valent null. `reception_seq` est le numéro de ligne.
- `received_at` est l'horloge de l'Edge au moment du traitement : hors ligne, la latence (received_at − sent_time)
  n'a pas de sens. Le manifeste l'indique (`input.latency_meaningful: false`).
- La charge utile est extraite telle quelle, entre « "payload": » et l'accolade finale, sans décoder la ligne
  entière : une charge altérée par un scénario (JSON tronqué, octets non UTF-8) est soumise intacte.
- Une ligne qui n'a pas la forme d'une ligne du simulateur arrête le rejeu (statut failed). Les lignes déjà
  traitées sont écrites. Ce n'est pas un message reçu : c'est un fichier d'entrée défectueux.
- Réservé à l'instance de test : l'instance de production ne lit que MQTT (D92, D160).
"""
from __future__ import annotations

import hashlib
import json
import logging
import platform
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path

from edge import EDGE_VERSION
from edge.checker import MessageChecker
from edge.config import INSTANCE_TEST, SUPPORTED_SCHEMA_VERSION
from edge.measures import Timing, peak_rss_bytes
from edge.mqtt_config import ConfigError, EdgeMqttConfig
from edge.outputs import TARGET_BY_STATUS, EdgeOutputs, iso_utc, reception_record, write_json_atomic
from edge.processor import EdgeProcessor

log = logging.getLogger("edge.offline")

RUNNING, COMPLETED, INCOMPLETE, FAILED = "running", "completed", "incomplete", "failed"
MANIFEST_VERSION = 1
PAYLOAD_KEY = b',"payload":'


class InputLineError(ValueError):
    """Ligne du fichier d'entrée qui n'a pas la forme d'une ligne JSONL du simulateur."""


def read_simulator_line(line: bytes, number: int) -> tuple[str, object, object, bytes]:
    """(topic, qos, retain, octets de la charge utile) d'une ligne JSONL du simulateur."""
    body = line[:-1] if line.endswith(b"\n") else line
    cut = body.find(PAYLOAD_KEY)
    if cut < 0 or not body.endswith(b"}"):
        raise InputLineError(f"ligne {number} : forme inattendue (ligne JSONL du simulateur attendue)")
    try:
        header = json.loads(body[:cut] + b"}")
    except ValueError as exc:
        raise InputLineError(f"ligne {number} : en-tête illisible ({exc})") from None
    topic = header.get("topic") if isinstance(header, dict) else None
    if not isinstance(topic, str):
        raise InputLineError(f"ligne {number} : topic absent de l'en-tête")
    return topic, header.get("qos"), header.get("retain"), body[cut + len(PAYLOAD_KEY):-1]


@dataclass(frozen=True)
class FileReception:
    """Réception lue dans un fichier : mêmes attributs qu'une réception MQTT, sans métadonnées de connexion."""

    seq: int
    topic: str
    payload: bytes
    qos: object
    retain: object
    received_at: datetime
    dup: None = None
    mid: None = None
    epoch: None = None


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _version(package: str) -> str | None:
    try:
        return metadata.version(package)
    except metadata.PackageNotFoundError:
        return None


class EdgeFileReplay:
    def __init__(self, config: EdgeMqttConfig, input_path: Path, *, processor: EdgeProcessor | None = None,
                 clock=None, edge_run_id: str | None = None):
        self.config = config.validate()
        if self.config.instance != INSTANCE_TEST:
            raise ConfigError("le rejeu d'un fichier JSONL est réservé à l'instance de test (D172) : l'instance de "
                              "production ne lit que MQTT (D92)")
        self.input_path = Path(input_path)
        if not self.input_path.is_file():
            raise ConfigError(f"fichier d'entrée introuvable : {self.input_path}")
        self.edge_run_id = edge_run_id or str(uuid.uuid4())
        self.directory = self.config.output_root / self.edge_run_id
        self.processor = processor or EdgeProcessor(MessageChecker(instance=INSTANCE_TEST),
                                                    duplicate_window=self.config.duplicate_window,
                                                    late_threshold_ms=self.config.late_threshold_ms)
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self.status = "created"
        self.termination = {"reason": None, "signal": None, "detail": None}
        self.input = {"type": "jsonl", "file": self.input_path.name, "sha256": None, "lines": None,
                      "latency_meaningful": False}
        self.receptions = {"read": 0, "processed": 0, "not_written": 0}
        self.outputs: EdgeOutputs | None = None
        self.started_at: datetime | None = None
        self.ended_at: datetime | None = None
        self.timings = {"processing": Timing(), "write_batch": Timing()}

    def run(self) -> str:
        self.input["sha256"] = _sha256_file(self.input_path)
        self.started_at = self._clock()
        self.outputs = EdgeOutputs(self.directory)
        self.status = RUNNING
        self._write_manifest()
        log.info("Edge %s (instance de test, hors ligne) : run %s, entrée %s, sorties %s", EDGE_VERSION,
                 self.edge_run_id, self.input_path, self.directory)
        batch: list[tuple[str, dict]] = []
        fatal = None
        try:
            with open(self.input_path, "rb") as f:
                for number, line in enumerate(f, 1):
                    limit = self.config.max_messages
                    if limit is not None and self.receptions["read"] >= limit:
                        self.termination.update(reason="max_messages")
                        break
                    topic, qos, retain, payload = read_simulator_line(line, number)
                    self.receptions["read"] += 1
                    reception = FileReception(number, topic, payload, qos, retain, self._clock())
                    t0 = time.perf_counter()
                    result = self.processor.process(topic, payload, received_at=reception.received_at)
                    self.timings["processing"].add(time.perf_counter() - t0)
                    batch.append((TARGET_BY_STATUS[result.status],
                                  reception_record(self.edge_run_id, reception, result)))
                    if len(batch) >= self.config.batch_max:
                        self._write(batch)
                        batch = []
                else:
                    self.input["lines"] = self.receptions["read"]
        except InputLineError as exc:
            fatal = ("invalid_input_line", str(exc))   # la ligne défectueuse n'est pas une réception
        except OSError as exc:
            fatal = ("write_error", repr(exc))
        except KeyboardInterrupt:
            self.termination.update(reason="interrupted")
        if batch and (fatal is None or fatal[0] == "invalid_input_line"):   # lignes valides déjà traitées
            try:
                self._write(batch)
            except OSError as exc:
                fatal = ("write_error", repr(exc))
        return self._close(fatal)

    def _write(self, batch: list[tuple[str, dict]]) -> None:
        t0 = time.perf_counter()
        try:
            self.outputs.write_batch(batch)
        except OSError:
            self.receptions["not_written"] += len(batch)
            raise
        self.timings["write_batch"].add(time.perf_counter() - t0)
        self.receptions["processed"] += len(batch)

    def _close(self, fatal) -> str:
        try:
            self.outputs.close()
        except OSError as exc:
            fatal = fatal or ("write_error", repr(exc))
        self.ended_at = self._clock()
        if fatal is not None:
            self.status = FAILED
            self.termination.update(reason=fatal[0], detail=fatal[1])
            log.error("Edge (hors ligne) : arrêt sur erreur %s : %s", *fatal)
        elif self.termination["reason"] == "interrupted":
            self.status = INCOMPLETE
        else:
            self.status = COMPLETED
            if self.termination["reason"] is None:
                self.termination["reason"] = "end_of_input"
        write_json_atomic(self.directory / "metrics.json", self.metrics())
        self._write_manifest()
        log.info("Edge (hors ligne) : run %s terminé, statut %s", self.edge_run_id, self.status)
        return self.status

    def metrics(self) -> dict:
        receptions = dict(self.receptions,
                          not_processed=self.receptions["read"] - self.receptions["processed"]
                          - self.receptions["not_written"])
        return {
            "edge_run_id": self.edge_run_id,
            "generated_at": iso_utc(self._clock()),
            "input": dict(self.input),
            "receptions": receptions,
            "processor": dict(self.processor.counters.as_dict(), open_missing_sequences=self.processor.missing_count(),
                              contexts=len(self.processor.sequences.contexts())),
            "outputs": dict(self.outputs.describe() if self.outputs else {}),
            "timings_ms": {name: t.summary() for name, t in self.timings.items()},
            "process": {"peak_rss_bytes": peak_rss_bytes()},
        }

    def _write_manifest(self) -> None:
        duration = None
        if self.started_at and self.ended_at:
            duration = round((self.ended_at - self.started_at).total_seconds(), 3)
        manifest = {
            "manifest_version": MANIFEST_VERSION,
            "kind": "edge_run",
            "edge_run_id": self.edge_run_id,
            "edge_version": EDGE_VERSION,
            "contract_version": SUPPORTED_SCHEMA_VERSION,
            "status": self.status,
            "started_at": iso_utc(self.started_at) if self.started_at else None,
            "ended_at": iso_utc(self.ended_at) if self.ended_at else None,
            "duration_s": duration,
            "subscription": None,          # hors ligne : aucun abonnement MQTT
            "input": dict(self.input),
            "config": self.config.describe(),
            "outputs": self.outputs.describe() if self.outputs else None,
            "runtime": {"python": platform.python_version(), "platform": platform.platform(),
                        "jsonschema": _version("jsonschema")},
            "state": "mémoire seulement (D156)",
            "termination": dict(self.termination),
        }
        if self.status != RUNNING:
            m = self.metrics()
            manifest["counters"] = {"receptions": m["receptions"], "processor": m["processor"],
                                    "outputs": m["outputs"]["lines"]}
        write_json_atomic(self.directory / "manifest.json", manifest)
