"""Sorties JSONL locales de l'Edge (J2.5.1-C, D157, D159).

runs/edge/<edge_run_id>/ : accepted.jsonl, rejected.jsonl, duplicates.jsonl, manifest.json, metrics.json.

Une ligne = une réception et son résultat. La charge utile reçue est conservée à l'octet près (payload_b64 :
base64 des octets bruts, y compris s'ils ne sont ni UTF-8 ni JSON), avec son SHA-256 et sa taille, le topic,
les métadonnées MQTT et de réception, et la classification de l'Edge.

Durabilité (D159) : write_batch écrit les lignes d'un lot, puis appelle flush et os.fsync sur chaque fichier
touché, avant de rendre la main. Les accusés MQTT ne sont envoyés qu'ensuite. Les répertoires sont
synchronisés après création (POSIX ; sans équivalent sous Windows). Ce n'est pas une transaction avec MQTT, ni
une garantie contre une panne matérielle du disque. Un arrêt brutal pendant une écriture peut laisser une
dernière ligne incomplète, sans fin de ligne : un lecteur doit l'ignorer. Le message correspondant, non
acquitté, est alors renvoyé par le broker.
"""
from __future__ import annotations

import base64
import json
import os
from datetime import datetime
from pathlib import Path

from edge import EDGE_VERSION
from edge.models import EdgeResult, Status

ACCEPTED, REJECTED, DUPLICATES = "accepted", "rejected", "duplicates"
FILE_NAMES = {ACCEPTED: "accepted.jsonl", REJECTED: "rejected.jsonl", DUPLICATES: "duplicates.jsonl"}
TARGET_BY_STATUS = {Status.ACCEPTED: ACCEPTED, Status.REJECTED: REJECTED, Status.DUPLICATE: DUPLICATES,
                    Status.MESSAGE_ID_COLLISION: DUPLICATES}
RECORD_VERSION = 1   # version du format des lignes (enveloppe provisoire, forme définitive en J2.5.2 : E-Q22)


def iso_utc(instant: datetime) -> str:
    return instant.isoformat(timespec="microseconds").replace("+00:00", "Z")


def fsync_directory(path: Path) -> None:
    """Rend durable l'entrée d'un fichier créé dans un répertoire (POSIX). Sans objet sous Windows."""
    if os.name != "posix":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json_atomic(path: Path, data: dict) -> None:
    """Fichier temporaire, flush, fsync, puis remplacement atomique : jamais de JSON à moitié écrit."""
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=False).encode("utf-8") + b"\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_directory(path.parent)


def reception_record(edge_run_id: str, reception, result: EdgeResult) -> dict:
    """Ligne JSONL d'une réception (reception : edge.subscriber.Reception ou objet équivalent)."""
    record = {
        "record_version": RECORD_VERSION,
        "edge_run_id": edge_run_id,
        "edge_version": EDGE_VERSION,
        "reception_seq": reception.seq,
        "received_at": iso_utc(result.received_at),
        "topic": result.topic,
        "mqtt": {"qos": reception.qos, "retain": reception.retain, "dup": reception.dup, "mid": reception.mid,
                 "connection": reception.epoch},
        "status": result.status.value,
        "message_id": result.message_id,
        "run_id": result.run_id,
        "device_id": result.device_id,
        "sequence": result.sequence,
        "latency_ms": None if result.latency_ms is None else round(result.latency_ms, 3),
    }
    if result.status is Status.ACCEPTED:
        record["events"] = [e.value for e in result.events]
        record["gap"] = (None if result.gap is None else
                         {"first": result.gap.first, "last": result.gap.last, "size": result.gap.size,
                          "initial": result.gap.initial})
        record["gap_closed"] = result.gap_closed
    elif result.status is Status.REJECTED:
        r = result.rejection
        record["rejection"] = {"reason": r.reason.value, "stage": r.stage.value, "detail": r.detail, "path": r.path}
    else:
        record["duplicate_check"] = None if result.duplicate_check is None else result.duplicate_check.value
        record["differing_fields"] = list(result.differing_fields)
    record["payload_sha256"] = result.payload_sha256
    record["payload_size"] = len(result.payload)
    record["payload_b64"] = base64.b64encode(result.payload).decode("ascii")
    return record


def encode_json(record: dict) -> bytes:
    """Sérialise une enveloppe en JSON UTF-8 compact (partagé entre JSONL et Kafka, D180)."""
    return json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def encode_line(record: dict) -> bytes:
    return encode_json(record) + b"\n"


class EdgeOutputs:
    """Trois fichiers JSONL d'un run de l'Edge, créés dans un répertoire neuf (jamais réutilisé)."""

    def __init__(self, directory: Path):
        self.directory = Path(directory)
        self.directory.parent.mkdir(parents=True, exist_ok=True)
        self.directory.mkdir(exist_ok=False)            # un run de l'Edge n'écrase jamais un autre run
        fsync_directory(self.directory.parent)
        self._files = {name: open(self.directory / file, "xb") for name, file in FILE_NAMES.items()}
        fsync_directory(self.directory)
        self.lines = {name: 0 for name in FILE_NAMES}   # lignes écrites ET synchronisées
        self.bytes = {name: 0 for name in FILE_NAMES}
        self.fsyncs = 0
        self.closed = False

    def write_batch(self, records: list[tuple[str, dict]]) -> None:
        """Écrit puis synchronise (flush + fsync) chaque fichier touché. OSError : à traiter par l'appelant.

        Les compteurs ne progressent qu'après le fsync réussi d'un fichier.
        """
        grouped: dict[str, list[bytes]] = {}
        for target, record in records:
            grouped.setdefault(target, []).append(encode_line(record))
        for target, lines in grouped.items():
            f = self._files[target]
            data = b"".join(lines)
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            self.fsyncs += 1
            self.lines[target] += len(lines)
            self.bytes[target] += len(data)

    def close(self) -> None:
        """Synchronise et ferme chaque fichier, même si l'un échoue ; lève ensuite la première erreur."""
        if self.closed:
            return
        self.closed = True
        first_error: OSError | None = None
        for f in self._files.values():
            try:
                f.flush()
                os.fsync(f.fileno())
            except OSError as exc:
                first_error = first_error or exc
            finally:
                try:
                    f.close()
                except OSError as exc:
                    first_error = first_error or exc
        if first_error is not None:
            raise first_error

    def describe(self) -> dict:
        return {"directory": str(self.directory), "files": dict(FILE_NAMES),
                "lines": dict(self.lines), "bytes": dict(self.bytes), "fsyncs": self.fsyncs}
