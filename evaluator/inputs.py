"""Lecture des entrées de l'évaluateur et préconditions (J2.5.2-C, D173).

Trois entrées, lues comme des fichiers et jamais modifiées :
1. la vérité terrain du run, `<run_id>.scenario.json` (format 1 : D163, D169, D170) ;
2. le manifeste du simulateur du même run, `<run_id>.json`, dans le même répertoire (nom donné par la vérité terrain) ;
3. le répertoire d'un run de l'Edge : `manifest.json` et les sorties `accepted.jsonl`, `rejected.jsonl`,
   `duplicates.jsonl` (record_version 1, D157, D160).

Préconditions : chacune est `blocking` (l'évaluation est impossible ou trompeuse : `not_evaluable`) ou `partial`
(l'évaluation est faite, mais jamais présentée comme celle d'un run complet : `partial`).
- Vérité terrain non finale (`running`), invariant de D147 non vérifié, compteurs différents des événements :
  bloquant. Un arrêt brutal laisse la vérité terrain à son dernier état écrit (D163) : ses événements sont
  incomplets, et une évaluation produirait de faux écarts.
- Run du simulateur orphelin ou en cours (`running`, D103) : bloquant. Run fini mais incomplet (interruption,
  plafond --max-ticks, erreur) : partiel.
- Run de l'Edge de l'instance de production : bloquant (un scénario ne va jamais en production, D146, D172). Run de
  l'Edge non terminé, réceptions non traitées, dernière ligne tronquée : partiel.
- J2.5.2-D (D175) : événement de données sur un appareil autre que Synthetic, ou compteur `data_injected` différent
  des messages modifiés recomptés : bloquant.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

GROUND_TRUTH_FORMAT = 1
EDGE_RECORD_VERSION = 1
TEST_TOPIC_ROOT = "smart-hospital-test"
EDGE_FILES = ("accepted", "rejected", "duplicates")
BLOCKING, PARTIAL = "blocking", "partial"


class InputError(Exception):
    """Entrée illisible : l'évaluation est impossible (code 2)."""


@dataclass
class Precondition:
    check: str
    ok: bool
    severity: str           # blocking ou partial : effet d'un échec
    detail: str

    def as_dict(self) -> dict:
        return {"check": self.check, "ok": self.ok, "severity": self.severity, "detail": self.detail}


@dataclass
class EdgeRecord:
    """Une ligne de sortie de l'Edge, réduite aux champs utiles à l'évaluation (sans la charge utile)."""

    file: str
    line: int
    reception_seq: int
    status: str
    topic: str
    run_id: str | None
    device_id: str | None
    sequence: int | None
    sha256: str
    events: tuple = ()
    gap: dict | None = None
    duplicate_check: str | None = None
    reason: str | None = None
    mqtt_dup: bool | None = None
    latency_ms: float | None = None
    payload_run_id: str | None = None    # rejet : run_id lu dans la charge utile, si elle est un objet JSON
    vitals: dict | None = None            # D175 : mesures reçues (seulement les messages visés par des données)

    def evidence(self) -> dict:
        data = {"file": f"{self.file}.jsonl", "line": self.line, "reception_seq": self.reception_seq,
                "status": self.status}
        if self.status == "accepted":
            data["sequence"] = self.sequence
            data["events"] = list(self.events)
            if self.gap is not None:
                data["gap"] = [self.gap.get("first"), self.gap.get("last")]
        elif self.status == "rejected":
            data["reason"] = self.reason
        else:
            data["duplicate_check"] = self.duplicate_check
        if self.mqtt_dup:
            data["mqtt_dup"] = True
        return data


@dataclass
class Inputs:
    ground_truth_path: Path
    ground_truth: dict
    ground_truth_sha256: str
    manifest_path: Path | None
    manifest: dict | None
    manifest_sha256: str | None
    edge_dir: Path
    edge_manifest: dict | None
    records: list[EdgeRecord] = field(default_factory=list)
    edge_files: dict = field(default_factory=dict)
    preconditions: list[Precondition] = field(default_factory=list)

    @property
    def run_id(self) -> str:
        return self.ground_truth.get("run_id")

    @property
    def input_type(self) -> str:
        """mqtt (abonné réel) ou jsonl (rejeu hors ligne, edge/offline.py)."""
        source = (self.edge_manifest or {}).get("input") or {"type": "mqtt"}
        return source.get("type", "mqtt")

    @property
    def blocked(self) -> bool:
        return any(not p.ok and p.severity == BLOCKING for p in self.preconditions)

    @property
    def partial(self) -> bool:
        return any(not p.ok and p.severity == PARTIAL for p in self.preconditions)


def _read_json(path: Path) -> tuple[dict, str]:
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise InputError(f"{path} illisible : {exc}") from None
    try:
        document = json.loads(data)
    except ValueError as exc:
        raise InputError(f"{path} n'est pas un JSON valide : {exc}") from None
    if not isinstance(document, dict):
        raise InputError(f"{path} : objet JSON attendu")
    return document, hashlib.sha256(data).hexdigest()


def _payload_run_id(payload_b64: str | None) -> str | None:
    """run_id d'une charge utile rejetée, si elle se décode en objet JSON (sinon None : non attribuable)."""
    if not payload_b64:
        return None
    try:
        message = json.loads(base64.b64decode(payload_b64, validate=True))
    except (ValueError, RecursionError, binascii.Error, UnicodeDecodeError):
        return None
    run_id = message.get("run_id") if isinstance(message, dict) else None
    return run_id if isinstance(run_id, str) else None


def _payload_vitals(payload_b64: str | None) -> dict | None:
    """Mesures (`vitals`) d'une charge utile acceptée, ou None si elle ne se décode pas en objet."""
    try:
        message = json.loads(base64.b64decode(payload_b64 or "", validate=True))
    except (ValueError, RecursionError, binascii.Error, UnicodeDecodeError):
        return None
    vitals = message.get("vitals") if isinstance(message, dict) else None
    return vitals if isinstance(vitals, dict) else None


def read_edge_records(directory: Path, decode: tuple[str, set] | None = None) -> tuple[list[EdgeRecord], dict]:
    """Lignes des trois sorties de l'Edge. Une dernière ligne sans fin de ligne est ignorée et signalée (D157).

    decode : (run_id, ensemble de (device_id, sequence)) dont les mesures acceptées sont décodées (D175) ; les
    autres charges utiles ne sont pas décodées.
    """
    run_id, keys = decode if decode is not None else (None, set())
    records: list[EdgeRecord] = []
    files: dict = {}
    for name in EDGE_FILES:
        path = directory / f"{name}.jsonl"
        info = {"lines": 0, "sha256": None, "truncated_last_line": False, "unexpected_record_version": 0}
        files[name] = info
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise InputError(f"sortie de l'Edge illisible : {path} ({exc})") from None
        info["sha256"] = hashlib.sha256(data).hexdigest()
        lines = data.split(b"\n")
        if lines and lines[-1] != b"":
            info["truncated_last_line"] = True      # arrêt brutal pendant une écriture : ligne ignorée
        for number, raw in enumerate(lines[:-1], 1):
            try:
                r = json.loads(raw)
            except ValueError as exc:
                raise InputError(f"{path}:{number} : ligne illisible ({exc})") from None
            info["lines"] += 1
            if r.get("record_version") != EDGE_RECORD_VERSION:
                info["unexpected_record_version"] += 1
            mqtt = r.get("mqtt") or {}
            rejection = r.get("rejection") or {}
            records.append(EdgeRecord(
                file=name, line=number, reception_seq=r.get("reception_seq"), status=r.get("status"),
                topic=r.get("topic"), run_id=r.get("run_id"), device_id=r.get("device_id"),
                sequence=r.get("sequence"), sha256=r.get("payload_sha256"), events=tuple(r.get("events") or ()),
                gap=r.get("gap"), duplicate_check=r.get("duplicate_check"), reason=rejection.get("reason"),
                mqtt_dup=mqtt.get("dup"), latency_ms=r.get("latency_ms"),
                payload_run_id=_payload_run_id(r.get("payload_b64")) if r.get("status") == "rejected" else None,
                vitals=(_payload_vitals(r.get("payload_b64"))
                        if r.get("status") == "accepted" and r.get("run_id") == run_id
                        and (r.get("device_id"), r.get("sequence")) in keys else None)))
    records.sort(key=lambda rec: rec.reception_seq)
    return records, files


def _event_counts(events: list) -> dict:
    counts = {"dropped": 0, "duplicated": 0, "altered": 0, "delayed": 0, "reordered": 0, "data_injected": 0}
    modified = set()                       # D164, D174 : messages dont au moins une mesure a été modifiée
    for e in events:
        if e.get("mechanism") == "data":
            if e.get("changed_signals"):
                modified.add((e.get("device_id"), e.get("sequence")))
            continue
        action = e.get("action")
        if action == "drop":
            counts["dropped"] += 1
        elif action == "duplicate":
            counts["duplicated"] += sum(1 for p in e.get("published", ()) if p.get("kind") == "copy")
        elif action == "alter":
            counts["altered"] += 1
        elif action == "delay":
            counts["delayed"] += 1
        elif action == "reorder":
            counts["reordered"] += 1
    counts["data_injected"] = len(modified)
    return counts


def load_inputs(ground_truth_path: Path, edge_dir: Path) -> Inputs:
    ground_truth_path, edge_dir = Path(ground_truth_path), Path(edge_dir)
    gt, gt_sha = _read_json(ground_truth_path)
    inputs = Inputs(ground_truth_path, gt, gt_sha, None, None, None, edge_dir, None)
    pre = inputs.preconditions

    # -- vérité terrain --------------------------------------------------------------------------------
    pre.append(Precondition("ground_truth_format", gt.get("ground_truth_format") == GROUND_TRUTH_FORMAT
                            and gt.get("kind") == "scenario_ground_truth", BLOCKING,
                            f"format {gt.get('ground_truth_format')!r}, type {gt.get('kind')!r} (attendu : 1, "
                            "scenario_ground_truth)"))
    pre.append(Precondition("ground_truth_final", gt.get("status") == "final", BLOCKING,
                            f"statut {gt.get('status')!r} : seule une vérité terrain finale est évaluée (D163) ; "
                            "une vérité terrain « running » (arrêt brutal) a perdu les événements postérieurs à sa "
                            "dernière écriture"))
    invariant = gt.get("invariant") or {}
    pre.append(Precondition("ground_truth_invariant", invariant.get("satisfied") is True, BLOCKING,
                            f"invariant de D147 : {invariant.get('satisfied')!r}"))
    events = gt.get("events") if isinstance(gt.get("events"), list) else []
    expected_counts = {k: (gt.get("counters") or {}).get(k) for k in _event_counts([])}
    pre.append(Precondition("ground_truth_counters", _event_counts(events) == expected_counts, BLOCKING,
                            f"compteurs {expected_counts} ; recomptés sur les événements : {_event_counts(events)}"))
    pre.append(Precondition("test_topic_root", gt.get("topic_root") == TEST_TOPIC_ROOT, BLOCKING,
                            f"racine {gt.get('topic_root')!r} (attendue : {TEST_TOPIC_ROOT}, D146)"))
    data_events = [e for e in events if e.get("mechanism") == "data"]
    synthetic = set((gt.get("devices") or {}).get("synthetic") or ())
    outside = sorted({e.get("device_id") for e in data_events
                      if e.get("device_id") not in synthetic or e.get("source_kind") != "synthetic"})
    pre.append(Precondition("data_on_synthetic_only", not outside, BLOCKING,
                            f"{len(data_events)} événement(s) de données ; appareils hors du Synthetic du run : "
                            f"{outside or 'aucun'} (D144, D174)"))

    # -- manifeste du simulateur -----------------------------------------------------------------------
    manifest_name = gt.get("manifest")
    if isinstance(manifest_name, str) and manifest_name:
        inputs.manifest_path = ground_truth_path.parent / manifest_name
        try:
            inputs.manifest, inputs.manifest_sha256 = _read_json(inputs.manifest_path)
        except InputError as exc:
            pre.append(Precondition("simulator_manifest", False, BLOCKING, str(exc)))
    else:
        pre.append(Precondition("simulator_manifest", False, BLOCKING, "vérité terrain sans nom de manifeste"))
    m = inputs.manifest
    if m is not None:
        scenario = m.get("scenario") or {}
        same = (m.get("run_id") == gt.get("run_id")
                and scenario.get("sha256") == (gt.get("scenario") or {}).get("sha256")
                and scenario.get("ground_truth") == ground_truth_path.name)
        pre.append(Precondition("simulator_manifest", same, BLOCKING,
                                f"manifeste {inputs.manifest_path.name} : run {m.get('run_id')!r}, scénario "
                                f"{scenario.get('sha256')!r}, vérité terrain {scenario.get('ground_truth')!r}"))
        pre.append(Precondition("simulator_run_finished", m.get("status") != "running", BLOCKING,
                                f"statut du manifeste {m.get('status')!r} : un run « running » est orphelin ou en "
                                "cours (D103), jamais évalué"))
        complete = m.get("status") == "completed" and gt.get("run_status") == "completed"
        pre.append(Precondition("simulator_run_complete", complete, PARTIAL,
                                f"statut {m.get('status')!r}, raisons {m.get('incomplete_reasons')!r}, vérité terrain "
                                f"{gt.get('run_status')!r} : un run interrompu ou limité n'est jamais évalué comme "
                                "complet"))

    # -- run de l'Edge ---------------------------------------------------------------------------------
    try:
        inputs.edge_manifest, _ = _read_json(edge_dir / "manifest.json")
    except InputError as exc:
        pre.append(Precondition("edge_manifest", False, BLOCKING, str(exc)))
        return inputs
    em = inputs.edge_manifest
    instance = (em.get("config") or {}).get("instance")
    pre.append(Precondition("edge_manifest", em.get("kind") == "edge_run", BLOCKING,
                            f"type {em.get('kind')!r}, version de l'Edge {em.get('edge_version')!r}"))
    pre.append(Precondition("edge_test_instance", instance == "test", BLOCKING,
                            f"instance {instance!r} : un scénario n'est évalué que sur l'instance de test (D146, "
                            "D172)"))
    pre.append(Precondition("edge_run_completed", em.get("status") == "completed", PARTIAL,
                            f"statut du run de l'Edge {em.get('status')!r}"))
    receptions = ((em.get("counters") or {}).get("receptions") or {})
    pre.append(Precondition("edge_all_processed", receptions.get("not_processed") == 0, PARTIAL,
                            f"réceptions non traitées : {receptions.get('not_processed')!r}"))
    data_keys = {(e.get("device_id"), e.get("sequence")) for e in data_events}
    try:
        inputs.records, inputs.edge_files = read_edge_records(edge_dir, (gt.get("run_id"), data_keys))
    except InputError as exc:
        pre.append(Precondition("edge_outputs", False, BLOCKING, str(exc)))
        return inputs
    truncated = [n for n, i in inputs.edge_files.items() if i["truncated_last_line"]]
    versions = sum(i["unexpected_record_version"] for i in inputs.edge_files.values())
    pre.append(Precondition("edge_outputs", not truncated and versions == 0, PARTIAL,
                            f"dernières lignes tronquées : {truncated or 'aucune'} ; lignes d'une autre "
                            f"record_version : {versions}"))
    return inputs
