"""Scenario Engine (J2.5.2-A, B et D ; D143 à D149, D161 à D171, D174).

Ce module charge et valide une définition de scénario JSON (format 1) : règles de composition des injections,
format des actions techniques (D167) et de données (D174), dérivation déterministe par message (SHA-256),
compteurs et vérité terrain.

J2.5.2-B (simulateur 0.9.0) : les injections **techniques** (mécanisme `publisher`) sont acceptées et appliquées
par le décorateur `simulator.scenario_publisher.ScenarioPublisher` (D168).
J2.5.2-D (simulateur 0.10.0) : les injections **de données** (mécanisme `data`) du périmètre initial (Q-01, Q-03,
Q-04 ; D143) sont acceptées et appliquées aux seuls flux Synthetic, entre `sample_at` et `build`, par
`simulator.scenario_data.DataInjector` (D174). Un run avec scénario :
- publie sous la racine de test, quelle que soit la vitesse (D146, D162) ;
- est fini (D161) ;
- écrit la clé `scenario` du manifeste (D148, D164) et le fichier de vérité terrain `runs/<run_id>.scenario.json`
  (D144, D163).

Hors des messages visés par une injection, ses messages sont ceux d'un run sans scénario. Le contrat 2.0.0 est
inchangé et rien n'est ajouté aux messages. Sans scénario, ce module n'est pas utilisé.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

from simulator.synthetic import SEED_MAX, SPO2_CEILING

SCENARIO_FORMAT = 1                     # D161 : seule version de format acceptée
GROUND_TRUTH_FORMAT = 1                 # D163
MAX_DEFINITION_BYTES = 1_048_576        # garde-fou : une définition n'est pas un jeu de données

DERIVATION_NAMESPACE = "smart-hospital-scenario"   # D165 : espace distinct de smart-hospital-synthetic (D119)
DERIVATION_SCHEME = 1

# D147 et D164 : compteurs de scénario, initialisés à zéro ; aucun n'est incrémenté en J2.5.2-A.
COUNTER_NAMES = ("dropped", "duplicated", "altered", "delayed", "reordered", "data_injected")

MECHANISM_PUBLISHER = "publisher"       # anomalies techniques : décorateur du Publisher (D145)
MECHANISM_DATA = "data"                 # anomalies de données : couture entre sample_at et build (Synthetic, D144)
MECHANISMS = (MECHANISM_PUBLISHER, MECHANISM_DATA)
SIGNALS = ("hr", "pulse", "resp", "spo2")   # noms des mesures dans les deux sources (P30)

# Catalogue de référence (D143) : 37 identifiants stables, plus S-08 (D170, J2.5.2-B), soit 38. Familles S, T, H :
# techniques (mécanisme publisher) ; Q, P : données (mécanisme data, Synthetic seulement) ; E : cas extrêmes, sans
# injection par scénario. S-08 : incohérence entre le topic et le device_id du message (identifiants bien formés).
CATALOG = tuple([f"S-{i:02d}" for i in range(1, 9)] + [f"T-{i:02d}" for i in range(1, 8)]
                + [f"H-{i:02d}" for i in range(1, 8)] + [f"Q-{i:02d}" for i in range(1, 7)]
                + [f"P-{i:02d}" for i in range(1, 5)] + [f"E-{i:02d}" for i in range(1, 7)])
FAMILY_MECHANISM = {"S": MECHANISM_PUBLISHER, "T": MECHANISM_PUBLISHER, "H": MECHANISM_PUBLISHER,
                    "Q": MECHANISM_DATA, "P": MECHANISM_DATA}

IDENT_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}\Z")        # sans « / » : composant sûr de la dérivation
VERSION_RE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\Z")
DEVICE_RE = re.compile(r"MON-[0-9]{3}\Z")

TOP_LEVEL_REQUIRED = ("scenario_format", "id", "version", "seed", "injections")
TOP_LEVEL_ALLOWED = TOP_LEVEL_REQUIRED + ("description",)
INJECTION_REQUIRED = ("id", "catalog_id", "mechanism", "target", "window")
# J2.5.2-D (D174) : une injection de données déclare son action ; elle s'applique à tous les ticks de sa fenêtre,
# sans sélection (A-07 : « données : signal et intervalle, par appareil »).
DATA_REQUIRED = INJECTION_REQUIRED + ("action",)
DATA_ALLOWED = DATA_REQUIRED + ("params", "expected", "description")
# J2.5.2-B (D167) : une injection technique (mécanisme publisher) déclare aussi son action et sa sélection.
PUBLISHER_REQUIRED = INJECTION_REQUIRED + ("action", "selection")
PUBLISHER_ALLOWED = PUBLISHER_REQUIRED + ("params", "expected", "description")

ACTION_DROP, ACTION_DUPLICATE, ACTION_DELAY, ACTION_REORDER, ACTION_ALTER = (
    "drop", "duplicate", "delay", "reorder", "alter")
ACTIONS = (ACTION_DROP, ACTION_DUPLICATE, ACTION_DELAY, ACTION_REORDER, ACTION_ALTER)
# D167 : action imposée par l'identifiant du catalogue. Les autres identifiants techniques (T-05 à T-07, H-01 à
# H-04, H-06, H-07) ne sont pas injectables en 0.9.0 : couverts par l'existant ou hors du périmètre initial.
ACTION_BY_CATALOG = {"T-01": ACTION_DUPLICATE, "T-02": ACTION_DROP, "H-05": ACTION_DROP, "T-03": ACTION_DELAY,
                     "T-04": ACTION_REORDER, **{f"S-{i:02d}": ACTION_ALTER for i in range(1, 9)}}
# D168 : variantes d'altération, par identifiant du catalogue. D170 : device_mismatch relève de S-08, et non plus
# de S-05, qui ne garde que les valeurs mal formées (malformed_field).
ALTER_VARIANTS = {"S-01": ("truncate", "invalid_utf8"), "S-02": ("remove_field",), "S-03": ("add_field",),
                  "S-04": ("wrong_type",), "S-05": ("malformed_field",), "S-06": ("unsupported_version",),
                  "S-07": ("source_mismatch",), "S-08": ("device_mismatch",)}
ROOT_FIELDS = ("schema_version", "message_type", "message_id", "run_id", "device_id", "patient_id", "sequence",
               "event_time", "sent_time", "vitals", "source", "simulation")          # contrat 2.0.0, § 3
WRONG_TYPE_FIELDS = ("sequence", "vitals.hr_bpm", "vitals.pulse_bpm", "vitals.resp_rpm", "vitals.spo2_pct",
                     "simulation.tick", "simulation.speed")
MALFORMED_FIELDS = ("message_id", "run_id", "device_id", "patient_id", "event_time", "sent_time")
VARIANT_FIELDS = {"remove_field": ROOT_FIELDS, "wrong_type": WRONG_TYPE_FIELDS, "malformed_field": MALFORMED_FIELDS}
MISMATCH_DEVICE_ID = "MON-000"          # D168 : identifiant bien formé, attribué à aucun appareil
EXTRA_FIELD = "unexpected_field"        # D168 : champ ajouté par add_field
UNSUPPORTED_VERSION = "1.0.0"           # D168 : version du contrat archivé (D89)
MALFORMED_VALUE = "malformed"           # D168 : valeur de malformed_field
# D174 : actions de données, imposées par l'identifiant du catalogue. Les autres identifiants Q et P (Q-02, Q-05,
# Q-06, P-01 à P-04) ne sont pas injectables en 0.10.0 : hors du périmètre initial (D143 ; cadrage J2.5.0, § 6.3).
ACTION_SET_NULL, ACTION_FREEZE, ACTION_JUMP = "set_null", "freeze", "jump"
DATA_ACTIONS = (ACTION_SET_NULL, ACTION_FREEZE, ACTION_JUMP)
DATA_ACTION_BY_CATALOG = {"Q-01": ACTION_SET_NULL, "Q-03": ACTION_FREEZE, "Q-04": ACTION_JUMP}
MAX_JUMP_DELTA = 250
# D174 : domaine de sortie du générateur Synthetic (synthetic.next_vitals) ; un saut y est borné.
SIGNAL_DOMAIN = {"hr": (0, None), "pulse": (0, None), "resp": (0, None), "spo2": (0, SPO2_CEILING)}
SELECTION_ALL, SELECTION_EVERY, SELECTION_PROBABILITY = "all", "every", "probability"
SELECTION_MODES = (SELECTION_ALL, SELECTION_EVERY, SELECTION_PROBABILITY)
MAX_COPIES, MAX_DELAY_TICKS, MAX_REORDER_AFTER, MAX_EVERY = 10, 3600, 100, 100_000

GROUND_TRUTH_RUNNING = "running"        # écrit au démarrage du run
GROUND_TRUTH_FINAL = "final"            # écrit à la fermeture contrôlée ; plus jamais modifié ensuite


class ScenarioError(ValueError):
    """Définition de scénario invalide, ou incompatible avec le run : rien n'est publié (code 2)."""


# -- Lecture stricte -------------------------------------------------------------------------------
def _unique_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ScenarioError(f"clé JSON répétée : {key!r}")
        obj[key] = value
    return obj


def _reject_constant(name):
    raise ScenarioError(f"littéral non JSON : {name}")


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_keys(obj: dict, where: str, required, allowed) -> None:
    missing = [k for k in required if k not in obj]
    if missing:
        raise ScenarioError(f"{where} : champ(s) obligatoire(s) absent(s) : {', '.join(missing)}")
    unknown = sorted(set(obj) - set(allowed))
    if unknown:
        raise ScenarioError(f"{where} : champ(s) inconnu(s) : {', '.join(unknown)} (format {SCENARIO_FORMAT} strict)")


def _check_ident(value, where: str) -> str:
    if not isinstance(value, str) or not IDENT_RE.match(value):
        raise ScenarioError(f"{where} doit être une chaîne de 1 à 64 caractères [a-z0-9._-], commençant par une "
                            f"lettre minuscule ou un chiffre (reçu : {value!r})")
    return value


# -- Modèle ----------------------------------------------------------------------------------------
@dataclass(frozen=True)
class InjectionSpec:
    """Entrée d'injection validée (format 1). Son application relève des sous-jalons B (publisher) et D (data)."""

    id: str
    catalog_id: str
    mechanism: str
    device_ids: tuple[str, ...]
    signals: tuple[str, ...]          # vide pour le mécanisme publisher
    start_tick: int
    duration_ticks: int
    description: str | None = None
    # J2.5.2-B (D167) : action, sélection, paramètres et résultat attendu d'une injection technique.
    # J2.5.2-D (D174) : action, paramètres et résultat attendu d'une injection de données (sans sélection).
    action: str | None = None
    selection: dict | None = None     # {"mode": "all"} | {"mode": "every", "n": n} | {"mode": "probability", "p": p}
    params: dict | None = None        # normalisés : {} pour drop, set_null et freeze
    expected: dict | None = None      # résultat attendu à l'Edge pour le message visé (statique, D169, D174)

    @property
    def end_tick(self) -> int:        # exclu
        return self.start_tick + self.duration_ticks

    def to_dict(self) -> dict:
        target = {"device_ids": list(self.device_ids)}
        if self.signals:
            target["signals"] = list(self.signals)
        d = {"id": self.id, "catalog_id": self.catalog_id, "mechanism": self.mechanism}
        if self.action is not None:
            d["action"] = self.action
        d.update(target=target, window={"start_tick": self.start_tick, "duration_ticks": self.duration_ticks})
        if self.selection is not None:
            d["selection"] = dict(self.selection)
        if self.params is not None:
            d.update(params=dict(self.params), expected=dict(self.expected))
        if self.description is not None:
            d["description"] = self.description
        return d


@dataclass(frozen=True)
class Scenario:
    id: str
    version: str
    seed: int
    injections: tuple[InjectionSpec, ...]
    sha256: str                       # empreinte des octets du fichier de définition
    file: str                         # nom du fichier (sans répertoire : aucun chemin local dans le manifeste)
    description: str | None = None
    scenario_format: int = SCENARIO_FORMAT


@dataclass
class ScenarioCounters:
    """Compteurs de scénario (D147, D164), séparés des compteurs historiques du manifeste."""

    dropped: int = 0
    duplicated: int = 0
    altered: int = 0
    delayed: int = 0
    reordered: int = 0
    data_injected: int = 0

    def to_dict(self) -> dict:
        return {name: getattr(self, name) for name in COUNTER_NAMES}


# -- Actions techniques (D167, D168) ---------------------------------------------------------------
def alter_expected_reason(variant: str, field: str | None) -> str:
    """Motif de rejet attendu à l'Edge 0.3.0 (D150 à D155) pour une variante d'altération."""
    if variant == "truncate":
        return "invalid_json"
    if variant == "invalid_utf8":
        return "invalid_encoding"
    if variant == "unsupported_version" or (variant == "remove_field" and field == "schema_version"):
        return "unsupported_schema_version"
    if variant == "device_mismatch":
        return "topic_device_mismatch"
    return "schema_validation_failed"     # remove_field, add_field, wrong_type, malformed_field, source_mismatch


def static_expectation(action: str, params: dict) -> dict:
    """Résultat attendu à l'Edge pour le message visé, indépendant du déroulement du run (D169)."""
    if action == ACTION_DROP:
        return {"edge_status": "not_received"}
    if action == ACTION_DUPLICATE:
        return {"edge_status": "accepted", "copies_status": "duplicate"}
    if action == ACTION_ALTER:
        return {"edge_status": "rejected", "edge_reason": alter_expected_reason(params["variant"], params.get("field"))}
    return {"edge_status": "accepted"}    # delay, reorder


# -- Actions de données (D174) ---------------------------------------------------------------------
def static_data_expectation() -> dict:
    """Résultat attendu d'une anomalie de données : message accepté par l'Edge, sans aucune détection (D149) ; la
    qualification relève de Silver (D149, cadrage J2.5.0, § 6.3). Aucun seuil ni règle clinique."""
    return {"edge_status": "accepted", "edge_detection": "none", "qualified_in": "silver"}


def _parse_data_action(raw: dict, catalog_id: str, where: str, duration: int) -> tuple[str, dict, dict]:
    action = raw["action"]
    if action not in DATA_ACTIONS:
        raise ScenarioError(f"{where}.action doit valoir {', '.join(DATA_ACTIONS)} pour le mécanisme data "
                            f"(reçu : {action!r})")
    if catalog_id not in DATA_ACTION_BY_CATALOG:
        raise ScenarioError(f"{where}.catalog_id {catalog_id} : aucune injection de données n'est prise en charge pour "
                            f"cet identifiant en 0.10.0 (hors du périmètre initial, D143, D174 ; disponibles : "
                            f"{', '.join(sorted(DATA_ACTION_BY_CATALOG))})")
    if action != DATA_ACTION_BY_CATALOG[catalog_id]:
        raise ScenarioError(f"{where} : {catalog_id} s'injecte par l'action {DATA_ACTION_BY_CATALOG[catalog_id]!r}, "
                            f"et non {action!r} (D174)")
    w = f"{where}.params"
    params = raw.get("params")
    if params is not None and not isinstance(params, dict):
        raise ScenarioError(f"{w} doit être un objet")
    params = {} if params is None else params
    if action == ACTION_JUMP:
        _check_keys(params, w, ("delta",), ("delta",))
        delta = params["delta"]
        if not _is_int(delta) or delta == 0 or abs(delta) > MAX_JUMP_DELTA:
            raise ScenarioError(f"{w}.delta doit être un entier non nul de -{MAX_JUMP_DELTA} à {MAX_JUMP_DELTA} "
                                f"(reçu : {delta!r})")
        params = {"delta": delta}
    else:
        _check_keys(params, w, (), ())
        params = {}
    if action == ACTION_FREEZE and duration < 2:
        raise ScenarioError(f"{where}.window.duration_ticks doit valoir au moins 2 pour un plateau : la valeur du "
                            "premier tick est répétée sur les suivants (D174)")
    expected = static_data_expectation()
    if "expected" in raw and raw["expected"] != expected:
        raise ScenarioError(f"{where}.expected {raw['expected']!r} ne correspond pas au résultat attendu d'une "
                            f"anomalie de données ({expected!r}, D174)")
    return action, params, expected


def _positive_int(value, where: str, low: int, high: int) -> int:
    if not _is_int(value) or not low <= value <= high:
        raise ScenarioError(f"{where} doit être un entier de {low} à {high} (reçu : {value!r})")
    return value


def _parse_selection(raw, where: str) -> dict:
    if not isinstance(raw, dict) or "mode" not in raw:
        raise ScenarioError(f"{where}.selection doit être un objet avec mode ({', '.join(SELECTION_MODES)})")
    mode = raw["mode"]
    if mode == SELECTION_ALL:
        _check_keys(raw, f"{where}.selection", ("mode",), ("mode",))
        return {"mode": mode}
    if mode == SELECTION_EVERY:
        _check_keys(raw, f"{where}.selection", ("mode", "n"), ("mode", "n"))
        return {"mode": mode, "n": _positive_int(raw["n"], f"{where}.selection.n", 2, MAX_EVERY)}
    if mode == SELECTION_PROBABILITY:
        _check_keys(raw, f"{where}.selection", ("mode", "p"), ("mode", "p"))
        p = raw["p"]
        if isinstance(p, bool) or not isinstance(p, (int, float)) or not 0 < p <= 1:
            raise ScenarioError(f"{where}.selection.p doit être un nombre de ]0, 1] (reçu : {p!r})")
        return {"mode": mode, "p": float(p)}
    raise ScenarioError(f"{where}.selection.mode doit valoir {', '.join(SELECTION_MODES)} (reçu : {mode!r})")


def _parse_params(action: str, catalog_id: str, raw, where: str) -> dict:
    w = f"{where}.params"
    if raw is not None and not isinstance(raw, dict):
        raise ScenarioError(f"{w} doit être un objet")
    raw = {} if raw is None else raw
    if action == ACTION_DROP:
        _check_keys(raw, w, (), ())
        return {}
    if action == ACTION_DUPLICATE:
        _check_keys(raw, w, ("copies",), ("copies",))
        return {"copies": _positive_int(raw["copies"], f"{w}.copies", 1, MAX_COPIES)}
    if action == ACTION_DELAY:
        _check_keys(raw, w, ("ticks",), ("ticks",))
        return {"ticks": _positive_int(raw["ticks"], f"{w}.ticks", 1, MAX_DELAY_TICKS)}
    if action == ACTION_REORDER:
        _check_keys(raw, w, ("after",), ("after",))
        return {"after": _positive_int(raw["after"], f"{w}.after", 1, MAX_REORDER_AFTER)}
    variant = raw.get("variant")
    variants = ALTER_VARIANTS[catalog_id]
    if variant not in variants:
        raise ScenarioError(f"{w}.variant doit valoir {', '.join(variants)} pour {catalog_id} (reçu : {variant!r})")
    if variant in VARIANT_FIELDS:
        _check_keys(raw, w, ("variant", "field"), ("variant", "field"))
        if raw["field"] not in VARIANT_FIELDS[variant]:
            raise ScenarioError(f"{w}.field doit valoir {', '.join(VARIANT_FIELDS[variant])} pour {variant} "
                                f"(reçu : {raw['field']!r})")
        return {"variant": variant, "field": raw["field"]}
    _check_keys(raw, w, ("variant",), ("variant",))
    return {"variant": variant}


def _parse_action(raw: dict, catalog_id: str, where: str) -> tuple[str, dict, dict, dict]:
    action = raw["action"]
    if action not in ACTIONS:
        raise ScenarioError(f"{where}.action doit valoir {', '.join(ACTIONS)} (reçu : {action!r})")
    if catalog_id not in ACTION_BY_CATALOG:
        raise ScenarioError(f"{where}.catalog_id {catalog_id} : aucune injection technique n'est prise en charge pour "
                            f"cet identifiant en 0.9.0 (D167 ; disponibles : {', '.join(sorted(ACTION_BY_CATALOG))})")
    if action != ACTION_BY_CATALOG[catalog_id]:
        raise ScenarioError(f"{where} : {catalog_id} s'injecte par l'action {ACTION_BY_CATALOG[catalog_id]!r}, et non "
                            f"{action!r} (D167)")
    selection = _parse_selection(raw["selection"], where)
    params = _parse_params(action, catalog_id, raw.get("params"), where)
    expected = static_expectation(action, params)
    if "expected" in raw and raw["expected"] != expected:
        raise ScenarioError(f"{where}.expected {raw['expected']!r} ne correspond pas au résultat attendu de l'action "
                            f"({expected!r}, D169)")
    return action, selection, params, expected


# -- Validation ------------------------------------------------------------------------------------
def _parse_injection(raw, index: int) -> InjectionSpec:
    where = f"injections[{index}]"
    if not isinstance(raw, dict):
        raise ScenarioError(f"{where} doit être un objet")
    if raw.get("mechanism") == MECHANISM_PUBLISHER:
        _check_keys(raw, where, PUBLISHER_REQUIRED, PUBLISHER_ALLOWED)
    elif raw.get("mechanism") == MECHANISM_DATA:
        _check_keys(raw, where, DATA_REQUIRED, DATA_ALLOWED)
    else:
        _check_keys(raw, where, INJECTION_REQUIRED, INJECTION_REQUIRED + ("description",))   # mécanisme inconnu
    inj_id = _check_ident(raw["id"], f"{where}.id")
    catalog_id = raw["catalog_id"]
    if catalog_id not in CATALOG:
        raise ScenarioError(f"{where}.catalog_id {catalog_id!r} absent du catalogue de référence (D143)")
    family = catalog_id[0]
    if family not in FAMILY_MECHANISM:
        raise ScenarioError(f"{where}.catalog_id {catalog_id} : les cas extrêmes (E-xx) ne s'injectent pas par "
                            "scénario (D143)")
    mechanism = raw["mechanism"]
    if mechanism not in MECHANISMS:
        raise ScenarioError(f"{where}.mechanism doit valoir {' ou '.join(MECHANISMS)} (reçu : {mechanism!r})")
    if mechanism != FAMILY_MECHANISM[family]:
        raise ScenarioError(f"{where} : {catalog_id} relève du mécanisme {FAMILY_MECHANISM[family]!r}, et non "
                            f"{mechanism!r} (familles S, T, H : publisher ; Q, P : data)")
    target = raw["target"]
    if not isinstance(target, dict):
        raise ScenarioError(f"{where}.target doit être un objet")
    _check_keys(target, f"{where}.target", ("device_ids",),
                ("device_ids", "signals") if mechanism == MECHANISM_DATA else ("device_ids",))
    devices = target["device_ids"]
    if (not isinstance(devices, list) or not devices
            or not all(isinstance(d, str) and DEVICE_RE.match(d) for d in devices)):
        raise ScenarioError(f"{where}.target.device_ids doit être une liste non vide d'identifiants MON-nnn")
    if len(set(devices)) != len(devices):
        raise ScenarioError(f"{where}.target.device_ids contient des doublons")
    signals: tuple[str, ...] = ()
    if mechanism == MECHANISM_DATA:
        if "signals" not in target:
            raise ScenarioError(f"{where}.target.signals est obligatoire pour le mécanisme data")
        raw_signals = target["signals"]
        if (not isinstance(raw_signals, list) or not raw_signals or not all(s in SIGNALS for s in raw_signals)
                or len(set(raw_signals)) != len(raw_signals)):
            raise ScenarioError(f"{where}.target.signals doit être une liste non vide et sans doublon, parmi "
                                f"{', '.join(SIGNALS)}")
        signals = tuple(raw_signals)
    window = raw["window"]
    if not isinstance(window, dict):
        raise ScenarioError(f"{where}.window doit être un objet")
    _check_keys(window, f"{where}.window", ("start_tick", "duration_ticks"), ("start_tick", "duration_ticks"))
    start, duration = window["start_tick"], window["duration_ticks"]
    if not _is_int(start) or start < 0:
        raise ScenarioError(f"{where}.window.start_tick doit être un entier >= 0 (tick global)")
    if not _is_int(duration) or duration < 1:
        raise ScenarioError(f"{where}.window.duration_ticks doit être un entier >= 1")
    description = raw.get("description")
    if description is not None and not isinstance(description, str):
        raise ScenarioError(f"{where}.description doit être une chaîne")
    if mechanism == MECHANISM_PUBLISHER:
        action, selection, params, expected = _parse_action(raw, catalog_id, where)
        return InjectionSpec(inj_id, catalog_id, mechanism, tuple(devices), signals, start, duration, description,
                             action, selection, params, expected)
    action, params, expected = _parse_data_action(raw, catalog_id, where, duration)
    return InjectionSpec(inj_id, catalog_id, mechanism, tuple(devices), signals, start, duration, description,
                         action, None, params, expected)


def validate_injections(raw_injections) -> tuple[InjectionSpec, ...]:
    """Valide les entrées d'injection et les règles de composition (D166), sans rien appliquer.

    - identifiants uniques ;
    - une seule action technique par message : deux injections `publisher` qui partagent un appareil et des ticks
      sont refusées ;
    - deux injections `data` qui partagent un appareil, des ticks et un signal sont refusées ;
    - des injections simultanées sur des appareils ou des signaux différents sont permises, de même qu'une
      injection de données et une injection technique sur un même message.
    """
    if not isinstance(raw_injections, list):
        raise ScenarioError("injections doit être une liste")
    specs = tuple(_parse_injection(raw, i) for i, raw in enumerate(raw_injections))
    ids = [s.id for s in specs]
    duplicates = sorted({i for i in ids if ids.count(i) > 1})
    if duplicates:
        raise ScenarioError(f"identifiants d'injection en double : {', '.join(duplicates)}")
    for i, a in enumerate(specs):
        for b in specs[i + 1:]:
            if a.mechanism != b.mechanism:
                continue
            common_devices = sorted(set(a.device_ids) & set(b.device_ids))
            overlap_ticks = max(a.start_tick, b.start_tick) < min(a.end_tick, b.end_tick)
            if not common_devices or not overlap_ticks:
                continue
            if a.mechanism == MECHANISM_PUBLISHER:
                raise ScenarioError(f"injections {a.id!r} et {b.id!r} : une seule action technique par message ; "
                                    f"chevauchement sur {', '.join(common_devices)}, ticks "
                                    f"{max(a.start_tick, b.start_tick)} à {min(a.end_tick, b.end_tick) - 1} (D166)")
            common_signals = sorted(set(a.signals) & set(b.signals))
            if common_signals:
                raise ScenarioError(f"injections {a.id!r} et {b.id!r} : chevauchement sur {', '.join(common_devices)}, "
                                    f"signal(aux) {', '.join(common_signals)}, ticks {max(a.start_tick, b.start_tick)} "
                                    f"à {min(a.end_tick, b.end_tick) - 1} (D166)")
    return specs


def parse_scenario(data: bytes, file: str = "<scenario>") -> Scenario:
    """Définition de scénario depuis ses octets : JSON UTF-8 strict, format 1, graine explicite.

    J2.5.2-B (D167) : les injections techniques sont acceptées. J2.5.2-D (D174) : les injections de données du
    périmètre initial (Q-01, Q-03, Q-04) aussi.
    """
    if len(data) > MAX_DEFINITION_BYTES:
        raise ScenarioError(f"définition de scénario trop grande ({len(data)} octets ; au plus {MAX_DEFINITION_BYTES})")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ScenarioError(f"définition de scénario non UTF-8 ({exc.reason}, octet {exc.start})") from None
    try:
        raw = json.loads(text, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
    except ScenarioError:
        raise
    except ValueError as exc:
        raise ScenarioError(f"définition de scénario : JSON invalide ({exc})") from None
    if not isinstance(raw, dict):
        raise ScenarioError("la définition de scénario doit être un objet JSON")
    # Version de format d'abord : un format inconnu n'est pas interprété.
    if "scenario_format" not in raw:
        raise ScenarioError("scenario_format absent : la définition doit déclarer scenario_format = 1")
    fmt = raw["scenario_format"]
    if not _is_int(fmt) or fmt != SCENARIO_FORMAT:
        raise ScenarioError(f"scenario_format {fmt!r} inconnu : seul le format {SCENARIO_FORMAT} est pris en charge")
    _check_keys(raw, "scénario", TOP_LEVEL_REQUIRED, TOP_LEVEL_ALLOWED)
    scenario_id = _check_ident(raw["id"], "id")
    version = raw["version"]
    if not isinstance(version, str) or not VERSION_RE.match(version):
        raise ScenarioError(f"version doit suivre le format x.y.z (reçu : {version!r})")
    seed = raw["seed"]
    if not _is_int(seed) or not 0 <= seed <= SEED_MAX:
        raise ScenarioError(f"seed doit être un entier explicite de 0 à 2^53 - 1 (reçu : {seed!r})")
    description = raw.get("description")
    if description is not None and not isinstance(description, str):
        raise ScenarioError("description doit être une chaîne")
    injections = validate_injections(raw["injections"])
    return Scenario(scenario_id, version, seed, injections, hashlib.sha256(data).hexdigest(), file, description)


def load_scenario(path: Path) -> Scenario:
    """Charge une définition depuis un fichier (scénario de référence de scenarios/ ou fichier externe)."""
    path = Path(path)
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        raise ScenarioError(f"fichier de scénario introuvable : {path}") from None
    except OSError as exc:
        raise ScenarioError(f"fichier de scénario illisible : {path} ({exc})") from None
    return parse_scenario(data, path.name)


def check_run_compatibility(scenario: Scenario, *, mode: str, replay_device_ids, synthetic_device_ids,
                            end_tick: int | None = None) -> None:
    """Contrôles qui dépendent du run (D166, D167) : appareils ciblés présents ; données en Synthetic seulement
    (D144) ; fenêtre qui commence avant la fin prévue du run (end_tick, exclu ; None : pas de borne).

    En mode Hybrid, une injection de données ne peut cibler que des appareils Synthetic.
    """
    replay, synthetic = set(replay_device_ids), set(synthetic_device_ids)
    for spec in scenario.injections:
        if end_tick is not None and spec.start_tick >= end_tick:
            raise ScenarioError(f"injection {spec.id!r} : sa fenêtre commence au tick {spec.start_tick}, après la fin "
                                f"prévue du run (tick {end_tick - 1}) : elle ne s'appliquerait jamais")
        unknown = sorted(set(spec.device_ids) - replay - synthetic)
        if unknown:
            raise ScenarioError(f"injection {spec.id!r} : appareil(s) absent(s) du run : {', '.join(unknown)}")
        if spec.mechanism == MECHANISM_DATA:
            on_replay = sorted(set(spec.device_ids) & replay)
            if on_replay:
                raise ScenarioError(f"injection {spec.id!r} : les anomalies de données sont réservées au Synthetic "
                                    f"(D144) ; appareil(s) Replay ciblé(s) : {', '.join(on_replay)} (mode {mode})")


# -- Dérivation déterministe par message (D165) ----------------------------------------------------
def derivation_key(scenario_id: str, injection_id: str, seed: int, device_id: str, sequence: int) -> str:
    """Chaîne ASCII « smart-hospital-scenario/1/{scenario}/{injection}/{graine}/{appareil}/{sequence} ».

    run_id n'en fait pas partie : deux runs du même scénario, avec la même graine, dérivent les mêmes valeurs.
    """
    _check_ident(scenario_id, "scenario_id")
    _check_ident(injection_id, "injection_id")
    if not _is_int(seed) or not 0 <= seed <= SEED_MAX:
        raise ScenarioError(f"seed invalide pour la dérivation : {seed!r}")
    if not isinstance(device_id, str) or not DEVICE_RE.match(device_id):
        raise ScenarioError(f"device_id invalide pour la dérivation : {device_id!r}")
    if not _is_int(sequence) or sequence < 0:
        raise ScenarioError(f"sequence invalide pour la dérivation : {sequence!r}")
    return f"{DERIVATION_NAMESPACE}/{DERIVATION_SCHEME}/{scenario_id}/{injection_id}/{seed}/{device_id}/{sequence}"


def derive_u64(scenario_id: str, injection_id: str, seed: int, device_id: str, sequence: int) -> int:
    """8 premiers octets (entier non signé, gros-boutiste) du SHA-256 de derivation_key. Jamais hash()."""
    key = derivation_key(scenario_id, injection_id, seed, device_id, sequence)
    return int.from_bytes(hashlib.sha256(key.encode("ascii")).digest()[:8], "big")


def derive_unit(scenario_id: str, injection_id: str, seed: int, device_id: str, sequence: int) -> float:
    """Réel de [0, 1) tiré de derive_u64 (53 bits de poids fort) : indépendant de tout générateur partagé."""
    return (derive_u64(scenario_id, injection_id, seed, device_id, sequence) >> 11) / 2.0 ** 53


def selects(scenario: Scenario, spec: InjectionSpec, device_id: str, sequence: int, tick: int) -> bool:
    """Le message (appareil, séquence, tick) est-il visé par l'injection ? Décision indépendante par message (D165)."""
    if device_id not in spec.device_ids or not spec.start_tick <= tick < spec.end_tick:
        return False
    mode = spec.selection["mode"]
    if mode == SELECTION_ALL:
        return True
    if mode == SELECTION_EVERY:
        return (tick - spec.start_tick) % spec.selection["n"] == 0
    return derive_unit(scenario.id, spec.id, scenario.seed, device_id, sequence) < spec.selection["p"]


DERIVATION_DESCRIPTION = (f"sha256(\"{DERIVATION_NAMESPACE}/{DERIVATION_SCHEME}/{{scenario_id}}/{{injection_id}}/"
                          "{seed}/{device_id}/{sequence}\")[:8], entier non signé gros-boutiste ; réel de [0, 1) : "
                          "53 bits de poids fort / 2^53")


# -- Manifeste et vérité terrain -------------------------------------------------------------------
def ground_truth_path(runs_dir: Path, run_id: str) -> Path:
    return Path(runs_dir) / f"{run_id}.scenario.json"


def manifest_block(scenario: Scenario, run_id: str, counters: ScenarioCounters) -> dict:
    """Clé `scenario` du manifeste (D148, D164) : identification, reproductibilité, référence, compteurs."""
    return {"id": scenario.id, "version": scenario.version, "scenario_format": scenario.scenario_format,
            "file": scenario.file, "sha256": scenario.sha256, "seed": scenario.seed,
            "ground_truth": ground_truth_path(Path(), run_id).name, "counters": counters.to_dict()}


def ground_truth_document(scenario: Scenario, *, run_id: str, status: str, mode: str, speed: float,
                          topic_root: str, simulator_version: str, schema_version: str, started_at: str,
                          ended_at: str | None, run_status: str | None, counters: ScenarioCounters,
                          events: list | None = None, invariant: dict | None = None,
                          devices: dict | None = None) -> dict:
    """Vérité terrain d'un run (D144, D163, D169, D174), indépendante des messages : un événement par message visé.

    devices (D174, clé additive du format 1) : appareils Replay et Synthetic du run, pour distinguer les sources.
    """
    document = {
        "ground_truth_format": GROUND_TRUTH_FORMAT,
        "kind": "scenario_ground_truth",
        "status": status,
        "run_id": run_id,
        "manifest": f"{run_id}.json",
        "simulator_version": simulator_version,
        "schema_version": schema_version,
        "mode": mode,
        "speed": speed,
        "topic_root": topic_root,
        "started_at": started_at,
        "ended_at": ended_at,
        "run_status": run_status,
        "scenario": {"id": scenario.id, "version": scenario.version, "scenario_format": scenario.scenario_format,
                     "file": scenario.file, "sha256": scenario.sha256, "seed": scenario.seed,
                     "description": scenario.description},
        "derivation": {"scheme": DERIVATION_SCHEME, "namespace": DERIVATION_NAMESPACE,
                       "formula": DERIVATION_DESCRIPTION},
        "injections": [spec.to_dict() for spec in scenario.injections],
        "events": list(events or []),
        "counters": counters.to_dict(),
        "invariant": invariant,
    }
    if devices is not None:
        document["devices"] = {"replay": list(devices.get("replay", ())),
                               "synthetic": list(devices.get("synthetic", ()))}
    return document


def write_ground_truth(document: dict, path: Path) -> None:
    """Écriture atomique (fichier temporaire, puis remplacement), comme le manifeste.

    Seul le simulateur écrit ce fichier. Une fois son statut à « final », il n'est plus jamais modifié ; un
    évaluateur ne fait que le lire.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(document, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)
