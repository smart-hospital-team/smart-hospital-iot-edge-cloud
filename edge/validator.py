"""Validation du contrat 2.0.0 (étape E2, D93, D150).

1. Version : schema_version doit valoir exactement "2.0.0" (D93), contrôlée avant le schéma pour un motif clair.
2. Schéma : Draft202012Validator sur le fichier partagé schemas/vital_signs_v2.schema.json, avec FormatChecker,
   construit UNE fois (D150).
3. Motifs stricts : la bibliothèque jsonschema applique les motifs avec le moteur Python « re », où « $ »
   accepte aussi un saut de ligne final ; le schéma suppose la sémantique ECMA-262, où « $ » ne correspond qu'à
   la fin de la chaîne (contrat 2.0.0, § 11.2). Les champs soumis à un « pattern » sont donc revérifiés avec
   l'ancre finale « \\Z ». Les champs contrôlés sont déduits du schéma lui-même (STRICT_PATTERN_FIELDS) : aucun
   autre champ n'est concerné, et aucune valeur n'est modifiée.
4. Dates calendaires (D152) : jsonschema 4.26.0 ne contrôle « date-time » que si le paquet facultatif
   rfc3339-validator est installé. Le FormatChecker est donc limité explicitement à « uuid », et chaque champ
   « format: date-time » du schéma (DATE_TIME_FIELDS) est analysé par datetime.fromisoformat, après le motif
   strict qui en fixe la forme lexicale. Une date impossible (mois 13, 30 février, heure 24) est rejetée.
Aucune règle physiologique (D149) : les mesures ne sont contrôlées que par le schéma (entier ou null).
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import best_match

from edge.config import SCHEMA_PATH, SUPPORTED_SCHEMA_VERSION
from edge.models import EdgeRejection, Reason, Rejection, Stage


@dataclass(frozen=True)
class StrictPattern:
    """Champ soumis à un motif : chemin JSON, motif du schéma, et son équivalent ECMA-262 en Python."""

    path: tuple[str, ...]
    pattern: str
    regex: re.Pattern

    @property
    def dotted(self) -> str:
        return ".".join(self.path)


def ecma_regex(pattern: str) -> re.Pattern:
    """Motif du schéma compilé avec la sémantique ECMA-262 de fin de chaîne : « $ » final devient « \\Z »."""
    if pattern.endswith("$") and not pattern.endswith("\\$"):
        pattern = pattern[:-1] + r"\Z"
    return re.compile(pattern)


# Seul format confié à jsonschema (D152) : la liste est explicite, pour ne pas dépendre des paquets installés.
JSONSCHEMA_FORMATS = ("uuid",)
DATE_TIME_FORMAT = "date-time"


def collect_keyword(schema: dict, keyword: str) -> dict[tuple[str, ...], str]:
    """Parcourt le schéma (properties, $ref vers $defs, oneOf, anyOf, allOf) : {chemin: valeur du mot-clé}."""
    defs = schema.get("$defs", {})
    found: dict[tuple[str, ...], str] = {}

    def resolve(node: dict) -> dict:
        ref = node.get("$ref")
        if ref is None:
            return node
        if not ref.startswith("#/$defs/"):
            raise ValueError(f"référence de schéma non prise en charge : {ref}")
        return resolve(defs[ref.removeprefix("#/$defs/")])

    def walk(node: dict, path: tuple[str, ...]) -> None:
        node = resolve(node)
        if keyword in node:
            if found.get(path, node[keyword]) != node[keyword]:
                raise ValueError(f"valeurs de {keyword!r} différentes pour le même champ : {'.'.join(path)}")
            found[path] = node[keyword]
        for key in ("oneOf", "anyOf", "allOf"):
            for variant in node.get(key, ()):
                walk(variant, path)
        for name, child in node.get("properties", {}).items():
            walk(child, path + (name,))

    walk(schema, ())
    return found


def collect_strict_patterns(schema: dict) -> tuple[StrictPattern, ...]:
    """Chaque chaîne à motif du schéma, avec son motif ECMA-262 compilé."""
    return tuple(StrictPattern(p, pat, ecma_regex(pat)) for p, pat in collect_keyword(schema, "pattern").items())


def collect_date_time_fields(schema: dict) -> tuple[tuple[str, ...], ...]:
    """Chemins des champs « format: date-time » du schéma (event_time, sent_time en 2.0.0)."""
    return tuple(p for p, fmt in collect_keyword(schema, "format").items() if fmt == DATE_TIME_FORMAT)


def parse_contract_time(value: str) -> datetime:
    """Instant UTC d'un horodatage du contrat (forme AAAA-MM-JJThh:mm:ss.sssZ, déjà contrôlée par le motif).

    Lève ValueError si la date ou l'heure n'existe pas (mois 13, 30 février, heure 24, seconde 60, année 0).
    """
    if not value.endswith("Z"):
        raise ValueError(f"horodatage sans « Z » final : {value!r}")
    return datetime.fromisoformat(value[:-1]).replace(tzinfo=timezone.utc)


def _value_at(message: dict, path: tuple[str, ...]):
    value = message
    for key in path:
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    return value


class ContractValidator:
    """Validateur du contrat 2.0.0, construit une fois et réutilisé pour chaque message (D150)."""

    def __init__(self, schema_path: Path = SCHEMA_PATH):
        self.schema_path = schema_path
        self.schema = json.loads(schema_path.read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(self.schema)
        self._validator = Draft202012Validator(self.schema, format_checker=FormatChecker(formats=JSONSCHEMA_FORMATS))
        self.strict_patterns = collect_strict_patterns(self.schema)
        self.date_time_fields = collect_date_time_fields(self.schema)

    def validate(self, message: dict) -> None:
        """Ne rend rien si le message est conforme ; lève EdgeRejection (étape CONTRACT) sinon."""
        if "schema_version" not in message:
            raise EdgeRejection(Rejection(Reason.UNSUPPORTED_SCHEMA_VERSION, Stage.CONTRACT,
                                          "schema_version absente", "schema_version"))
        version = message["schema_version"]
        if version != SUPPORTED_SCHEMA_VERSION:
            raise EdgeRejection(Rejection(Reason.UNSUPPORTED_SCHEMA_VERSION, Stage.CONTRACT,
                                          f"schema_version {version!r} non prise en charge : seule "
                                          f"{SUPPORTED_SCHEMA_VERSION!r} est acceptée (D93)", "schema_version"))
        errors = list(self._validator.iter_errors(message))
        if errors:
            error = best_match(errors)
            path = "/".join(str(p) for p in error.absolute_path)
            extra = f" ({len(errors)} erreurs au total)" if len(errors) > 1 else ""
            raise EdgeRejection(Rejection(Reason.SCHEMA_VALIDATION_FAILED, Stage.CONTRACT,
                                          f"{error.message}{extra}", path or None))
        for strict in self.strict_patterns:
            value = _value_at(message, strict.path)
            if isinstance(value, str) and not strict.regex.search(value):
                raise EdgeRejection(Rejection(
                    Reason.STRICT_PATTERN_VALIDATION_FAILED, Stage.CONTRACT,
                    f"{strict.dotted} = {value!r} ne satisfait pas le motif {strict.pattern} selon ECMA-262 "
                    f"(fin de chaîne stricte)", "/".join(strict.path)))
        for path in self.date_time_fields:
            value = _value_at(message, path)
            if isinstance(value, str):
                try:
                    parse_contract_time(value)
                except ValueError as exc:
                    raise EdgeRejection(Rejection(
                        Reason.INVALID_DATE_TIME, Stage.CONTRACT,
                        f"{'.'.join(path)} = {value!r} n'est pas une date et une heure réelles : {exc}",
                        "/".join(path))) from exc
