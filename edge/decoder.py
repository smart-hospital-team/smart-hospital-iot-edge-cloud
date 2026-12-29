"""Décodage de la charge utile MQTT (étape E1) : octets UTF-8 → objet JSON, sans aucune correction."""
from __future__ import annotations

import json

from edge.models import EdgeRejection, Reason, Rejection, Stage


def _reject_constant(name: str):
    # NaN, Infinity et -Infinity ne sont pas des littéraux JSON (RFC 8259), même si le module json les accepte.
    raise ValueError(f"littéral non JSON : {name}")


class _DuplicateKey(ValueError):
    def __init__(self, key: str):
        super().__init__(key)
        self.key = key


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    # Appelé pour chaque objet JSON, à tout niveau d'imbrication : json.loads garderait sinon en silence la
    # dernière occurrence d'une clé répétée (RFC 8259, § 4). Même valeur ou non, la clé répétée est rejetée (D152).
    obj: dict = {}
    for key, value in pairs:
        if key in obj:
            raise _DuplicateKey(key)
        obj[key] = value
    return obj


def decode_payload(payload: bytes | bytearray | memoryview | str) -> dict:
    """Rend l'objet JSON décodé, ou lève EdgeRejection (étape DECODING).

    - octets non UTF-8 (décodage strict, sans remplacement) : invalid_encoding ;
    - charge vide, syntaxe invalide, NaN, Infinity, imbrication excessive : invalid_json ;
    - clé répétée dans un même objet, à la racine ou imbriqué : duplicate_json_key (D152) ;
    - racine qui n'est pas un objet : not_a_json_object.
    Aucune normalisation : la chaîne décodée n'est ni coupée, ni modifiée.
    """
    if isinstance(payload, (bytes, bytearray, memoryview)):
        try:
            text = bytes(payload).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise EdgeRejection(Rejection(Reason.INVALID_ENCODING, Stage.DECODING,
                                          f"charge utile non UTF-8 : {exc.reason} (octet {exc.start})")) from exc
    elif isinstance(payload, str):
        text = payload
    else:
        raise TypeError(f"charge utile de type inattendu : {type(payload).__name__}")
    if not text.strip():
        raise EdgeRejection(Rejection(Reason.INVALID_JSON, Stage.DECODING, "charge utile vide"))
    try:
        obj = json.loads(text, parse_constant=_reject_constant, object_pairs_hook=_unique_object)
    except _DuplicateKey as exc:
        raise EdgeRejection(Rejection(Reason.DUPLICATE_JSON_KEY, Stage.DECODING,
                                      f"clé JSON répétée dans un même objet : {exc.key!r}")) from exc
    except (ValueError, RecursionError) as exc:   # json.JSONDecodeError est une sous-classe de ValueError
        raise EdgeRejection(Rejection(Reason.INVALID_JSON, Stage.DECODING, f"JSON invalide : {exc}")) from exc
    if not isinstance(obj, dict):
        raise EdgeRejection(Rejection(Reason.NOT_A_JSON_OBJECT, Stage.DECODING,
                                      f"la racine JSON doit être un objet, pas {type(obj).__name__}"))
    return obj
