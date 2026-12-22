"""Décorateur de Publisher du Scenario Engine : injections techniques (J2.5.2-B, D145, D167 à D169).

`ScenarioPublisher` enveloppe le publieur réel (JSONL ou MQTT). Il n'est créé par `ReplayRunner` que si un
scénario est actif : sans scénario, rien ne passe par ce module.

Il reçoit les octets **déjà sérialisés** de chaque message (D145) et les publie tels quels. S'il s'agit d'un
message visé par une injection, il applique l'action :
- `drop` : le message n'est pas transmis ;
- `duplicate` : l'original, puis `copies` copies aux octets identiques ;
- `delay` : le message est retenu, puis publié au début du tick `tick + ticks`, avant les messages de ce tick ;
- `reorder` : le message est retenu, puis publié juste après le `after`-ième message suivant du même appareil ;
- `alter` : une version altérée est publiée **à la place** de l'original ; les octets d'origine sont conservés
  dans la vérité terrain.

Les messages retenus ne sont **jamais** relâchés par `flush()`, que l'ordonnanceur appelle aussi aux points de
contrôle pour lire les compteurs. Ils le sont par `begin_tick()` (retards) et par `release_all()`, appelé juste
avant l'attente finale des accusés : aucune perte silencieuse en fin de run.

Les événements de vérité terrain sont produits dans l'ordre de traitement, qui est déterministe : un seul fil
publie, dans l'ordre des ticks et des flux. Aucun tirage aléatoire hors de la dérivation SHA-256 de D165.
"""
from __future__ import annotations

import base64
import hashlib
import json
import logging
from dataclasses import dataclass

from simulator.contract import serialize
from simulator.publisher import FlushResult
from simulator.scenario import (ACTION_ALTER, ACTION_DELAY, ACTION_DROP, ACTION_DUPLICATE, ACTION_REORDER,
                                EXTRA_FIELD, MALFORMED_VALUE, MECHANISM_PUBLISHER, MISMATCH_DEVICE_ID,
                                UNSUPPORTED_VERSION, Scenario, ScenarioCounters, selects)

log = logging.getLogger(__name__)

KIND_ORIGINAL, KIND_COPY, KIND_ALTERED, KIND_DELAYED, KIND_REORDERED = (
    "original", "copy", "altered", "delayed", "reordered")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def alter_payload(payload: bytes, params: dict) -> bytes:
    """Octets altérés, définis exactement par la variante (D168). Les octets d'origine ne sont jamais modifiés.

    - truncate : la première moitié des octets (`payload[:len // 2]`), donc un JSON incomplet ;
    - invalid_utf8 : l'octet 0xFF, puis les octets d'origine ;
    - les autres variantes décodent une **copie** du message, la modifient, puis la sérialisent comme le
      simulateur (`contract.serialize`) :
      - remove_field : suppression du champ racine `field` ;
      - add_field : ajout du champ racine `unexpected_field`, valant `true` ;
      - wrong_type : le champ `field` (par exemple `vitals.hr_bpm`) est remplacé par sa forme JSON en chaîne
        (66 devient "66", null devient "null") ;
      - malformed_field : `field` vaut "malformed" ;
      - device_mismatch (S-08, D170) : `device_id` vaut MON-000, et le topic reste celui de l'appareil d'origine ;
      - unsupported_version : `schema_version` vaut "1.0.0" ;
      - source_mismatch : un champ de l'autre source est ajouté à `source` (`generator` à une source Replay,
        `dataset` à une source Synthetic).
    """
    variant = params["variant"]
    if variant == "truncate":
        return bytes(payload[: len(payload) // 2])
    if variant == "invalid_utf8":
        return b"\xff" + bytes(payload)
    message = json.loads(payload)
    field = params.get("field")
    if variant == "remove_field":
        del message[field]
    elif variant == "add_field":
        message[EXTRA_FIELD] = True
    elif variant == "wrong_type":
        container, key = message, field
        if "." in field:
            parent, key = field.split(".", 1)
            container = message[parent]
        container[key] = json.dumps(container[key])
    elif variant == "malformed_field":
        message[field] = MALFORMED_VALUE
    elif variant == "device_mismatch":
        message["device_id"] = MISMATCH_DEVICE_ID
    elif variant == "unsupported_version":
        message["schema_version"] = UNSUPPORTED_VERSION
    elif variant == "source_mismatch":
        source = message["source"]
        if source.get("kind") == "replay":
            source["generator"] = "smart-hospital-synthetic"
        else:
            source["dataset"] = "BIDMC"
    else:  # pragma: no cover : variantes contrôlées au chargement (D167)
        raise ValueError(f"variante d'altération inconnue : {variant!r}")
    return serialize(message)


def _device_of(topic: str) -> str | None:
    parts = topic.split("/")          # {racine}/v2/devices/{device_id}/vitals
    return parts[3] if len(parts) == 5 else None


@dataclass
class _Held:
    event: dict
    topic: str
    payload: bytes
    qos: int
    retain: bool
    device_id: str
    sequence: int
    kind: str
    release_tick: int | None = None   # delay : publié au début de ce tick
    remaining: int | None = None      # reorder : messages suivants du même appareil avant publication


class ScenarioPublisher:
    """Décorateur du protocole Publisher : il transmet toutes les méthodes (D101) et applique les injections."""

    def __init__(self, inner, scenario: Scenario, counters: ScenarioCounters):
        self.inner = inner
        self.scenario = scenario
        self.counters = counters
        self.events: list[dict] = []
        self._held: list[_Held] = []
        self._order = 0                                    # rang de publication vers le publieur réel
        self._tick: int | None = None
        self._by_device: dict[str, list] = {}
        for spec in scenario.injections:
            if spec.mechanism == MECHANISM_PUBLISHER:
                for device_id in spec.device_ids:
                    self._by_device.setdefault(device_id, []).append(spec)
        # Plus haute séquence publiée, par appareil visé, parmi les messages que l'Edge devrait accepter
        # (originaux, copies, messages retenus puis relâchés ; pas les messages altérés).
        self._highest: dict[str, int] = {}

    # -- protocole Publisher ---------------------------------------------------------------------------
    def describe(self) -> dict:
        return self.inner.describe()

    def connect(self) -> None:
        self.inner.connect()

    def flush(self, timeout_s: float) -> FlushResult:
        """Délègue au publieur réel. Ne relâche AUCUN message retenu : voir release_all() (D168)."""
        return self.inner.flush(timeout_s)

    def connection_stats(self):
        return self.inner.connection_stats()

    def pending(self) -> int:
        """Messages publiés et non acquittés du publieur réel, et eux seuls (D101, D171).

        Les messages retenus (retard, désordre) ne sont pas encore publiés : ils ne sont pas comptés ici, pour que la
        protection --max-pending ne coupe pas un run valide. Leur nombre est donné par `held`, et ils restent bornés
        par la définition du scénario (run fini, D161).
        """
        return self.inner.pending()

    def is_connected(self) -> bool:
        return self.inner.is_connected()

    def close(self) -> None:
        self.inner.close()

    @property
    def held(self) -> int:
        return len(self._held)

    def publish(self, topic: str, payload: bytes, *, qos: int, retain: bool) -> None:
        payload = bytes(payload)
        device_id = _device_of(topic)
        specs = self._by_device.get(device_id)
        if not specs:
            self._emit(topic, payload, qos, retain)        # appareil non visé : publication directe, sans décodage
            return
        message = json.loads(payload)                      # appareil visé : décodage d'une copie (A-08)
        sequence, tick = message["sequence"], message["simulation"]["tick"]
        spec = next((s for s in specs if selects(self.scenario, s, device_id, sequence, tick)), None)
        held_now = None
        if spec is None:
            self._emit(topic, payload, qos, retain)
            self._mark(device_id, sequence)
        else:
            event = self._new_event(spec, topic, payload, message, device_id, sequence, tick)
            held_now = self._apply(spec, event, topic, payload, qos, retain, device_id, sequence, tick)
        self._count_device_message(device_id, held_now)

    # -- relâchement des messages retenus --------------------------------------------------------------
    def begin_tick(self, tick: int) -> None:
        """Début du tick `tick` (appelé par l'ordonnanceur, avant les messages du tick) : relâche les retards dus."""
        self._tick = tick
        for held in [h for h in self._held if h.release_tick is not None and h.release_tick <= tick]:
            self._release(held, {"reason": "tick", "tick": tick})

    def release_all(self) -> None:
        """Fin du run (avant l'attente des accusés) : relâche tous les messages retenus, dans leur ordre d'arrivée."""
        for held in list(self._held):
            self._release(held, {"reason": "end_of_run", "tick": self._tick})

    def finalize_events(self) -> None:
        """Complète les résultats attendus qui dépendent de la suite du run (perte, altération, non relâchés)."""
        for held in self._held:                             # seulement après un arrêt forcé
            held.event["unreleased"] = True
            held.event["expected"]["edge_status"] = "not_received"
        for event in self.events:
            if event["action"] in (ACTION_DROP, ACTION_ALTER) or event.get("unreleased"):
                later = self._highest.get(event["device_id"], -1) > event["sequence"]
                event["expected"]["next_message_of_device"] = "sequence_gap" if later else "not_detectable"

    # -- interne -----------------------------------------------------------------------------------------
    def _emit(self, topic, payload, qos, retain, *, event=None, kind=None, release=None, keep_bytes=False):
        self.inner.publish(topic, payload, qos=qos, retain=retain)
        if event is not None:
            entry = {"kind": kind, "order": self._order, "sha256": _sha256(payload), "size": len(payload)}
            if keep_bytes:
                entry["payload_b64"] = base64.b64encode(payload).decode("ascii")
            if release is not None:
                entry["release"] = release
            event["published"].append(entry)
        self._order += 1

    def _mark(self, device_id: str, sequence: int) -> None:
        self._highest[device_id] = max(self._highest.get(device_id, -1), sequence)

    def _new_event(self, spec, topic, payload, message, device_id, sequence, tick) -> dict:
        event = {"index": len(self.events), "injection_id": spec.id, "catalog_id": spec.catalog_id,
                 "mechanism": spec.mechanism, "action": spec.action, "params": dict(spec.params),
                 "device_id": device_id, "topic": topic, "tick": tick, "sequence": sequence,
                 "message_id": message.get("message_id"),
                 "original": {"sha256": _sha256(payload), "size": len(payload),
                              "payload_b64": base64.b64encode(payload).decode("ascii")},
                 "published": [], "expected": dict(spec.expected)}
        self.events.append(event)
        log.debug("scénario %s, injection %s : %s sur %s, séquence %d, tick %d", self.scenario.id, spec.id,
                  spec.action, device_id, sequence, tick)
        return event

    def _apply(self, spec, event, topic, payload, qos, retain, device_id, sequence, tick):
        action, params = spec.action, spec.params
        if action == ACTION_DROP:
            self.counters.dropped += 1
            return None
        if action == ACTION_DUPLICATE:
            self._emit(topic, payload, qos, retain, event=event, kind=KIND_ORIGINAL)
            for _ in range(params["copies"]):
                self._emit(topic, payload, qos, retain, event=event, kind=KIND_COPY)
            self.counters.duplicated += params["copies"]             # copies supplémentaires (D147)
            self._mark(device_id, sequence)
            return None
        if action == ACTION_ALTER:
            altered = alter_payload(payload, params)
            event["altered"] = {"variant": params["variant"], "field": params.get("field")}
            self._emit(topic, altered, qos, retain, event=event, kind=KIND_ALTERED, keep_bytes=True)
            self.counters.altered += 1
            return None
        if action == ACTION_DELAY:
            held = _Held(event, topic, payload, qos, retain, device_id, sequence, KIND_DELAYED,
                         release_tick=tick + params["ticks"])
            event["held_until_tick"] = held.release_tick
            self.counters.delayed += 1
        else:  # ACTION_REORDER
            held = _Held(event, topic, payload, qos, retain, device_id, sequence, KIND_REORDERED,
                         remaining=params["after"])
            event["held_for_device_messages"] = params["after"]
            self.counters.reordered += 1
        self._held.append(held)
        return held

    def _count_device_message(self, device_id: str, held_now: _Held | None) -> None:
        """Un message de plus de l'appareil a été traité : relâche les désordres arrivés à échéance (FIFO)."""
        due = []
        for held in self._held:
            if held.device_id != device_id or held.remaining is None or held is held_now:
                continue
            held.remaining -= 1
            if held.remaining == 0:
                due.append(held)
        for held in due:
            self._release(held, {"reason": "device_messages", "tick": self._tick})

    def _release(self, held: _Held, release: dict) -> None:
        # D171 : publication d'abord, retrait ensuite. Si la publication est interrompue (second signal pendant
        # release_all), le message reste retenu, puis est consigné comme non relâché : rien ne disparaît.
        overtaken = self._highest.get(held.device_id, -1) > held.sequence
        self._emit(held.topic, held.payload, held.qos, held.retain, event=held.event, kind=held.kind, release=release)
        held.event["expected"]["edge_events"] = ["out_of_order", "recovered_gap"] if overtaken else []
        self._held.remove(held)
        self._mark(held.device_id, held.sequence)
