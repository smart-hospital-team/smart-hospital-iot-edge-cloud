"""Couture de données du Scenario Engine : anomalies de données Synthetic (J2.5.2-D, D143, D144, D166, D174).

`DataInjector` n'est créé par `ReplayRunner` que si le scénario déclare au moins une injection `data`. Il est
appelé **entre `sample_at` et `build`**, pour les seuls flux Synthetic : il reçoit les mesures produites par le
générateur et rend une **copie** modifiée. Le générateur n'est jamais touché : il a déjà fait ses tirages du tick,
et les ticks suivants, comme les autres patients, sont identiques à ceux d'un run sans anomalie de données.
Les flux Replay ne passent jamais par ce module (D144) : les mesures BIDMC ne sont jamais modifiées.

Actions, sur les signaux visés (`target.signals`), à **chaque** tick de la fenêtre (A-07 : signal et intervalle) :
- `set_null` (Q-01, SC-D01) : valeur absente (`null`) ;
- `freeze` (Q-03, SC-D02) : plateau ; la valeur du premier tick de la fenêtre est répétée sur les suivants. Le
  premier message, inchangé, est consigné comme référence (`anchor`) ;
- `jump` (Q-04, SC-D03) : valeur + `delta`, bornée au domaine de sortie du générateur (au moins 0 ; SpO2 au plus
  100). Un résultat borné est consigné (`clamped`, `unclamped`).

Plusieurs injections de données peuvent viser un même message sur des signaux différents (D166) : elles
s'appliquent dans l'ordre de la définition, et chacune produit son événement. Un même signal ne peut être visé
qu'une fois par message (refusé au chargement, D166). Les octets sérialisés du message modifié sont ensuite
transmis au publieur, où une injection technique peut encore s'appliquer (ordre du cadrage J2.5.2, § 7).

Aucun tirage aléatoire : les messages visés sont déterminés par l'appareil et la fenêtre seulement. Les valeurs
injectées sont déterminées par les mesures du générateur (graine `--synthetic-seed`) et par les paramètres.
"""
from __future__ import annotations

import dataclasses

from simulator.contract import message_id
from simulator.scenario import (ACTION_FREEZE, ACTION_JUMP, ACTION_SET_NULL, MECHANISM_DATA, SIGNAL_DOMAIN, SIGNALS,
                                Scenario, ScenarioCounters)


def _vitals_dict(vitals) -> dict:
    return {signal: getattr(vitals, signal) for signal in SIGNALS}


def _clamp(signal: str, value: int) -> int:
    low, high = SIGNAL_DOMAIN[signal]
    value = max(low, value)
    return value if high is None else min(high, value)


class DataInjector:
    """Applique les injections de données d'un scénario et consigne leurs événements (D174)."""

    def __init__(self, scenario: Scenario, counters: ScenarioCounters, events: list):
        self.scenario = scenario
        self.counters = counters
        self.events = events                          # liste partagée avec ScenarioPublisher : un seul ordre
        self._by_device: dict[str, list] = {}
        for spec in scenario.injections:
            if spec.mechanism == MECHANISM_DATA:
                for device_id in spec.device_ids:
                    self._by_device.setdefault(device_id, []).append(spec)
        self._anchors: dict[tuple[str, str], dict] = {}   # (injection, appareil) -> valeurs du premier tick

    @property
    def device_ids(self) -> set[str]:
        return set(self._by_device)

    def apply(self, run_id: str, device_id: str, patient_id: str, topic: str, vitals, tick: int, sequence: int):
        """Mesures du message (appareil, tick) après les injections actives ; l'objet reçu n'est jamais modifié."""
        specs = [s for s in self._by_device.get(device_id, ()) if s.start_tick <= tick < s.end_tick]
        if not specs:
            return vitals
        original = _vitals_dict(vitals)
        current = dict(original)
        changed_message = False
        for spec in specs:
            injected, extra = {}, {}
            if spec.action == ACTION_SET_NULL:
                injected = {signal: None for signal in spec.signals}
            elif spec.action == ACTION_FREEZE:
                key = (spec.id, device_id)
                if tick == spec.start_tick or key not in self._anchors:
                    self._anchors[key] = {signal: original[signal] for signal in spec.signals}
                    extra["anchor"] = True
                injected = dict(self._anchors[key])
            elif spec.action == ACTION_JUMP:
                delta = spec.params["delta"]
                unclamped = {s: None if original[s] is None else original[s] + delta for s in spec.signals}
                injected = {s: None if v is None else _clamp(s, v) for s, v in unclamped.items()}
                clamped = [s for s in spec.signals if unclamped[s] != injected[s]]
                extra["clamped"] = clamped
                if clamped:
                    extra["unclamped"] = {s: unclamped[s] for s in clamped}
            else:  # pragma: no cover : actions contrôlées au chargement (D174)
                raise ValueError(f"action de données inconnue : {spec.action!r}")
            current.update(injected)
            changed = [s for s in spec.signals if injected[s] != original[s]]
            changed_message = changed_message or bool(changed)
            event = {"index": len(self.events), "injection_id": spec.id, "catalog_id": spec.catalog_id,
                     "mechanism": spec.mechanism, "action": spec.action, "params": dict(spec.params),
                     "device_id": device_id, "patient_id": patient_id, "source_kind": "synthetic", "topic": topic,
                     "tick": tick, "sequence": sequence, "message_id": message_id(run_id, device_id, sequence),
                     "signals": list(spec.signals), "original": dict(original), "injected": injected,
                     "changed_signals": changed, **extra, "expected": dict(spec.expected)}
            self.events.append(event)
        if changed_message:
            self.counters.data_injected += 1          # D164 : messages dont les mesures ont été modifiées
        return dataclasses.replace(vitals, **{s: current[s] for s in SIGNALS})

    def finalize_events(self) -> None:
        """Lie chaque événement de données aux injections techniques du même message (`combined_with`, D174).

        Le lien est seulement consigné : les effets combinés sont évalués sur les sorties réellement observées.
        """
        technical: dict[tuple[str, int], list[int]] = {}
        for e in self.events:
            if e["mechanism"] != MECHANISM_DATA:
                technical.setdefault((e["device_id"], e["sequence"]), []).append(e["index"])
        for e in self.events:
            if e["mechanism"] == MECHANISM_DATA:
                e["combined_with"] = technical.get((e["device_id"], e["sequence"]), [])
