"""Confrontation de la vérité terrain aux sorties de l'Edge (J2.5.2-C, D173).

Principes :
- La vérité terrain est la seule source des résultats attendus : `expected` de chaque événement (D169), complété
  par les octets publiés (`published`). L'évaluateur ne recalcule pas ce que le simulateur aurait dû faire.
- Chaque attendu est vérifié dans les sorties **réellement observées** de l'Edge, sans supposer que les effets des
  injections sont indépendants : un trou est cherché par **inclusion** de la séquence dans un trou observé (une
  perte suivie d'une altération donne un seul trou de deux séquences), un dépassement par le trou réellement
  ouvert avant le message retenu, etc. À l'inverse, toute détection de l'Edge pour ce run doit être expliquée par
  au moins un événement : sinon, elle est signalée (aucun faux positif admis).
- Trois verdicts par contrôle et par événement :
  - `observed` : les sorties de l'Edge montrent exactement le résultat attendu ;
  - `not_observed` : elles le contredisent ou ne le montrent pas ;
  - `not_detectable` : le résultat ne peut pas apparaître à l'Edge, par construction (perte ou altération du
    dernier message d'un appareil ; retard qui ne change pas l'ordre de l'appareil, sans seuil de latence, D158).
  Chaque verdict porte une justification et, s'il y en a, les lignes des sorties qui le fondent.
- Les contrôles d'un événement sont de deux natures : `detection` (ce que l'Edge signale) et `consistency` (ce qui
  doit être vrai des sorties, par exemple l'absence de l'original perdu). Verdict de l'événement : `not_observed`
  si un contrôle l'est ; sinon `observed` si une détection est observée ; sinon `not_detectable`.
- La latence est mesurée et rapportée, jamais jugée : aucun seuil n'est fixé (D158). Hors ligne (rejeu JSONL),
  elle n'a pas de sens et n'est pas rapportée.
- J2.5.2-D (D175) : un événement de **données** (mécanisme `data`, D174) n'est jamais une détection de l'Edge, qui
  n'applique aucune règle sur les valeurs (D149). Son contrôle de cohérence vérifie que le message est accepté une
  fois et que ses mesures reçues sont exactement les valeurs injectées (et, pour les signaux non visés, les valeurs
  d'origine). Son verdict est donc `not_detectable`, ou `not_observed` si le flux contredit la vérité terrain. Le
  bloc `layers` distingue : `injected` ; `in_stream` (`observed`, `not_observed`, ou `not_observable` si une
  injection technique du même message, perte ou altération, empêche d'observer les valeurs) ; `edge`
  (`not_detectable`) ; `silver` (`to_qualify`).
"""
from __future__ import annotations

from collections import Counter, defaultdict

from evaluator.inputs import EdgeRecord, Inputs

OBSERVED, NOT_OBSERVED, NOT_DETECTABLE = "observed", "not_observed", "not_detectable"
NOT_OBSERVABLE = "not_observable"                     # D175 : couche in_stream d'un événement de données
DETECTION, CONSISTENCY = "detection", "consistency"
SIGNALS = ("hr", "pulse", "resp", "spo2")
CONTRACT_FIELD = {"hr": "hr_bpm", "pulse": "pulse_bpm", "resp": "resp_rpm", "spo2": "spo2_pct"}   # contrat 2.0.0
ORDER_EVENTS = ("out_of_order", "recovered_gap")
MAX_LISTED = 20


def _check(name, kind, expected, verdict, justification, evidence=(), observed=None) -> dict:
    check = {"check": name, "kind": kind, "expected": expected, "verdict": verdict, "justification": justification,
             "evidence": [r.evidence() for r in evidence][:MAX_LISTED]}
    if observed is not None:
        check["observed"] = observed
    return check


def _event_verdict(checks: list[dict]) -> str:
    if any(c["verdict"] == NOT_OBSERVED for c in checks):
        return NOT_OBSERVED
    if any(c["kind"] == DETECTION and c["verdict"] == OBSERVED for c in checks):
        return OBSERVED
    return NOT_DETECTABLE


def _contains(gap: dict | None, sequence: int) -> bool:
    return bool(gap) and gap.get("first") is not None and gap["first"] <= sequence <= gap["last"]


class Index:
    """Index des sorties de l'Edge pour un run du simulateur."""

    def __init__(self, records: list[EdgeRecord], run_id: str):
        self.run_id = run_id
        self.by_sha: dict[str, list[EdgeRecord]] = defaultdict(list)
        self.accepted: dict[str, list[EdgeRecord]] = defaultdict(list)     # par appareil, dans l'ordre de réception
        self.run_records: list[EdgeRecord] = []                            # acceptés et doublons du run
        self.rejected: list[EdgeRecord] = []
        self.other_runs = Counter()
        for r in records:
            self.by_sha[r.sha256].append(r)
            if r.status == "rejected":
                self.rejected.append(r)
            elif r.run_id == run_id:
                self.run_records.append(r)
                if r.status == "accepted":
                    self.accepted[r.device_id].append(r)
            else:
                self.other_runs[r.run_id] += 1

    def of_run(self, sha: str) -> list[EdgeRecord]:
        """Réceptions d'une charge utile attribuées au run : par run_id, ou rejetées (la charge seule les relie)."""
        return [r for r in self.by_sha.get(sha, ()) if r.status == "rejected" or r.run_id == self.run_id]

    def gap_records(self, device_id: str, sequence: int) -> list[EdgeRecord]:
        return [r for r in self.accepted.get(device_id, ()) if _contains(r.gap, sequence)]


# -- contrôles par action ---------------------------------------------------------------------------------
def _gap_check(index: Index, event: dict) -> dict:
    """Trou attendu au message suivant de l'appareil (perte, altération, message non relâché)."""
    expected = event["expected"].get("next_message_of_device")
    device, sequence = event["device_id"], event["sequence"]
    found = index.gap_records(device, sequence)
    if expected == "sequence_gap":
        if found:
            return _check("sequence_gap_at_next_message", DETECTION, expected, OBSERVED,
                          f"séquence {sequence} comprise dans le trou ouvert par la réception suivante de {device}",
                          found[:1])
        return _check("sequence_gap_at_next_message", DETECTION, expected, NOT_OBSERVED,
                      f"aucun message accepté de {device} n'ouvre de trou comprenant la séquence {sequence}")
    if expected == "not_detectable":
        if found:
            return _check("sequence_gap_at_next_message", DETECTION, expected, NOT_OBSERVED,
                          f"trou comprenant la séquence {sequence} observé, alors qu'aucun message ultérieur de "
                          f"{device} n'a été publié selon la vérité terrain", found[:1])
        return _check("sequence_gap_at_next_message", DETECTION, expected, NOT_DETECTABLE,
                      f"aucun message de {device} n'a été publié après la séquence {sequence} : une perte finale "
                      "n'est pas détectable sans le manifeste (contrat 2.0.0, § 12.3 ; D153)")
    return _check("sequence_gap_at_next_message", DETECTION, expected, NOT_OBSERVED,
                  "résultat attendu `next_message_of_device` absent ou inconnu dans la vérité terrain")


def _original_absent(index: Index, event: dict) -> dict:
    found = index.of_run(event["original"]["sha256"])
    if found:
        return _check("original_not_received", CONSISTENCY, "not_received", NOT_OBSERVED,
                      "les octets d'origine, qui n'ont pas été publiés, ont été reçus", found)
    return _check("original_not_received", CONSISTENCY, "not_received", OBSERVED,
                  "aucune réception des octets d'origine")


def _eval_drop(index: Index, event: dict) -> list[dict]:
    return [_original_absent(index, event), _gap_check(index, event)]


def _eval_duplicate(index: Index, event: dict) -> list[dict]:
    copies = sum(1 for p in event["published"] if p["kind"] == "copy")
    found = [r for r in index.of_run(event["original"]["sha256"]) if not r.mqtt_dup]
    accepted = [r for r in found if r.status == "accepted"]
    duplicates = [r for r in found if r.status == "duplicate"]
    others = [r for r in found if r.status not in ("accepted", "duplicate")]
    checks = [_check("original_accepted_once", CONSISTENCY, {"accepted": 1},
                     OBSERVED if len(accepted) == 1 and not others else NOT_OBSERVED,
                     f"{len(accepted)} réception(s) acceptée(s) de l'original, {len(others)} autre(s)",
                     accepted + others, observed={"accepted": len(accepted), "other": len(others)})]
    checks_by = Counter(r.duplicate_check for r in duplicates)
    expected = {"duplicate": copies, "status": event["expected"].get("copies_status")}
    checks.append(_check("copies_reported_as_duplicates", DETECTION, expected,
                         OBSERVED if len(duplicates) == copies else NOT_OBSERVED,
                         f"{len(duplicates)} copie(s) classée(s) « duplicate » pour {copies} publiée(s) ; contrôle "
                         f"des doublons : {dict(checks_by)}", duplicates,
                         observed={"duplicate": len(duplicates), "duplicate_check": dict(checks_by)}))
    return checks


def _eval_alter(index: Index, event: dict) -> list[dict]:
    altered = event["published"][0] if event["published"] else None
    reason = event["expected"].get("edge_reason")
    checks = []
    found = index.of_run(altered["sha256"]) if altered else []
    rejected = [r for r in found if r.status == "rejected"]
    if len(found) == 1 and rejected and rejected[0].reason == reason and rejected[0].topic == event["topic"]:
        checks.append(_check("rejected_with_reason", DETECTION, {"status": "rejected", "reason": reason}, OBSERVED,
                             f"message altéré ({event['altered']['variant']}) rejeté, motif {reason}, sur le topic "
                             "d'origine", rejected))
    else:
        detail = (f"{len(found)} réception(s) des octets altérés ; motifs : "
                  f"{[r.reason or r.status for r in found]} ; attendu : un rejet {reason}")
        checks.append(_check("rejected_with_reason", DETECTION, {"status": "rejected", "reason": reason},
                             NOT_OBSERVED, detail, found))
    checks.append(_original_absent(index, event))
    checks.append(_gap_check(index, event))
    return checks


def _eval_held(index: Index, event: dict, input_type: str, speed: float) -> tuple[list[dict], dict | None]:
    """Retard ou désordre : le message est publié une fois, plus tard ; effets d'ordre selon la vérité terrain."""
    if event.get("unreleased"):          # arrêt forcé pendant release_all : jamais publié
        return _eval_drop(index, event), None
    released = event["published"][0] if event["published"] else None
    found = [r for r in index.of_run(released["sha256"]) if not r.mqtt_dup] if released else []
    accepted = [r for r in found if r.status == "accepted"]
    checks = [_check("accepted_once", CONSISTENCY, {"accepted": 1},
                     OBSERVED if len(found) == 1 and len(accepted) == 1 else NOT_OBSERVED,
                     f"{len(accepted)} réception(s) acceptée(s), {len(found) - len(accepted)} autre(s)", found)]
    expected_events = event["expected"].get("edge_events")
    measure = None
    if len(accepted) == 1:
        rec = accepted[0]
        if input_type == "mqtt" and rec.latency_ms is not None:
            measure = {"index": event["index"], "action": event["action"], "device_id": event["device_id"],
                       "sequence": event["sequence"], "latency_ms": rec.latency_ms}
            if event["action"] == "delay" and speed:
                measure["nominal_hold_ms"] = round((event["held_until_tick"] - event["tick"]) / speed * 1000, 3)
        if expected_events is None:
            checks.append(_check("edge_events_on_released_message", DETECTION, None, NOT_OBSERVED,
                                 "résultat attendu `edge_events` absent de la vérité terrain", [rec]))
        elif expected_events:
            ok = set(expected_events) <= set(rec.events)
            checks.append(_check("edge_events_on_released_message", DETECTION, expected_events,
                                 OBSERVED if ok else NOT_OBSERVED,
                                 f"événements observés {list(rec.events)} ; attendus {expected_events}", [rec]))
            gaps = [r for r in index.gap_records(event["device_id"], event["sequence"])
                    if r.reception_seq < rec.reception_seq]
            checks.append(_check("overtaking_gap", DETECTION, "sequence_gap",
                                 OBSERVED if gaps else NOT_OBSERVED,
                                 "trou ouvert par un message ultérieur reçu avant le message retenu" if gaps else
                                 "aucun trou comprenant la séquence n'a été ouvert avant la réception du message "
                                 "retenu", gaps[:1]))
        else:
            ok = not set(ORDER_EVENTS) & set(rec.events)
            justification = ("message relâché sans dépassement : l'ordre de l'appareil est inchangé ; l'Edge 0.3.0 "
                             "ne signale le retard que par la latence, sans seuil (D158)")
            checks.append(_check("accepted_without_order_event", CONSISTENCY, [], OBSERVED if ok else NOT_OBSERVED,
                                 justification if ok else f"événements d'ordre inattendus : {list(rec.events)}",
                                 [rec]))
    return checks, measure


def _eval_data(index: Index, event: dict, events: list, message_signals: set) -> tuple[list[dict], dict]:
    """Événement de données (D174, D175) : valeurs observées dans le flux ; jamais détecté par l'Edge (D149)."""
    device, sequence = event["device_id"], event["sequence"]
    combined = [events[i] for i in event.get("combined_with") or () if 0 <= i < len(events)]
    blocking = [t for t in combined if t.get("action") in ("drop", "alter") or t.get("unreleased")]
    accepted = [r for r in index.accepted.get(device, ()) if r.sequence == sequence]
    injected = event.get("injected") or {}
    expected = {s: injected.get(s) for s in event.get("signals") or ()}
    if blocking:
        t = blocking[0]
        cause = "perdu" if t.get("action") == "drop" or t.get("unreleased") else "altéré"
        if accepted:
            check = _check("injected_values_received", CONSISTENCY, expected, NOT_OBSERVED,
                           f"message accepté alors que l'injection technique n° {t['index']} ({t['action']}) "
                           "l'empêche", accepted)
            in_stream = NOT_OBSERVED
        else:
            check = _check("injected_values_received", CONSISTENCY, expected, NOT_DETECTABLE,
                           f"message {cause} par l'injection technique n° {t['index']} ({t['action']}) : les valeurs "
                           "injectées ne peuvent pas être observées dans le flux (effet combiné, D166)")
            in_stream = NOT_OBSERVABLE
    elif len(accepted) != 1:
        check = _check("injected_values_received", CONSISTENCY, expected, NOT_OBSERVED,
                       f"{len(accepted)} réception(s) acceptée(s) du message ; attendu : une", accepted)
        in_stream = NOT_OBSERVED
    else:
        rec = accepted[0]
        vitals = rec.vitals
        if vitals is None:
            check = _check("injected_values_received", CONSISTENCY, expected, NOT_OBSERVED,
                           "mesures illisibles dans la charge utile acceptée", accepted)
            in_stream = NOT_OBSERVED
        else:
            received = {s: vitals.get(CONTRACT_FIELD[s]) for s in SIGNALS}
            original = event.get("original") or {}
            mismatched = sorted(s for s in expected if received[s] != expected[s])
            leaked = sorted(s for s in SIGNALS if s not in message_signals and received[s] != original.get(s))
            observed = {"received": {s: received[s] for s in expected}}
            if mismatched or leaked:
                check = _check("injected_values_received", CONSISTENCY, expected, NOT_OBSERVED,
                               f"valeurs reçues différentes des valeurs injectées : {mismatched or 'aucune'} ; "
                               f"signaux non visés différents des valeurs d'origine : {leaked or 'aucun'}",
                               accepted, observed=dict(observed, leaked={s: received[s] for s in leaked}))
                in_stream = NOT_OBSERVED
            else:
                check = _check("injected_values_received", CONSISTENCY, expected, OBSERVED,
                               "message accepté une fois ; mesures reçues égales aux valeurs injectées, signaux non "
                               "visés égaux aux valeurs d'origine", accepted, observed=observed)
                in_stream = OBSERVED
    edge = _check("edge_detection", DETECTION, event.get("expected", {}).get("edge_detection", "none"),
                  NOT_DETECTABLE, "D149 : l'Edge n'applique aucune règle sur les valeurs ; une anomalie de données "
                                  "conforme au contrat est acceptée sans détection. Qualification en Silver")
    layers = {"injected": True, "in_stream": in_stream, "edge": NOT_DETECTABLE, "silver": "to_qualify"}
    return [check, edge], layers


# -- contrôles du run ------------------------------------------------------------------------------------
def _run_checks(inputs: Inputs, index: Index, events: list[dict]) -> tuple[list[dict], dict]:
    m = inputs.manifest or {}
    stats = m.get("stats") or {}
    constructed = stats.get("messages_published_per_device") or {}
    by_device = defaultdict(lambda: defaultdict(set))
    for e in events:
        by_device[e["device_id"]][e["action"] if not e.get("unreleased") else "unreleased"].add(e["sequence"])
    checks = []

    # 1. Couverture : chaque séquence publiée et non altérée est acceptée une fois, et rien d'autre.
    problems = {}
    for device, count in sorted(constructed.items()):
        lost = by_device[device]["drop"] | by_device[device]["alter"] | by_device[device]["unreleased"]
        expected = set(range(count)) - lost
        observed = [r.sequence for r in index.accepted.get(device, ())]
        missing = sorted(expected - set(observed))
        unexpected = sorted(set(observed) - expected)
        repeated = sorted(s for s, n in Counter(observed).items() if n > 1)
        if missing or unexpected or repeated:
            problems[device] = {"missing": missing[:MAX_LISTED], "missing_count": len(missing),
                                "unexpected": unexpected[:MAX_LISTED], "repeated": repeated[:MAX_LISTED]}
    extra_devices = sorted(set(index.accepted) - set(constructed))
    if extra_devices:
        problems["devices_not_in_run"] = extra_devices
    checks.append({"check": "coverage", "verdict": NOT_OBSERVED if problems else OBSERVED,
                   "expected": "chaque séquence construite, ni perdue ni altérée, acceptée exactement une fois",
                   "observed": problems or {"devices": len(constructed),
                                             "accepted": sum(len(v) for v in index.accepted.values())}})

    # 2. Nombre de réceptions attribuées au run, égal au nombre de publications du simulateur.
    alter_shas = {e["published"][0]["sha256"] for e in events if e["action"] == "alter" and e["published"]}
    natural = [r for r in index.run_records if r.mqtt_dup]
    rejected_matched = [r for r in index.rejected if r.sha256 in alter_shas]
    rejected_of_run = [r for r in index.rejected if r.sha256 not in alter_shas and r.payload_run_id == index.run_id]
    attributed = len(index.run_records) - len(natural) + len(rejected_matched) + len(rejected_of_run)
    published = stats.get("messages_published")
    checks.append({"check": "receptions_total", "verdict": OBSERVED if attributed == published else NOT_OBSERVED,
                   "expected": {"messages_published": published},
                   "observed": {"attributed": attributed, "accepted_and_duplicates": len(index.run_records),
                                "rejected_matched": len(rejected_matched), "rejected_of_run": len(rejected_of_run),
                                "natural_redeliveries": len(natural)}})

    # 3. Ordre : les publications de la vérité terrain sont reçues dans leur ordre de publication.
    published_entries = sorted((p["order"], p["sha256"]) for e in events for p in e.get("published", ()))
    wanted = {sha for _, sha in published_entries}
    received = [r.sha256 for r in sorted(index.run_records + rejected_matched, key=lambda r: r.reception_seq)
                if r.sha256 in wanted and not r.mqtt_dup]
    same_order = received == [sha for _, sha in published_entries]
    checks.append({"check": "publication_order", "verdict": OBSERVED if same_order else NOT_OBSERVED,
                   "expected": "réceptions des messages visés dans l'ordre de publication (`published.order`)",
                   "observed": {"published": len(published_entries), "received": len(received),
                                "same_order": same_order}})

    # 4. Détections inexpliquées : toute détection de l'Edge pour ce run doit venir d'un événement.
    explained_gap = {d: a["drop"] | a["alter"] | a["unreleased"] | a["delay"] | a["reorder"]
                     for d, a in by_device.items()}
    held_shas = {p["sha256"] for e in events if e["action"] in ("delay", "reorder") for p in e.get("published", ())}
    copy_shas = {e["original"]["sha256"] for e in events if e["action"] == "duplicate"}
    unexplained = []
    for r in index.run_records:
        if r.status == "accepted":
            if r.gap:
                seqs = set(range(r.gap["first"], r.gap["last"] + 1))
                if not seqs <= explained_gap.get(r.device_id, set()):
                    unexplained.append(dict(r.evidence(), why="trou sans perte, altération ni retenue consignée",
                                            unexplained=sorted(seqs - explained_gap.get(r.device_id, set()))[:10]))
            if set(ORDER_EVENTS) & set(r.events) and r.sha256 not in held_shas:
                unexplained.append(dict(r.evidence(), why="événement d'ordre sur un message non retenu"))
        elif r.status == "duplicate" and r.sha256 not in copy_shas and not r.mqtt_dup:
            unexplained.append(dict(r.evidence(), why="doublon sans copie injectée ni renvoi MQTT"))
        elif r.status == "message_id_collision":
            unexplained.append(dict(r.evidence(), why="collision de message_id"))
    for r in rejected_of_run:
        unexplained.append(dict(r.evidence(), why="rejet d'un message du run sans altération consignée"))
    checks.append({"check": "no_unexplained_detection", "verdict": NOT_OBSERVED if unexplained else OBSERVED,
                   "expected": "aucune détection de l'Edge sans événement de la vérité terrain (aucun faux positif)",
                   "observed": {"unexplained": len(unexplained), "items": unexplained[:MAX_LISTED]}})

    # Rejets sans lien avec ce run : d'un autre run (charge décodable, autre run_id), ou de run inconnaissable
    # (charge ni décodable ni publiée par ce run : JSON tronqué, octets non UTF-8 d'un autre run). Information
    # seulement : le broker et l'instance de test peuvent être partagés par plusieurs runs.
    others = [r for r in index.rejected if r.sha256 not in alter_shas and r.payload_run_id not in (None, index.run_id)]
    unknown = [r for r in index.rejected if r.sha256 not in alter_shas and r.payload_run_id is None]
    info = {"natural_redeliveries": len(natural),
            "rejections_of_other_runs": len(others),
            "unattributed_rejections": {"count": len(unknown),
                                        "items": [dict(r.evidence(), topic=r.topic) for r in unknown[:10]]},
            "other_runs": {"runs": len(index.other_runs), "records": sum(index.other_runs.values())}}
    return checks, info


def _latency_baseline(index: Index, events: list[dict]) -> dict | None:
    targeted = {p["sha256"] for e in events for p in e.get("published", ())}
    values = sorted(r.latency_ms for r in index.run_records
                    if r.status == "accepted" and r.latency_ms is not None and r.sha256 not in targeted)
    if not values:
        return None

    def pct(p):
        return values[min(len(values) - 1, int(p * len(values)))]

    return {"count": len(values), "p50": pct(0.5), "p95": pct(0.95), "max": values[-1]}


def evaluate(inputs: Inputs) -> dict:
    """Rapport d'évaluation (sans en-tête) : statut, verdict, événements, contrôles du run, résumé."""
    preconditions = [p.as_dict() for p in inputs.preconditions]
    if inputs.blocked:
        return {"evaluation_status": "not_evaluable", "verdict": "not_evaluable", "preconditions": preconditions,
                "events": [], "run_checks": [], "summary": {}}
    gt = inputs.ground_truth
    events = gt.get("events") or []
    index = Index(inputs.records, inputs.run_id)
    speed = gt.get("speed") or 0
    results, measures = [], []
    data_signals: dict[tuple, set] = defaultdict(set)    # signaux visés par des données, par message (D175)
    for e in events:
        if e.get("mechanism") == "data":
            data_signals[(e["device_id"], e["sequence"])].update(e.get("signals") or ())
    data_layers = Counter()
    for e in events:
        action = e["action"]
        layers = None
        if e.get("mechanism") == "data":
            checks, layers = _eval_data(index, e, events, data_signals[(e["device_id"], e["sequence"])])
            data_layers[layers["in_stream"]] += 1
        elif action == "drop":
            checks = _eval_drop(index, e)
        elif action == "duplicate":
            checks = _eval_duplicate(index, e)
        elif action == "alter":
            checks = _eval_alter(index, e)
        else:
            checks, measure = _eval_held(index, e, inputs.input_type, speed)
            if measure:
                measures.append(measure)
        result = {"index": e["index"], "injection_id": e["injection_id"], "catalog_id": e["catalog_id"],
                  "action": action, "variant": (e.get("altered") or {}).get("variant"),
                  "device_id": e["device_id"], "tick": e["tick"], "sequence": e["sequence"],
                  "expected": e["expected"], "verdict": _event_verdict(checks), "checks": checks}
        if layers is not None:                            # D175 : clés additives des événements de données
            result.update(mechanism="data", signals=list(e.get("signals") or ()), layers=layers)
        results.append(result)
    run_checks, info = _run_checks(inputs, index, events)

    by_verdict = Counter(r["verdict"] for r in results)
    by_catalog = defaultdict(Counter)
    for r in results:
        by_catalog[r["catalog_id"]][r["verdict"]] += 1
    checks_by_verdict = Counter(c["verdict"] for r in results for c in r["checks"])
    failed = by_verdict[NOT_OBSERVED] or any(c["verdict"] == NOT_OBSERVED for c in run_checks)
    status = "partial" if inputs.partial else "complete"
    verdict = "inconclusive" if status == "partial" else ("failed" if failed else "passed")
    return {
        "evaluation_status": status,
        "verdict": verdict,
        "preconditions": preconditions,
        "events": results,
        "run_checks": run_checks,
        "information": info,
        "measures": {"input": inputs.input_type,
                     "latency_meaningful": inputs.input_type == "mqtt",
                     "held_messages": measures if inputs.input_type == "mqtt" else [],
                     "latency_baseline_ms": _latency_baseline(index, events) if inputs.input_type == "mqtt"
                     else None},
        "summary": {"events": len(results), "by_verdict": {k: by_verdict.get(k, 0)
                                                           for k in (OBSERVED, NOT_OBSERVED, NOT_DETECTABLE)},
                    "checks_by_verdict": dict(checks_by_verdict),
                    "by_catalog": {k: dict(v) for k, v in sorted(by_catalog.items())},
                    "run_checks": {c["check"]: c["verdict"] for c in run_checks},
                    "data_events": {"count": sum(data_layers.values()), "in_stream": dict(data_layers)}},
    }
