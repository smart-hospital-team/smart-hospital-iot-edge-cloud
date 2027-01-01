"""Couche de règles sur les niveaux absolus, tirée du score NEWS2 (docs/ml_features.md, § 12).

Le modèle détecte un CHANGEMENT par rapport au patient lui-même. Il ne signale pas un patient anormal dès le début
(SpO2 basse en continu, par exemple). Cette couche le fait, avec les plages publiées du National Early Warning Score 2
(Royal College of Physicians, 2017), pour les trois paramètres disponibles : fréquence cardiaque, fréquence
respiratoire et SpO2 (échelle 1).

STATUT : plages PUBLIÉES, mais NON VALIDÉES cliniquement pour ce projet (D39). NEWS2 a été conçu pour repérer la
dégradation d'adultes à l'hôpital, hors réanimation ; les patients BIDMC sont en réanimation. Il compte aussi la
pression artérielle, la température, la conscience et l'oxygène d'appoint, absents des données : la somme partielle
n'est donc PAS un score NEWS2. Seul le déclencheur « 3 points sur un paramètre » (score rouge) s'applique tel quel.

Entrée : la table des features (une ligne par fenêtre de 30 s). Chaque règle porte sur la MOYENNE de la fenêtre, ce
qui écarte les artefacts d'une ou deux secondes. Aucune ligne de base n'est nécessaire : une fenêtre est évaluée
dès qu'elle est assez complète (§ 5 de la spécification), dès les 30 premières secondes d'un patient.

Constantes en bibliothèque standard : ce fichier peut être copié tel quel dans Databricks (avec spec.py).
"""
from __future__ import annotations

try:                                    # paquet ml/ du dépôt
    from ml.spec import MAX_ROWS, MIN_ROWS, MIN_VALID
except ImportError:                     # spec.py copié à côté de ce fichier
    from spec import MAX_ROWS, MIN_ROWS, MIN_VALID

RULES_VERSION = "1.0.0"
RULES_SOURCE = "NEWS2, Royal College of Physicians (2017), chart 1, paramètres HR, RESP et SpO2 (échelle 1)"
RED_SCORE = 3

# Plages NEWS2 : (borne haute incluse, points), dans l'ordre croissant ; au-delà de la dernière borne : LAST_POINTS.
# Une moyenne non entière tombe dans la plage dont elle ne dépasse pas la borne haute (90,5 bpm : plage 91-110).
BANDS = {
    "hr": {"column": "hr_mean", "bands": ((40, 3), (50, 1), (90, 0), (110, 1), (130, 2)), "above": 3},
    "resp": {"column": "resp_mean", "bands": ((8, 3), (11, 1), (20, 0), (24, 2)), "above": 3},
    "spo2": {"column": "spo2_mean", "bands": ((91, 3), (93, 2), (95, 1)), "above": 0},
}

SCORE_COLUMNS = tuple(f"news2_{signal}" for signal in BANDS)
RULE_COLUMNS = (*SCORE_COLUMNS, "news2_partial", "rule_alert", "rule_signals")


def points(signal: str, value: float | None) -> int | None:
    """Points NEWS2 d'une valeur ; None si la valeur est absente."""
    if value is None or value != value:          # None ou NaN
        return None
    spec = BANDS[signal]
    for upper, score in spec["bands"]:
        if value <= upper:
            return score
    return spec["above"]


def apply_rules(features):
    """Copie de la table des features (pandas) avec les colonnes RULE_COLUMNS.

    - news2_{signal} : points du signal (0 à 3), null si la fenêtre est incomplète ou le signal trop absent ;
    - news2_partial : somme des trois, null si l'un manque (ce n'est pas un score NEWS2 complet) ;
    - rule_alert : vrai si un signal vaut 3 points ; faux si aucun, un signal au moins étant évalué ; sinon null ;
    - rule_signals : signaux à 3 points dans l'ordre hr, resp, spo2, séparés par des virgules (« resp,spo2 »),
      chaîne vide sinon, null si
      rule_alert est null.
    """
    import pandas as pd

    out = features.copy()
    complete = out["n_rows"].between(MIN_ROWS, MAX_ROWS)
    for signal, spec in BANDS.items():
        usable = complete & (out[f"n_valid_{signal}"] >= MIN_VALID)
        values = out[spec["column"]].where(usable)
        out[f"news2_{signal}"] = pd.array([points(signal, v) for v in values], dtype="Int64")
    scores = out[list(SCORE_COLUMNS)]
    out["news2_partial"] = scores.sum(axis=1, min_count=len(SCORE_COLUMNS)).where(scores.notna().all(axis=1))
    out["news2_partial"] = out["news2_partial"].astype("Int64")
    red = scores.eq(RED_SCORE).fillna(False)
    evaluated = scores.notna().any(axis=1)
    out["rule_alert"] = pd.array([bool(r) if e else None for r, e in zip(red.any(axis=1), evaluated)],
                                 dtype="boolean")
    names = [",".join(s for s in BANDS if row[f"news2_{s}"]) for _, row in red.iterrows()]
    out["rule_signals"] = pd.Series(names, index=out.index, dtype="string").where(evaluated)
    return out
