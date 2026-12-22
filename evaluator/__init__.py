"""Évaluateur des scénarios d'anomalies (J2.5.2-C, A-10, D173).

Il compare la vérité terrain d'un run du simulateur (runs/<run_id>.scenario.json, D144, D163, D169) aux sorties d'un
run de l'instance de test de l'Edge (runs/edge-test/<edge_run_id>/, D157, D172). Pour chaque événement de la vérité
terrain, il rend un verdict `observed`, `not_observed` ou `not_detectable`, avec une justification et les lignes
des sorties de l'Edge qui le fondent.

J2.5.2-D (0.2.0, D175) : évolution additive pour les événements de **données** (mécanisme `data`, D174). Les mesures
reçues doivent être exactement les valeurs injectées ; le verdict à l'Edge est `not_detectable` (D149) ; un bloc
`layers` distingue l'anomalie injectée, observée dans le flux, détectée par l'Edge (jamais) et à qualifier en Silver.
Les verdicts et contrôles des événements techniques de 0.1.0 sont inchangés.

Module neutre, sans dépendance hors de la bibliothèque standard. Il **n'importe ni `simulator/` ni `edge/`** : il ne
lit que des fichiers, aux formats documentés (vérité terrain format 1, manifeste du simulateur, lignes de l'Edge
record_version 1). Il ne modifie jamais ses entrées : la vérité terrain finale est immuable (D163), et le rapport
d'évaluation est un fichier distinct.
"""

EVALUATOR_VERSION = "0.2.0"   # J2.5.2-D : événements de données (D175) ; 0.1.0 : J2.5.2-C (D173)
EVALUATION_FORMAT = 1
