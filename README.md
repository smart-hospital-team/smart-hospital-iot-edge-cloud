# Smart Hospital : plateforme intelligente de surveillance des patients

Architecture cible : **Simulateur IoT (Python) → Mosquitto MQTT → Edge Computing (Python) → Apache Kafka → Databricks**.

## État d'avancement

| Étape | Statut |
|---|---|
| Audit des sources BIDMC | terminé : `reports/` |
| Jalon 1 : référentiel métier synthétique | terminé |
| J2.1 : contrat JSON V1 des messages IoT | validé (2026-12-17) : `docs/contrat_json_v1.md` |
| J2.2 : simulateur IoT, mode Replay | implémenté et testé en JSONL : `docs/simulateur.md` |
| J2.3 : intégration avec Mosquitto (Docker, développement local) | validé (2026-12-18) : `docs/mosquitto.md` |
| J2.4.0 : cadrage de l'évolution du simulateur | terminé (2026-12-19 et 2026-12-20) : `docs/J2.4_*.md`, `reports/J2.4_*.md` |
| J2.4.1-A : contrat JSON 2.0.0 (Replay, Synthetic, Hybrid) | validé (2026-12-20) : `docs/contrat_json_v2.md` |
| J2.4.1-B : Replay Loop (passages, boucle infinie MQTT, arrêts, protection, verrou) | validé (2026-12-20 ; simulateur 0.4.0, tests d'intégration 15 sur 15, INF-04 réussi) : `docs/simulateur.md`, `reports/J2.4.1-B_VALIDATION_INTEGRATION.md` |
| J2.4.2 : sélection des patients Replay (`--replay-patients`, `--replay-patient-ids`) | validé (2026-12-20 ; simulateur 0.5.0, 241 tests dont 226 réussis et 15 tests d'intégration non requis) : `docs/simulateur.md`, `reports/J2.4.2_VALIDATION.md` |
| J2.4.3 : mode Synthetic (générateur, intégration à l'ordonnanceur, `--mode synthetic`) | **définitivement clôturé et validé** (2026-12-21 ; simulateur 0.6.0 ; 348 tests dont 333 réussis et 15 tests d'intégration ignorés par défaut ; 15 tests d'intégration réussis sur le broker réel) : `docs/generateur_synthetic.md`, `reports/J2.4.3_VALIDATION.md`, `reports/J2.4.3_MQTT_VALIDATION.md` |
| J2.4.4 : mode Hybrid (Replay et Synthetic dans le même run, `--mode hybrid`) | **clôturé et validé techniquement** (2026-12-21 ; sous-jalons A à D ; simulateur 0.7.0). Suite : 396 tests, 380 réussis, 16 tests d'intégration ignorés par défaut ; à part, 16 tests d'intégration réussis sur le broker réel : `reports/J2.4.4_VALIDATION.md` |
| J2.4.5 : portabilité POSIX des arrêts (vrais SIGINT et SIGTERM sous Linux) et mode Synthetic seul sur le broker réel | **A, B et C validés techniquement** (2026-12-21 ; Linux WSL2, Python 3.12.7 ; T-STOP-11 à -16, M-09, INF-06, INF-07, M-08) ; D : clôture documentaire. Suite : 405 tests, 0 échec sous Windows et sous Linux : `reports/J2.4.5_*.md` |
| J2.5.0 : cadrage de la gestion des anomalies | **cadrage clôturé** (2026-12-21 ; D143 à D149) : `reports/J2.5_ANOMALIES_AUDIT.md`, `reports/J2.5.0_CADRAGE_ANOMALIES.md` |
| J2.5.1 : Edge minimal (validation du contrat, déduplication, séquences, ingestion MQTT réelle, sorties JSONL locales, accusé après écriture durable) | **clôturé** (2026-12-21 ; sous-jalons A, B et C validés, D : consolidation documentaire ; Edge 0.3.0 ; D150 à D160). Tests de l'Edge : 142, dont 11 d'intégration avec le broker réel et 1 de bout en bout, désactivés par défaut. Réserves documentées : `docs/edge.md`, `reports/J2.5.1_D_RAPPORT.md` |
| J2.5.2 : Anomaly Framework et Scenario Engine | **clôturé, validé avec réserves** (2026-12-22 ; note AB.2 du journal). Cadrage validé (2026-12-21, `reports/J2.5.2_CADRAGE_ANOMALIES.md`). **J2.5.2-A**, Scenario Engine minimal (`--scenario`, racine de test à toute vitesse, clé `scenario` du manifeste, vérité terrain ; D161 à D166) : validé (`reports/J2.5.2_A_RAPPORT.md`). **J2.5.2-B**, injections techniques `drop`, `duplicate`, `delay`, `reorder` et `alter` (simulateur 0.9.0 ; D167 à D171) : **validé avec réserves** (2026-12-22 ; `reports/J2.5.2_B_RAPPORT.md`, `reports/J2.5.2_B_MQTT_RAPPORT.md`). **J2.5.2-C**, instance de test de l'Edge (Edge 0.4.0, D172) et évaluateur des scénarios (`evaluator/`, D173) : **validé avec réserves** (2026-12-22 ; `reports/J2.5.2_C_RAPPORT.md`). **J2.5.2-D**, anomalies de données Synthetic `set_null`, `freeze` et `jump` (Q-01, Q-03, Q-04 ; simulateur 0.10.0, D174 ; évaluateur 0.2.0, D175) : **validé avec réserves** (`reports/J2.5.2_D_RAPPORT.md`). **J2.5.2-E**, évaluation globale et cadrage de la qualification Silver : **validé avec réserves** (`reports/J2.5.2_E_RAPPORT.md`). **J2.5.2-F**, consolidation, principes Silver (D176), seconde barrière de vitesse décidée (D177), campagnes MQTT à la vitesse 1.0 et coupure par relais TCP : **validé avec réserves** (`reports/J2.5.2_F_RAPPORT.md`) |
| J2.5.3 : Edge → Kafka (barrière `D177`, correction `A1`, broker Kafka KRaft local, producteur `confluent-kafka`) | **validé** (2026-12-30 ; Edge `0.6.0` ; `D178` à `D180` ; 184 tests Edge dont 18 d'intégration désactivés par défaut ; tests d'intégration Kafka/Mosquitto réels réussis) : `docs/edge.md`, `reports/J2.5.3_VALIDATION.md` |
| Databricks (Bronze, Silver, Gold) | non commencé (principes Silver fixés par `D176`) |

### Clôture de J2.5.2 (2026-12-22)

J2.5.2 est **clôturé, validé avec réserves** (journal, note AB.2 ; rapports A à F dans `reports/J2.5.2_*.md`).

- **Versions** : simulateur 0.10.0, générateur Synthetic 1.0.0, contrat JSON 2.0.0, Edge 0.4.0, évaluateur 0.2.0.
- **Périmètre livré** : Scenario Engine (`--scenario`), injections techniques (perte, doublon, retard, désordre, altérations S-01 à S-08), anomalies de données Synthetic (Q-01, Q-03, Q-04), instance de test de l'Edge, évaluateur des scénarios, principes de qualification Silver (D176, sans implémentation).
- **Réserves** : renvoi après PUBACK perdu non vérifié (R1(a), partielle) ; redémarrage du broker pendant une campagne non couvert (R1(b)) ; run interrompu non évaluable (R2) ; vitesses MQTT validées : 1.0 et 10 seulement (R5) ; montée en charge de l'évaluateur non mesurée au-delà de 28 860 événements (R6) ; seconde barrière de vitesse décidée mais **non implémentée** (D177) ; aucun seuil Silver, corpus naturel non annoté.
- **Prochaine étape** : J2.5.3, Edge → Kafka, **non commencé** ; D177 doit être implémentée avant toute sortie vers Kafka. Kafka, Bronze, Silver et Gold ne sont pas implémentés.
- **Passation** : `HANDOVER.md`.

## Fonctionnalités et état (simulateur 0.10.0)

**Disponible** :
- **Simulateur Replay** : rejeu de `data/raw/bidmc/Numerics.csv` (53 patients, 481 échantillons, HR, PULSE, RESP, SpO2), sans correction ni imputation ; SHA-256 et format vérifiés avant toute publication. Un passage par défaut, N passages (`--loops N`) ou boucle infinie en MQTT (`--loops infinite`) ; arrêt propre par Ctrl+C, SIGTERM ou Ctrl+Break.
- **Sélection des patients Replay** : tous les patients par défaut ; les N premiers (`--replay-patients N`) ; ou une liste (`--replay-patient-ids`, identifiants séparés par des virgules et/ou des espaces). Les patients sont toujours émis dans l'ordre numérique, et leurs identifiants et appareils sont conservés. Une entrée invalide (N hors bornes, identifiant malformé, inconnu ou en double, options combinées) est refusée avec le code 2, sans rien publier.
- **Mode Synthetic** (`--mode synthetic --synthetic-patients K`, K de 1 à 499) : patients générés **en mémoire** par le générateur `smart-hospital-synthetic` 1.0.0, avec des séries individuelles et cohérentes dans le temps, sans lire `data/raw`. La graine (`--synthetic-seed`) est fournie, ou tirée puis enregistrée dans le manifeste ; une même graine reproduit les mêmes séries. Identifiants `Patient_1001…` et `MON-501…`, contrôlés contre les référentiels avant tout run. Ce sont des **données de simulation logicielle, non cliniques**.
- **Mode Hybrid** (`--mode hybrid --synthetic-patients K`) : patients Replay sélectionnés (tous par défaut, mêmes options qu'en Replay), puis K patients synthétiques, dans le même run, avec un seul ordonnanceur, une seule horloge et un seul `run_id`. Les messages de chaque population sont identiques à ceux du mode seul correspondant. Validé sur le broker Mosquitto réel (test M-03).
- **Contrat JSON 2.0.0** actif pour les trois modes (`docs/contrat_json_v2.md`, `schemas/vital_signs_v2.schema.json`), qui se distinguent par `source.kind` ; le contrat V1 est archivé.
- **Publication** en JSONL (défaut, sans réseau) ou MQTT (QoS 1, topics `smart-hospital/v2/…`, ou `smart-hospital-test/v2/…` à une vitesse différente de 1.0), avec une protection contre l'accumulation des messages non acquittés.
- **Scenario Engine** (`--scenario <fichier.json>`, J2.5.2-A, B et D) :
  - définition JSON versionnée, validée strictement, avec une graine explicite ;
  - un run avec scénario publie sous `smart-hospital-test/` même à la vitesse 1.0, et il est fini ;
  - **injections techniques** sur les octets sérialisés : perte, doublon, retard et désordre en ticks, et neuf altérations structurelles (S-01 à S-08), en Replay, Synthetic et Hybrid ;
  - vérité terrain `runs/<run_id>.scenario.json` (un événement par message visé, octets d'origine, rang de publication, résultat attendu à l'Edge, invariant de D147) ;
  - compteurs dans la clé `scenario` du manifeste ;
  - **anomalies de données** (J2.5.2-D, D174), sur les **seuls** appareils Synthetic : valeurs absentes (`set_null`, Q-01), plateau (`freeze`, Q-03) et saut borné (`jump`, Q-04), appliqués à une copie des mesures entre l'échantillon et le message ; les mesures Replay ne sont jamais modifiées. Voir `docs/simulateur.md`, § 6 decies.
- **Manifeste de run** (`runs/<run_id>.json`) : mode, plan, cause de fin, statistiques, sélection (`replay_selection`), générateur et graine (`synthetic`), selon le mode ; verrou de run (`runs/<run_id>.lock`).

**Edge (`python -m edge`, version 0.6.0, J2.5.1, J2.5.2-C et J2.5.3)** :
- abonnement au seul topic de production `smart-hospital/v2/devices/+/vitals` (QoS 1, session persistante) ;
- **instance de test** (`--instance test`, D172) : seule racine `smart-hospital-test/`, identifiant et sorties propres (`runs/edge-test/`), jamais de Kafka ; rejeu hors ligne d'un fichier JSONL du simulateur (`--input-jsonl`) ;
- validation stricte du contrat 2.0.0 (`A1` `RecursionError` traitée), sans règle physiologique, avec seconde barrière sur `simulation.speed != 1.0` en production (`D177`) ;
- déduplication et suivi des séquences par (`run_id`, `device_id`), en mémoire ;
- sorties JSONL locales `runs/edge/<edge_run_id>/` (`fsync`), publication Kafka par lot (`smart-hospital.vitals.{accepted,rejected,duplicates}`, clé `patient_id` sur `.accepted`/`.duplicates`, `D178`–`D180`), puis accusé MQTT (`PUBACK`).

L'état reste en mémoire : la déduplication aval sur `message_id` en Bronze demeure nécessaire (`D56`, `D156`). Voir `docs/edge.md`.

**Évaluateur des scénarios (`python -m evaluator`, version 0.2.0, J2.5.2-C et D, D173, D175)** : il confronte la vérité terrain d'un run aux sorties de l'instance de test de l'Edge. Il rend, pour chaque événement, `observed`, `not_observed` ou `not_detectable`, avec justification et lignes citées, et un verdict du run (`passed`, `failed`, `inconclusive`, `not_evaluable`). C'est un paquet neutre, limité à la bibliothèque standard, qui n'importe ni `simulator/` ni `edge/`. Voir `evaluator/README.md`.

**À développer** : **Databricks** (Bronze, Silver selon `D176`, Gold) à partir des topics Kafka `smart-hospital.vitals.*`.

## Arborescence

```
compose.yaml               Broker Mosquitto de développement local (docker compose)
infra/mosquitto/           Configuration de Mosquitto (mosquitto.conf)
data/raw/bidmc/            Sources originales, immuables (Numerics.csv, patients.csv ; Signals.parquet hors périmètre)
data/reference/synthetic/  Référentiels fabriqués du REPLAY (MON-001 à MON-053) : rooms, devices, assignments (voir le README du dossier).
                           Malgré le nom, ils ne contiennent aucune donnée du mode Synthetic, générée en mémoire
docs/DECISION_LOG.md       Journal des décisions (fait foi)
docs/contrat_json_v2.md    Contrat des messages IoT 2.0.0 (actif)
docs/contrat_json_v1.md    Contrat des messages IoT V1 (archivé)
docs/simulateur.md         Simulateur : usage des modes Replay, Synthetic et Hybrid, architecture, manifeste, isolation des flux de test
docs/generateur_synthetic.md  Générateur Synthetic : modèle, paramètres, graines, reproductibilité, limites
docs/mosquitto.md          Broker MQTT : version et digest, configuration, sécurité, tests d'intégration
docs/edge.md               Edge minimal : architecture, contrat des sorties JSONL, limites, état de validation
scenarios/                 Définitions de scénarios de référence (JSON, scenario_format 1) : minimal.json (sans injection),
                           sc-technique.json (SC-T01 à SC-T04, SC-S01, SC-S02), sc-donnees.json (SC-D01 à SC-D03)
simulator/                 Code du simulateur (python -m simulator)
edge/                      Edge minimal (python -m edge) : validation, déduplication, séquences, abonné MQTT, sorties JSONL ;
                           instance de test et rejeu hors ligne ; dépendances propres (edge/requirements.txt) et tests (edge/tests/)
evaluator/                 Évaluateur des scénarios (python -m evaluator) : vérité terrain contre sorties de l'Edge de test ;
                           bibliothèque standard seulement ; tests propres (evaluator/tests/, scénarios de test compris)
runs/                      Manifestes et sorties JSONL des runs du simulateur, runs/edge/ et runs/edge-test/ pour l'Edge (exclu de git)
schemas/                   JSON Schema Draft 2020-12 du contrat (fait foi)
reports/                   Rapports d'audit, de cadrage et de validation des jalons (historique daté)
scripts/                   Génération des référentiels fabriqués ; calibration du générateur Synthetic (calibrate_synthetic.py)
tests/                     Contrôles automatisés (tests/integration/ : broker réel, désactivés par défaut)
```

## Commandes

Python ≥ 3.10. Environnement : `python -m venv .venv` puis `.venv/Scripts/python -m pip install -r requirements-dev.txt`.

```bash
# Régénérer les référentiels synthétiques (bibliothèque standard, sortie déterministe)
python scripts/generate_synthetic_reference.py

# Simulateur, essai JSONL sans réseau (défaut)
.venv/Scripts/python -m simulator --max-ticks 5

# Lancer tous les contrôles (jsonschema requis ; tests d'intégration ignorés)
.venv/Scripts/python -m unittest discover -s tests -v

# Broker MQTT local (Docker) et publication réelle, sous la racine de test
docker compose up -d --wait
.venv/Scripts/python -m simulator --output-mode mqtt --speed 10 --max-ticks 5

# Tests d'intégration avec le broker réel (Git Bash ; PowerShell : $env:SMART_HOSPITAL_MQTT_IT = "1")
SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest discover -s tests -p "test_mqtt_integration.py" -v
```

Sélection des patients Replay (PowerShell ; mêmes options sous bash) :

```powershell
# Sélectionner les 5 premiers patients (Patient_1 à Patient_5)
.venv\Scripts\python -m simulator --replay-patients 5

# Sélectionner des patients précis (émis dans l'ordre numérique : 5, 13, puis 23)
.venv\Scripts\python -m simulator --replay-patient-ids Patient_23,Patient_5,Patient_13
```

Mode Synthetic (PowerShell ; mêmes options sous bash) :

```powershell
# 7 patients synthétiques, graine fixée : mêmes séries à chaque exécution (essai court de 5 ticks)
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5

# Graine tirée : sa valeur est affichée dans le log et enregistrée dans le manifeste (synthetic.seed)
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --max-ticks 5
```

Mode Hybrid (PowerShell ; mêmes options sous bash) :

```powershell
# Les 53 patients Replay et 7 patients synthétiques dans le même run (essai court de 5 ticks : 300 messages)
.venv\Scripts\python -m simulator --mode hybrid --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5

# Sélection Replay et Synthetic combinées : 5 + 3 patients, deux passages accélérés (topics de test)
.venv\Scripts\python -m simulator --mode hybrid --replay-patients 5 --synthetic-patients 3 --loops 2 --speed 1000
```

Edge minimal (Git Bash ; PowerShell : `$env:SMART_HOSPITAL_MQTT_IT = "1"`) :

```bash
# Dépendances de l'Edge (jsonschema, paho-mqtt), puis tests de l'Edge sans réseau
.venv/Scripts/python -m pip install -r edge/requirements.txt
.venv/Scripts/python -m unittest discover -s edge/tests -t .

# Abonné de production (broker démarré) ; arrêt propre par Ctrl+C ; sorties dans runs/edge/<edge_run_id>/
.venv/Scripts/python -m edge

# Tests d'intégration de l'Edge avec le broker réel (ils ne l'arrêtent jamais)
SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest edge.tests.test_mqtt_integration -v
```

Scénario (J2.5.2 ; racine de test même à la vitesse 1.0) :

```powershell
# Sans injection
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5 --scenario scenarios/minimal.json
# Les six scénarios techniques du périmètre initial
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --max-ticks 40 --scenario scenarios/sc-technique.json
# Les trois scénarios de données du périmètre initial (Synthetic seulement)
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --speed 1000 --scenario scenarios/sc-donnees.json
```

Évaluation d'un scénario (J2.5.2-C), hors ligne, sans broker :

```powershell
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --speed 1000 --scenario scenarios/sc-technique.json
.venv\Scripts\python -m edge --instance test --input-jsonl runs/<run_id>.messages.jsonl
.venv\Scripts\python -m evaluator --ground-truth runs/<run_id>.scenario.json --edge-run runs/edge-test/<edge_run_id>
# Tests de l'évaluateur (chaîne hors ligne réelle) ; avec le broker : SMART_HOSPITAL_MQTT_IT=1 ... evaluator.tests.test_mqtt_chain
.venv\Scripts\python -m unittest discover -s evaluator/tests -t .
```

Détails, codes de sortie, manifeste et dimensionnement : `docs/simulateur.md` (§ 2, § 6 quater, § 6 septies, § 6 octies et § 6 nonies) ; générateur : `docs/generateur_synthetic.md` ; Edge : `docs/edge.md` et `edge/README.md` ; évaluateur : `evaluator/README.md`.

## Principes

- Les fichiers de `data/raw/` ne sont jamais modifiés. Leurs empreintes SHA-256 sont vérifiées par les tests.
- Aucune imputation ni correction des mesures physiologiques.
- Les référentiels fabriqués pour le Replay (appareils, chambres, affectations) sont rangés dans `data/reference/synthetic/` et marqués `is_synthetic = true`.
- Les identités et séries du mode Synthetic sont générées **en mémoire** et décrites dans le manifeste du run ; elles ne sont jamais écrites dans `data/` (D120).
