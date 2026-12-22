# Passation du projet Smart Hospital IoT Edge/Cloud

**Date** : 2026-12-22
**État transmis** : fin de J2.5.2 (Anomaly Framework & Scenario Engine), **clôturé, validé avec réserves**
**Prochaine étape** : J2.5.3, Edge → Kafka, **non commencé**
**Mise à jour** : 2026-12-22, après la revue technique de la Pull Request #26 (verdict : approuvé avec réserves). Constats de la revue en § 8.1 et § 8.2 ; état Git en § 14. À cette date, la PR #26 est **ouverte et non fusionnée**.

Ce document permet de reprendre le projet exactement à cet état. Il résume, sans les remplacer, les documents qui font foi :
- le journal des décisions, `docs/DECISION_LOG.md` ;
- les rapports datés de `reports/` ;
- la documentation de chaque composant (`docs/`, `edge/README.md`, `evaluator/README.md`).

En cas de divergence, c'est le journal qui l'emporte.

Conventions :
- **[M]** : mesuré à la date de ce document (2026-12-22) ;
- **[H]** : résultat hérité d'un rapport antérieur ;
- **[NV]** : non vérifié.

---

## 1. Présentation

Plateforme de surveillance de patients, construite par jalons :

```
Simulateur IoT (Python) → Mosquitto MQTT → Edge (Python) → Apache Kafka → Databricks (Bronze, Silver, Gold)
```

Aujourd'hui, seule la partie **Simulateur → Mosquitto → Edge → fichiers JSONL locaux** est implémentée. Kafka, Bronze, Silver, Gold et Databricks ne le sont pas.

Les données physiologiques viennent d'un jeu public de type BIDMC : `data/raw/bidmc/Numerics.csv`, 53 patients, 481 échantillons à 1 Hz, signaux HR, PULSE, RESP et SpO2. Leur provenance et leur licence restent **à confirmer** (D40). Le mode Synthetic produit des **données de simulation logicielle, non cliniques**.

## 2. État du projet

| Jalon | Objet | État | Référence |
|---|---|---|---|
| J1 | Référentiel métier synthétique (chambres, appareils, affectations) | terminé | `data/reference/synthetic/` |
| J2.1 | Contrat JSON V1 | validé, **archivé** | `docs/contrat_json_v1.md` |
| J2.2 | Simulateur Replay | terminé | `docs/simulateur.md` |
| J2.3 | Intégration Mosquitto (Docker, local) | validé | `docs/mosquitto.md` |
| J2.4.0 à J2.4.5 | Contrat 2.0.0, boucles, sélection des patients, Synthetic, Hybrid, portabilité POSIX des arrêts | clôturés (J2.4.5 : validé techniquement) | `reports/J2.4*` ; journal, sections K à R |
| J2.5.0 | Cadrage de la gestion des anomalies | clôturé | `reports/J2.5_ANOMALIES_AUDIT.md`, `reports/J2.5.0_CADRAGE_ANOMALIES.md` ; section S |
| J2.5.1 | Edge minimal | clôturé, validé avec réserves | `reports/J2.5.1_*` ; sections T à W |
| **J2.5.2** | Anomaly Framework & Scenario Engine (A à F) | **clôturé, validé avec réserves** (note AB.2) | `reports/J2.5.2_*` ; sections X à AB |
| J2.5.3 | Edge → Kafka | **non commencé** | § 12 |
| Bronze, Silver, Gold | Couches Databricks | **non implémentées** (principes Silver fixés par D176) | rapport E, § 8 ; D176 |

Numérotation : J2.5.2 désigne les anomalies et J2.5.3 la sortie vers Kafka (renumérotation, note X.2 du journal).

## 3. Versions

| Composant | Version | Emplacement dans le code |
|---|---|---|
| Simulateur | **0.10.0** | `simulator/__init__.py`, `SIMULATOR_VERSION` |
| Générateur Synthetic | **1.0.0** | `simulator/synthetic.py`, `GENERATOR_VERSION` |
| Contrat JSON | **2.0.0** | `simulator/contract.py`, `SCHEMA_VERSION` ; `schemas/vital_signs_v2.schema.json` (`schema_version` const) |
| Edge | **0.4.0** | `edge/__init__.py`, `EDGE_VERSION` |
| Évaluateur | **0.2.0** | `evaluator/__init__.py`, `EVALUATOR_VERSION` |
| Format de scénario | 1 | `simulator/scenario.py` (`scenario_format`) |
| Mosquitto | 2.0.23, figé par digest | `compose.yaml` |

Toutes ces valeurs sont relues dans le code [M]. Chaque changement de version suit une décision : par exemple D115 (une version mineure par sous-jalon), D174 (0.10.0) ou D175 (évaluateur 0.2.0).

## 4. Architecture

### 4.1 Architecture actuelle (implémentée)

```
                        ┌────────────── smart-hospital/v2/devices/{device_id}/vitals ──────────────┐
python -m simulator ──► │ Mosquitto 2.0.23 (127.0.0.1:1883, QoS 1, persistance, compose.yaml)      │
 (Replay, Synthetic,    └────────────── smart-hospital-test/v2/devices/{device_id}/vitals ─────────┘
  Hybrid, --scenario)            │                                               │
                                 ▼                                               ▼
                 python -m edge (production)                  python -m edge --instance test
                 client smart-hospital-edge                   client smart-hospital-edge-test
                 runs/edge/<edge_run_id>/                     runs/edge-test/<edge_run_id>/
                                                                                 │
                 runs/<run_id>.scenario.json (vérité terrain) ───────────────────┴──► python -m evaluator
```

- **Topics.**
  - Production : `smart-hospital/v2/devices/{device_id}/vitals`.
  - Test : `smart-hospital-test/v2/devices/{device_id}/vitals`.
  - Un run est un flux de test dès que `speed != 1.0` **ou** qu'un scénario est actif (D146, D162). Il ne publie alors que sous la racine de test.
- **Instances de l'Edge** (D172).
  - Production : seul abonnement `smart-hospital/v2/devices/+/vitals`.
  - Test : seule racine `smart-hospital-test/`, identifiant client et sorties propres, **jamais de Kafka**.
  - Chaque instance rejette le topic de l'autre racine.
- **Sorties.**
  - Simulateur : `runs/<run_id>.json` (manifeste), `runs/<run_id>.messages.jsonl` (mode JSONL), `runs/<run_id>.scenario.json` (vérité terrain), `runs/<run_id>.lock` (verrou).
  - Edge : `accepted.jsonl`, `rejected.jsonl`, `duplicates.jsonl`, `manifest.json`, `metrics.json`.
  - `runs/` est exclu de git (D62).
- **Rejeu hors ligne** : `python -m edge --instance test --input-jsonl runs/<run_id>.messages.jsonl` (`edge/offline.py`). Il ne demande aucun broker.

### 4.2 Architecture cible (NON implémentée)

```
Simulateur → Mosquitto → Edge (production) → Kafka → Bronze → Silver → Gold (Databricks)
```

- **Kafka** : J2.5.3. Topics, enveloppe et routage des flux Synthetic restent à décider (§ 12).
- **Bronze** : conservation des réceptions, doublons et rejets compris. Pas encore conçu.
- **Silver** : qualification par marques, sans correction, sans imputation, sans seuil non étalonné (D176).
- **Gold** : règles cliniques seulement après validation clinique (D39).

Matrice de responsabilités entre couches : `reports/J2.5.2_F_RAPPORT.md`, § 11.

## 5. Anomalies : catalogue et état

Le catalogue compte **38 identifiants**, répartis en 6 familles :

| Famille | Identifiants | Objet |
|---|---|---|
| S, structure | S-01 à S-08 | charge utile, schéma, version, cohérence entre topic et `device_id` (S-08, D170) |
| T, transport | T-01 à T-07 | doublon, perte, retard, désordre, coupure du broker, refus de publication, flux de test vers la production |
| H, temporalité | H-01 à H-07 | horodatages, dérive, `time_s` négatif, trous de séquence, retour à 0 de `sample_index` |
| Q, qualité | Q-01 à Q-06 | valeur absente, valeur non plausible, plateau, saut, discordance HR/PULSE, artefacts d'export |
| P, physiologie | P-01 à P-04 | tachycardie et bradycardie, désaturation, apnée, dérive progressive |
| E, cas extrêmes | E-01 à E-06 | charge, longue durée, nombreux patients, indisponibilité, arrêt brutal, erreur disque |

La table complète, identifiant par identifiant, est dans `reports/J2.5.2_F_RAPPORT.md`, § 10. L'analyse détaillée est dans `reports/J2.5.2_E_RAPPORT.md`. Ce qu'il faut distinguer :

| Dimension | État à la clôture |
|---|---|
| **Présent naturellement** (Replay ou exécutions réelles) | 15 identifiants, notamment Q-01 (413 cellules absentes), Q-03 (plateaux), Q-04 (sauts), Q-05, H-03 (Patient_23) |
| **Injectable** par scénario | 16 : S-01 à S-08, T-01 à T-04, H-05 ; et pour les données, Q-01, Q-03 et Q-04 ; 13 refusés ; 9 sans objet |
| **Injection implémentée** | techniques (`drop`, `duplicate`, `delay`, `reorder`, `alter` : 9 variantes S) en Replay, Synthetic et Hybrid ; **données (`set_null` Q-01, `freeze` Q-03, `jump` Q-04 borné) en Synthetic seulement** (D174) |
| **Détection à l'Edge 0.4.0** | 8 rejetés avec motif (famille S) ; 5 détectés ou mesurés (T-01 à T-04, H-05) ; 10 acceptés sans détection par conception (Q-01 à Q-05, P-01 à P-03, H-01, H-03 ; D149 : aucun rejet sur la valeur) |
| **Traitement futur en Silver** | principes D176 : marques pour Q-01, Q-03, Q-04 et pour les pertes ; Q-02, Q-05, modalités de transport et marques temporelles H-01 et H-06 **reportées** ; **aucune** marque clinique (famille P) |

Les seules anomalies de **données** injectables sont **Q-01, Q-03 et Q-04**, et **seulement sur les appareils Synthetic**. Les mesures Replay ne sont jamais modifiées.

Scénarios de référence (`scenarios/`) :
- `minimal.json` : sans injection ;
- `sc-technique.json` : SC-T01 à SC-T04, SC-S01, SC-S02 ;
- `sc-donnees.json` : SC-D01 à SC-D03.

## 6. Edge 0.4.0 : état détaillé

| Fonction | État | Décisions | Code |
|---|---|---|---|
| Contrôle du topic (E0) | implémenté, par instance | D92, D146, D172 | `edge/topics.py` |
| Décodage strict (E1) : UTF-8, JSON, clés répétées, racine objet | implémenté ; **`RecursionError` non traitée** : constat A1 de la revue de la PR #26, non corrigé (§ 8.1) | D150, D152 | `edge/decoder.py` |
| Contrat 2.0.0 (E2) : schéma partagé, motifs stricts, dates réelles | implémenté | D150, D152 | `edge/validator.py`, `edge/checker.py` |
| Cohérence (E3) : `device_id` du topic, `message_id` = UUIDv5 (D42) | implémenté | D152 | `edge/topics.py` (`check_topic_device`, topic et `device_id`), `edge/identity.py` (`check_message_id`) ; enchaînés par `edge/checker.py` |
| Déduplication et collisions | implémenté, **en mémoire** (état perdu au redémarrage) | D153, D156 | `edge/deduplication.py` |
| Séquences : trous, désordre, trous comblés, retards mesurés | implémenté ; `late_message` désactivé, aucun seuil (D158) | D153, D158 | `edge/sequence_tracker.py`, `edge/processor.py` |
| Abonné MQTT QoS 1, session persistante, **accusé manuel après écriture durable (fsync)** | implémenté | D159, D160 | `edge/subscriber.py`, `edge/mqtt_config.py` |
| Sorties JSONL, manifeste, métriques | implémenté | D157 | `edge/outputs.py`, `edge/models.py`, `edge/measures.py` |
| Instance de test | implémenté | D172 | `edge/config.py`, `edge/mqtt_config.py`, `edge/cli.py` |
| Rejeu hors ligne `--input-jsonl` | implémenté | D172 | `edge/offline.py` |
| **Seconde barrière de vitesse** : rejet `test_flow_on_production` si `simulation.speed != 1.0`, en production | **décidée (D177), NON implémentée** ; prévue en J2.5.3, avant toute sortie vers Kafka (Edge 0.5.0) | D177, D70 point 3 | — |
| Sortie Kafka | **non implémentée** | — | — |

Les détails sont dans `docs/edge.md` (contrôles et motifs au § 2.1, sorties au § 5, limites au § 7) et dans `edge/README.md` (exploitation, purge des sessions de test).

## 7. Journal des décisions

- **Fichier** : `docs/DECISION_LOG.md`. Il **fait foi**.
- **Décisions** : D01 à **D177**, numérotées sans trou.
- **Notes** : les clôtures et validations sont consignées par des notes **sans numéro D** (par exemple Q.3, R.3, W, Y.3, Z.2, AA.2, AA.3, **AB.2**). La note **AB.3** est une précision documentaire postérieure à la clôture : elle complète AB.2 sans la modifier.
- **Propositions et questions** : les propositions (P…) et les questions ouvertes (Q…, E-Q…) ont leur propre numérotation et ne sont **pas** des décisions.
- **Règle d'écriture** : une décision ancienne n'est **jamais réécrite**. Une évolution prend la forme d'une décision nouvelle, qui cite celle qu'elle précise (voir les tableaux « Décisions existantes appliquées ou précisées »).
- **Contrôle automatique** : `tests/test_contract_v1.py::test_decision_log_ids_unique_and_contiguous` exige exactement D01 à D177 (`range(1, 178)`, ligne 312). Pour toute nouvelle décision, il faut relever cette borne **dans la même modification**, sinon la suite échoue.

| Sections | Jalon |
|---|---|
| A à J | sources, contrat V1, simulateur, Mosquitto (J1 à J2.3) |
| K à R | évolution du simulateur (J2.4.0 à J2.4.5) |
| S | cadrage des anomalies (J2.5.0, D143 à D149) |
| T à W | Edge minimal (J2.5.1, D150 à D160) |
| X à AB | J2.5.2 (D161 à D177) ; clôture en **AB.2** |

## 8. Réserves ouvertes

Elles sont consolidées dans la note AB.2 du journal et dans le rapport F (§ 9 et § 13). La note additive AB.3 du journal y ajoute la réserve sur les tests qui pilotent Docker. Les constats de la revue de la PR #26 suivent en § 8.1 et § 8.2.

| Réserve | État | Ce qui manque |
|---|---|---|
| **R1(a)** : coupure réseau | **partiellement levée** : coupure de 5 s par relais TCP testée et réussie (0 perte, 0 doublon hors injection) [H] | le renvoi après un **PUBACK perdu** n'est **pas vérifié** |
| **R1(b)** : redémarrage du broker pendant une campagne | non couverte | une campagne explicitement autorisée (elle redémarre le broker) |
| **R2** : run tué brutalement | reste non évaluable | — |
| **R5** : vitesse des campagnes MQTT | levée pour les **seules** vitesses 1.0 et 10 [H] | aucune autre vitesse n'a été validée |
| **R6** : montée en charge de l'évaluateur | non mesurée au-delà de 28 860 événements | une mesure |
| **R3** : sessions persistantes de test | procédure de purge documentée et vérifiée (`edge/README.md`) | reste une discipline opérationnelle |
| **D177** | décidée, **non implémentée** | implémentation et tests en J2.5.3 |
| **Silver** | aucun seuil défini ; corpus naturel **non annoté** ; SQ-4, SQ-5, modalités de SQ-6 et SQ-7, forme des marques : reportés (D176) | corpus annoté, bornes physiques validées, conception de Bronze |
| **Questions ouvertes** | E-Q15, E-Q17, E-Q18, E-Q20 (partie restante), E-Q22, E-Q23, E-Q24 ; Q6, Q7, Q8 de J2.5.0 | arbitrages (§ 12 pour celles qui touchent Kafka) |
| **Tests du simulateur qui pilotent Docker** (arrêt au démarrage, redémarrages, M-02, M-06) | non relancés depuis J2.4.4-D (simulateur 0.7.0) ; le simulateur a changé depuis (0.8.0 à 0.10.0) ; note AB.3 du journal | une exécution sous Windows, sur un broker que l'on peut redémarrer, avec accord |
| **Autres limites de l'Edge** | état en mémoire, une seule instance, broker local, sans authentification réelle ; débit mesuré d'environ 500 msg/s | `docs/edge.md`, § 7 ; journal, W, point 7 |
| **A1** : robustesse du décodeur JSON de l'Edge (revue de la PR #26) | **non corrigée** | correction et tests, **avant toute sortie vers Kafka** (§ 8.1) |
| **A3, A4, A5** : points de vigilance de la revue de la PR #26 | non corrigés ; priorité LOW | analyse ultérieure (§ 8.2) |

### 8.1 Anomalie de robustesse découverte lors de la revue de la PR #26 — A1

**Constat de la revue de la PR #26 (2026-12-22). Non corrigé.** Aucune décision du journal n'est modifiée pour l'enregistrer.

Constats :
- **Décodeur.** `edge/decoder.py` (vers la ligne 57) ne rattrape que `ValueError` pendant l'analyse JSON. `RecursionError` n'est pas traitée.
- **Déclencheur.** Une charge JSON excessivement imbriquée provoque cette exception.
  - Une charge de 100 000 crochets `[` lève `RecursionError`.
  - Une imbrication de 900 niveaux est rejetée correctement (motif `not_a_json_object`, la racine étant un tableau).
- **Propagation.** L'exception remonte jusqu'au fil de traitement de l'abonné MQTT (`edge/subscriber.py`, vers la ligne 351), qui arrête l'Edge en statut `failed` (motif `processing_error`).
- **Effets.**
  - Aucune écriture ni aucun accusé (PUBACK) n'ont lieu pour ce message.
  - La session MQTT est persistante (`clean_session=False`) : le broker peut livrer de nouveau ce message après un redémarrage de l'Edge.
- **Évaluateur.** `evaluator/inputs.py` (vers les lignes 144 et 154) relit les charges utiles des sorties de l'Edge avec `json.loads`, sans rattraper `RecursionError`. Ce point est établi par lecture du code, sans exécution.
- **Reproduction.** Le problème a été reproduit **en mémoire** pendant la revue : `MessageChecker`, `EdgeProcessor`, et l'abonné piloté par le client MQTT factice des tests. **Aucune campagne avec un broker réel** n'a été menée pour ce cas [NV].
- **Exposition actuelle.** Elle est limitée : le broker est local, lié à 127.0.0.1, sans producteur externe.

Correction attendue (ultérieure) :
1. Traiter `RecursionError` dans le décodeur de l'Edge, en rejetant proprement le message avec le motif `invalid_json`.
2. Traiter aussi cette exception dans les lectures de charges JSON de l'évaluateur.
3. Ajouter des tests unitaires qui reproduisent le problème dans les deux composants.
4. Vérifier que le traitement d'un message malformé n'arrête pas l'Edge.

**Condition de passage : cette anomalie doit être corrigée et testée avant toute intégration d'une sortie vers Kafka.**

### 8.2 Points de vigilance de la revue de la PR #26 (A3, A4, A5)

Ces constats de revue **ne sont pas corrigés**. Leur priorité initiale est **LOW**. Leur résolution ne modifie ni le contrat ni les décisions dans cette mise à jour.

| Constat | Description | Suite à donner |
|---|---|---|
| **A3** : renvois MQTT dans l'évaluateur | Les contrôles `duplicate`, `delay` et `reorder` écartent les réceptions marquées DUP. Le contrôle `alter` (`evaluator/evaluate.py`, vers la ligne 156) et le compteur `receptions_total` (vers la ligne 305) ne le font pas. Un renvoi après reconnexion d'un message altéré pourrait produire un verdict `failed` à tort. Constat établi par lecture du code, non reproduit | analyse complémentaire, notamment au regard de R1(a) |
| **A4** : isolation des instances | L'instance de test refuse l'identifiant client et le répertoire de sorties de la production. À l'inverse, l'instance de production accepte `--client-id smart-hospital-edge-test` et `--output-root runs/edge-test`. Pour l'instance de test, le contrôle du répertoire porte sur l'égalité exacte : un sous-répertoire de `runs/edge` est accepté (`edge/mqtt_config.py`, lignes 74 à 87) | vérifier la cohérence avec D172 avant une exploitation plus large |
| **A5** : validation des nombres | Le validateur accepte un nombre flottant de valeur entière (par exemple `66.0`) là où le contrat attend un entier : c'est une limite connue du schéma (contrat 2.0.0, § 7 et § 11.2). Il accepte aussi une vitesse infinie (`1e400`), que D177 rejettera une fois implémentée. Constat reproduit en mémoire | à analyser lors d'une évolution ultérieure du validateur |

Les constats documentaires A2 et A6 de la même revue sont corrigés par cette mise à jour du 2026-12-22.

## 9. Environnement et installation

Plateforme de développement [M] :
- Windows 11, Python **3.12.7** dans `.venv` (le README exige Python ≥ 3.10) ;
- Docker Desktop pour le broker ;
- WSL2 Ubuntu pour les vérifications POSIX (D138).

**Windows**, à la racine du dépôt (commandes du `README.md`) :

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt     # simulateur et tests (paho-mqtt, jsonschema)
.venv/Scripts/python -m pip install -r edge/requirements.txt    # Edge : jsonschema==4.26.0, paho-mqtt==2.2.0
```

**Broker** (développement local seulement, port publié sur 127.0.0.1) :

```bash
docker compose up -d --wait        # démarrage, attend l'état healthy
docker compose ps                  # état
docker compose down                # arrêt ; le volume est conservé (ne pas ajouter -v)
```

**Données sources.** `data/raw/` n'est **pas versionné** (`.gitignore`) : `Numerics.csv` doit être transmis à part.
- Son SHA-256 attendu est `0f68a409b9ed01ab9f606a8382d631f7737be9fecfd4366f6f2df40b9c0fd968` (`simulator/config.py`, `AUDITED_SOURCE_SHA256`).
- Le simulateur le vérifie avant toute publication.
- Le mode Synthetic n'en a pas besoin.
- Ce fichier ne doit **jamais** être modifié.

**Linux (WSL2)** : l'environnement de référence est décrit dans `reports/J2.4.5_A_VALIDATION.md`, § 4.
- Interpréteur : CPython 3.12.7 autonome, installé hors du dépôt dans `~/.local/opt/cpython-3.12.7`.
- Venv : `~/.venvs/smart-hospital`.
- Dépendances : `requirements-dev.txt` et `edge/requirements.txt`.
- Règles (D138) : aucune commande `git` depuis WSL ; aucun test qui pilote Docker depuis WSL ; `PYTHONDONTWRITEBYTECODE=1`.

**Fins de ligne** : fichiers en LF.

## 10. Tests

| Suite | Commande (Windows, Git Bash) |
|---|---|
| Simulateur | `.venv/Scripts/python -m unittest discover -s tests -v` |
| Edge | `.venv/Scripts/python -m unittest discover -s edge/tests -t .` |
| Évaluateur | `.venv/Scripts/python -m unittest discover -s evaluator/tests -t .` |
| Intégration MQTT (Edge et évaluateur ; ne pilotent jamais Docker) | `SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest evaluator.tests.test_mqtt_chain edge.tests.test_mqtt_test_instance edge.tests.test_mqtt_integration -v` |
| Intégration MQTT du simulateur | `SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest discover -s tests -p "test_mqtt_integration.py" -v` |
| Edge de bout en bout (environ 9 min, topics de production, vitesse 1.0) | `SMART_HOSPITAL_MQTT_IT=1 SMART_HOSPITAL_EDGE_E2E=1 .venv/Scripts/python -m unittest edge.tests.test_mqtt_e2e -v` |

Sous Linux, remplacer `.venv/Scripts/python` par `~/.venvs/smart-hospital/bin/python`. Sous PowerShell, poser la variable avant la commande : `$env:SMART_HOSPITAL_MQTT_IT = "1"`.

**Attention.** 5 des 18 tests d'intégration du simulateur **arrêtent ou redémarrent le broker** par `docker compose` :
- `BrokerUnavailableTest.test_broker_stopped_at_start` ;
- `BrokerRestartTest` ;
- `LoopBrokerRestartTest` (M-02) ;
- les deux tests d'`AccumulationProtectionTest` (M-06).

Ne les lancez que sous Windows, sur un broker que vous pouvez redémarrer. Pour exécuter les 13 autres seulement, ajoutez des filtres `-k` (liste exacte dans `reports/FINAL_HANDOVER_AUDIT.md`, § 5).

**Derniers résultats** (2026-12-22, état transmis) :

| Suite | Windows | Linux (WSL2) |
|---|---|---|
| Simulateur, par défaut | 497 tests : 478 réussis, 0 échec, 19 ignorés [M] | 497 : 479 réussis, 0 échec, 18 ignorés [M] |
| Edge, par défaut | 165 : 149 réussis, 0 échec, 16 ignorés [M] | 165 : 149 réussis, 0 échec, 16 ignorés [M] |
| Évaluateur, par défaut | 37 : 36 réussis, 0 échec, 1 ignoré [M] | 37 : 36 réussis, 0 échec, 1 ignoré [M] |
| MQTT Edge et évaluateur | 13 : 12 réussis, 1 ignoré (corpus JSONL absent) [M] | non exécuté |
| MQTT simulateur, 13 tests sans Docker | 12 réussis, 1 ignoré (M-09, POSIX seulement) [M] | 13 réussis, M-09 compris [M] |
| MQTT simulateur, 5 tests qui pilotent Docker | non relancés : dernière exécution en J2.4.4-D, sur le simulateur 0.7.0 [H] ; **non vérifiés sur 0.10.0** [NV] | interdits (D138) |
| Edge de bout en bout | réussi : 1 test, 484,5 s ; 54 353 messages reçus, acceptés et acquittés ; 0 rejet ; 0 doublon [M] | non exécuté |

Détail et justification des tests non exécutés : `reports/FINAL_HANDOVER_AUDIT.md`, § 5 et § 6.

La revue de la PR #26 a relancé les trois suites par défaut sous Windows, sur le commit `6f9a93e`. Les résultats sont identiques : 497 tests (478 réussis, 19 ignorés), 165 (149 réussis, 16 ignorés) et 37 (36 réussis, 1 ignoré), sans aucun échec ni erreur [M]. Les tests MQTT et Docker n'ont pas été relancés pendant cette revue.

## 11. Procédure de reprise

1. **Consulter la PR #26** (https://github.com/smart-hospital-team/smart-hospital-iot-edge-cloud/pull/26) et vérifier son état : ouverte, fusionnée ou fermée (§ 14).
   - Si elle est **fusionnée** : partir de `main` à jour.
   - Sinon : partir de la branche `feature/iot-simulator-evolution` à jour (`origin/feature/iot-simulator-evolution`), et ne rien fusionner soi-même.

   Dans les deux cas, vérifier que l'historique contient le commit de passation `6f9a93e`, dont le parent est `c4e15dd`.
2. **Installer** l'environnement (§ 9) et placer `Numerics.csv` dans `data/raw/bidmc/`. Contrôler son SHA-256.
3. **Lancer les trois suites par défaut** (§ 10). Les nombres de tests et de réussites doivent être ceux du § 10.
4. **Démarrer le broker** (`docker compose up -d --wait`), puis lancer les tests MQTT de l'Edge et de l'évaluateur.
5. **Lire**, dans cet ordre :
   - `docs/DECISION_LOG.md`, au moins les sections S à AB ;
   - `reports/J2.5.2_F_RAPPORT.md` ;
   - `reports/J2.5.2_E_RAPPORT.md` ;
   - `docs/edge.md` ;
   - `docs/simulateur.md`.
6. **Faire un essai court hors ligne**, sans broker (README, « Évaluation d'un scénario ») :

   ```powershell
   .venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --speed 1000 --scenario scenarios/sc-technique.json
   .venv\Scripts\python -m edge --instance test --input-jsonl runs/<run_id>.messages.jsonl
   .venv\Scripts\python -m evaluator --ground-truth runs/<run_id>.scenario.json --edge-run runs/edge-test/<edge_run_id>
   ```

   Le verdict attendu est `passed` (code de sortie 0) : 8 événements observés sur 8, contrôles du run 4 sur 4. Résultat vérifié le 2026-12-22 [M].
7. **Ouvrir J2.5.3** seulement **après la validation et la clôture de la PR #26**, par un cadrage écrit, soumis à validation avant tout code (§ 12 et § 13). L'anomalie A1 (§ 8.1) doit être corrigée et testée avant toute sortie vers Kafka.

## 12. J2.5.3 : Edge → Kafka (prévu, non commencé)

Aucun choix technique n'est fait pour Kafka : version, client Python, déploiement local, topics, enveloppe, garanties de livraison.

Deux conditions préalables viennent de la revue de la PR #26 :
- J2.5.3 ne commence qu'après la validation et la clôture de cette PR ;
- l'anomalie A1 (§ 8.1) doit être corrigée et testée avant toute intégration d'une sortie vers Kafka.

Ce qui est **déjà décidé ou recommandé** par le journal et le rapport F (§ 16) :

1. **D177 d'abord**, avant toute sortie vers Kafka : rejet `test_flow_on_production` sur l'instance de production, à l'étape E3, avec tests ; Edge 0.5.0. *Décidé.*
2. **L'instance de test ne publie jamais vers Kafka** (D172). Un Kafka de test distinct demanderait une décision explicite. *Décidé, pour le principe.*
3. **Questions à trancher avant d'écrire la sortie** :
   - Q6 : topics Kafka (validés, rejets, contrôle) ;
   - Q8 : envoi des flux Synthetic et de scénario vers Kafka ; la racine de test ne va jamais au Kafka de production (D70, point 4) ;
   - E-Q22 : forme définitive de l'enveloppe.

   *Ouvertes.*
4. **Questions liées, qui touchent la conception de Bronze** :
   - E-Q18 : destination des doublons et des collisions ;
   - E-Q15 : persistance de l'état de l'Edge ;
   - E-Q17 : seuils temporels ;
   - Q7 : transport du manifeste et de la vérité terrain.

   *Ouvertes.*
5. **Accusé MQTT** : il n'est envoyé qu'après l'écriture durable (D159). Comment l'articuler avec la confirmation de Kafka est une question de conception à traiter dans le cadrage. *Ouverte.*
6. **Campagnes de robustesse** : facultatives, et chacune sur autorisation explicite.
   - R1(a) étendue : retenue des accusés dans le relais.
   - R1(b) : redémarrage du broker.

## 13. Consignes au prochain développeur

- **Travailler par jalons** : cadrage, validation, implémentation, rapport, validation. Ne jamais anticiper le jalon suivant.
- **Le journal fait foi.** Toute décision nouvelle y est inscrite, sans réécrire les anciennes, et la borne du test des identifiants est relevée dans la même modification.
- **Ne jamais modifier** :
  - `data/raw/` ;
  - les références de non-régression (`tests/reference/`) ;
  - le contrat 2.0.0 sans une décision explicite.
- **Expériences** : publier sur la racine de test seulement (`smart-hospital-test/`), avec un identifiant client unique, puis **purger les sessions persistantes de test** (procédure dans `edge/README.md`). Ne jamais utiliser l'identifiant `smart-hospital-edge` pour un essai.
- **Broker partagé** : ne pas le redémarrer, le recréer ni le reconfigurer sans accord. Contrôle de son état :

  ```bash
  docker inspect smart-hospital-dev-mosquitto-1 --format '{{.Id}} {{.State.StartedAt}} {{.RestartCount}} {{.State.Health.Status}}'
  ```

  Sous Git Bash : `cmd.exe` interprète mal les guillemets simples.
- **WSL** : aucune commande `git`, ni `docker compose`, ni aucun des 5 tests qui pilotent Docker.
- **Aucune règle clinique** (D39, D149) : l'Edge et Silver ne rejettent ni ne corrigent une valeur physiologique.
- **Résultats** : ne jamais déclarer un test réussi sans l'avoir exécuté ; distinguer mesuré, hérité et non vérifié dans les rapports.
- **Secrets** : aucun dans les fichiers ni dans les journaux. Le broker local est anonyme et lié à 127.0.0.1 : ne jamais l'exposer.

## 14. Référence Git

État relevé le 2026-12-22, après le push de la branche et l'ouverture de la PR #26 :

| Élément | Valeur |
|---|---|
| Dépôt distant | `origin` = `https://github.com/smart-hospital-team/smart-hospital-iot-edge-cloud.git` |
| Branche locale | `feature/iot-simulator-evolution` [M] |
| Branche distante | `origin/feature/iot-simulator-evolution`, configurée comme branche amont ; aucun commit d'écart avec la branche locale [M] |
| Commit de passation | `6f9a93e`, « chore(project): close J2.5.2 and prepare handover » ; son parent est `c4e15dd`, « feat(simulator): add replay patient selection » [M] |
| Pull Request | **#26**, de `feature/iot-simulator-evolution` vers `main` : https://github.com/smart-hospital-team/smart-hospital-iot-edge-cloud/pull/26. **Ouverte, merge non effectué** à la date de cette mise à jour. C'est l'état communiqué par le porteur du projet ; il n'a pas été vérifié depuis le poste, faute de client GitHub [NV] |
| Contenu de la PR, au commit `6f9a93e` | 2 commits (`c4e15dd`, `6f9a93e`) ; 160 fichiers par rapport à `main` (140 ajoutés, 20 modifiés) [M] |
| `main` | `bb769f8` (merge de la PR #25), égal à `origin/main` au dernier fetch local (2026-12-22) ; la branche de la PR a 2 commits d'avance et aucun de retard [M] |
| Revue technique de la PR | **approuvée avec réserves** ; constats A1 à A6 (§ 8.1, § 8.2) |
| Mise à jour documentaire post-revue | cette mise à jour (A2, A6, réserve des tests Docker, A1 à A5 documentés) est postérieure à `6f9a93e`. Le porteur du projet doit la commiter et la pousser sur la branche de la PR avant le merge |

Le merge de la PR #26 est décidé et réalisé par le porteur du projet. Aucun commit de merge ni aucune date de fusion ne sont connus à la date de cette mise à jour. Après le merge, la référence de la reprise devient `main`.

**Constats antérieurs, datés** (2026-12-22, avant le commit de passation) :
- la branche n'avait pas encore de branche amont et n'avait jamais été poussée ;
- le travail réalisé depuis J2.4.2 n'était pas commité.

Il a depuis été commité dans `6f9a93e`, puis poussé. Le détail de cet état antérieur figure dans `reports/FINAL_HANDOVER_AUDIT.md`, § 8 à § 12 : c'est un instantané historique, qui n'est pas mis à jour.
