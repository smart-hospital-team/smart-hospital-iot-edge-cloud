# Audit final de passation : clôture de J2.5.2

**Date** : 2026-12-22
**Dépôt** : `D:\BigData\smart-hospital`, branche `feature/iot-simulator-evolution`, HEAD `c4e15dd`
**Objet** : clôture documentaire de J2.5.2, création de `HANDOVER.md`, derniers tests de non-régression, audit Git, sans commit.

Chaque affirmation est qualifiée :
- **[M]** : mesuré pendant cette mission ;
- **[H]** : hérité d'un rapport antérieur ;
- **[D]** : constat documentaire, relu dans les fichiers ;
- **[Hyp]** : hypothèse ;
- **[NV]** : non vérifié.

---

## 1. Résumé

| Élément | Résultat |
|---|---|
| Clôture de J2.5.2 | inscrite au journal, note **AB.2**, sans numéro D : **VALIDÉ AVEC RÉSERVES** [M] |
| Rapport F | 2 cellules précisées : R1(a) **partiellement** levée (PUBACK perdu non vérifié), R5 limitée aux vitesses 1.0 et 10 [M] |
| README | statut de J2.5.2 mis à jour ; section de clôture ajoutée ; intitulé « simulateur 0.9.0 » corrigé en 0.10.0 [M] |
| `HANDOVER.md` | créé à la racine, 14 sections [M] |
| Tests par défaut | Windows et Linux : **0 échec** sur les trois suites [M] |
| Tests MQTT non destructifs | **0 échec** sous Windows et sous Linux ; broker jamais redémarré [M] |
| Edge de bout en bout | réussi : 54 353 messages, 0 rejet, 0 doublon [M] |
| Journal | D01 à D177 continus, lignes de décision identiques octet pour octet ; borne du test inchangée (`range(1, 178)`) [M] |
| Versions | inchangées : simulateur 0.10.0, générateur 1.0.0, contrat 2.0.0, Edge 0.4.0, évaluateur 0.2.0 [M] |
| Git | aucun commit, push, merge, rebase, reset, checkout, switch ni stash ; rien d'indexé [M] |
| J2.5.3 | **non commencé** [M] |

## 2. Modifications documentaires

| Fichier | Modification | Contrôle |
|---|---|---|
| `reports/J2.5.2_F_RAPPORT.md` (non suivi) | **B1.** § 1, ligne « F6, réserves » : R1(a) **partiellement** levée (coupure de 5 s testée et réussie, PUBACK perdu non vérifié), R4 levée par décision (D177, implémentation en J2.5.3), R5 levée pour les **seules** vitesses 1.0 et 10. § 9, colonne « État après F » de R1(a) : « **partiellement levée** ». Le § 13 (« R1(a), partielle ») et la ligne R5 du § 9 étaient déjà exacts : inchangés | diff : 2 lignes remplacées, rien d'autre [M] |
| `docs/DECISION_LOG.md` | **B2.** Note **AB.2 « Clôture de J2.5.2 »**, ajoutée en fin de fichier. Elle consigne le verdict, la table des rapports (cadrage, A, B, B-MQTT, C, D, E, F), les 9 réserves, les versions, la mention « J2.5.3 non commencé », et rappelle l'absence de numéro D. En-tête : « Dernière mise à jour » remplacée, ligne « Historique » ajoutée | diff : 1 ligne remplacée (« Dernière mise à jour »), 34 ajoutées (ligne « Historique » et note AB.2) ; 177 lignes D identiques ; test du journal : 16 tests OK [M] |
| `README.md` | **B3.** Ligne J2.5.2 du tableau d'état : « clôturé, validé avec réserves » à la place de « clôture proposée, en attente de validation ». Section « Clôture de J2.5.2 » ajoutée : versions, périmètre, réserves, prochaine étape J2.5.3 non commencée, renvoi à `HANDOVER.md`. Intitulé « Fonctionnalités et état (simulateur 0.9.0) » corrigé en **0.10.0** : il était périmé depuis J2.5.2-D | diff : 2 lignes remplacées (statut de J2.5.2, intitulé), 10 ajoutées (section de clôture) ; Kafka et le Medallion ne sont **pas** présentés comme implémentés [M] |
| `HANDOVER.md` (nouveau) | **C.** Document de passation | § 3 |
| `reports/FINAL_HANDOVER_AUDIT.md` (nouveau) | **F.** Ce rapport | — |

Contrôles communs aux quatre documents [M] :
- chaque chemin cité dans `HANDOVER.md`, dans AB.2 et dans la section de clôture du README existe ;
- fins de ligne LF, aucun espace final ;
- `git diff --check` propre.

## 3. HANDOVER.md

Les 14 sections demandées sont présentes :

| § | Contenu |
|---|---|
| 1 | Présentation ; architecture cible ; provenance des données à confirmer (D40) |
| 2 | Tableau des jalons, de J1 à J2.5.3. J2.5.3 non commencé ; Bronze, Silver et Gold non implémentés |
| 3 | Versions et emplacement dans le code |
| 4 | Architecture actuelle : Simulator → Mosquitto → Edge → JSONL, instances de production et de test, topics, sorties. Architecture cible **marquée non implémentée** |
| 5 | Catalogue : 6 familles et 38 identifiants. Distinction entre naturel, injectable, injection implémentée, détection Edge et Silver futur. Q-01, Q-03 et Q-04 : seules données injectables, en Synthetic seulement. Renvoi aux rapports E et F |
| 6 | Edge 0.4.0, fonction par fonction, avec ses fichiers de code ; D177 **non implémentée** |
| 7 | Journal : D01 à D177, conventions, borne du test, carte des sections |
| 8 | Réserves : R1(a) PUBACK, R1(b), R2, R5, R6, R3, D177, Silver, questions ouvertes, tests Docker non revérifiés, limites de l'Edge |
| 9 | Environnement et installation. Seules les commandes du README et du rapport J2.4.5-A sont reprises |
| 10 | Commandes de test et derniers résultats ([M] et [H] distingués) |
| 11 | Procédure de reprise, en 7 étapes |
| 12 | J2.5.3 prévu. Ce qui est décidé et ce qui reste ouvert, **sans choix technique imposé** |
| 13 | Consignes au prochain développeur |
| 14 | Référence Git |

## 4. Versions

Relevées dans le code [M] :

| Composant | Version | Source |
|---|---|---|
| Simulateur | 0.10.0 | `simulator/__init__.py`, `SIMULATOR_VERSION` |
| Générateur Synthetic | 1.0.0 | `simulator/synthetic.py`, `GENERATOR_VERSION` |
| Contrat JSON | 2.0.0 | `simulator/contract.py`, `SCHEMA_VERSION` ; `schemas/vital_signs_v2.schema.json` |
| Edge | 0.4.0 | `edge/__init__.py`, `EDGE_VERSION` |
| Évaluateur | 0.2.0 | `evaluator/__init__.py`, `EVALUATOR_VERSION` |
| Mosquitto | 2.0.23 | `docker inspect` ; `compose.yaml` (digest) |

Aucune version n'a été modifiée par cette mission [M].

## 5. Tests exécutés

Environnement [M] :
- Windows 11, Python 3.12.7 (`.venv`) ;
- Linux WSL2 (noyau 6.18.58.1-microsoft-standard-WSL2), Python 3.12.7 (`~/.venvs/smart-hospital`) ;
- broker `smart-hospital-dev-mosquitto-1`, Mosquitto 2.0.23.

Les suites ont été lancées une à une, après les modifications documentaires B1 à B3. Aucune variable d'intégration n'était posée pour les suites par défaut.

| Suite | Résultat | Réussis | Échecs | Ignorés | Environnement | Nature |
|---|---|---|---|---|---|---|
| Simulateur, par défaut (`discover -s tests`) | OK, 497 tests, 218,9 s | 478 | 0 | 19 | Windows | [M] |
| Edge, par défaut (`discover -s edge/tests -t .`) | OK, 165 tests | 149 | 0 | 16 | Windows | [M] |
| Évaluateur, par défaut (`discover -s evaluator/tests -t .`) | OK, 37 tests | 36 | 0 | 1 | Windows | [M] |
| Simulateur, par défaut | OK, 497 tests, 173,6 s | 479 | 0 | 18 | Linux | [M] |
| Edge, par défaut | OK, 165 tests | 149 | 0 | 16 | Linux | [M] |
| Évaluateur, par défaut | OK, 37 tests | 36 | 0 | 1 | Linux | [M] |
| MQTT : `evaluator.tests.test_mqtt_chain`, `edge.tests.test_mqtt_test_instance`, `edge.tests.test_mqtt_integration` | OK, 13 tests, 74,5 s | 12 | 0 | 1 (corpus JSONL absent, `EDGE_JSONL_CORPUS`) | Windows, broker réel | [M] |
| MQTT simulateur : les 13 tests qui ne pilotent pas Docker | OK, 13 tests, 212,3 s | 12 | 0 | 1 (M-09, POSIX seulement) | Windows, broker réel | [M] |
| MQTT simulateur : les 13 mêmes tests | OK, 13 tests, 186,8 s | 13 | 0 | 0 | Linux, broker réel | [M] |
| Edge de bout en bout (`edge.tests.test_mqtt_e2e`, vitesse 1.0, topics de production) | OK, 1 test, 484,5 s | 1 | 0 | 0 | Windows, broker réel, lancé seul | [M] |
| Procédure de reprise, étape 6 : simulateur, Edge de test hors ligne, évaluateur (`sc-technique.json`, 3 patients, graine 42) | `passed`, code 0 | 8 événements observés sur 8 | 0 | — | Windows, sans broker ; sorties dans le répertoire temporaire de la session | [M] |

Mêmes nombres qu'en J2.5.2-D [H] : simulateur 497, 478 réussis sous Windows et 479 sous Linux ; Edge 165, 149 réussis ; évaluateur 37, 36 réussis.

**Sélection des 13 tests d'intégration du simulateur** : discover sur `test_mqtt_integration.py`, avec ces filtres `-k` :

```
-k BrokerConnectionTest -k PublishReceiveTest -k ShortReplayTest -k test_connection_refused
-k test_silent_server_hits_connect_timeout -k FullReplayTest -k HybridReplayTest -k SyntheticOnlyTest
-k LoopReplayTest -k InfiniteLoopSignalTest -k InfiniteLoopSigtermTest
```

Mesures principales des tests d'intégration du simulateur [M] :

| Test | Windows | Linux |
|---|---|---|
| Rejeu complet, vitesse 100 | 25 493 acquittés ; 0 octet différent, 0 doublon | idem |
| M-03 Hybrid 53 + 7 | 25 493 Replay + 3 367 Synthetic ; 0 doublon | idem |
| M-08 Synthetic seul, 7 patients, graine 42 | 3 367 messages identiques à la référence JSONL | idem |
| M-01 deux passages | 50 986 reçus | idem |
| M-05 boucle infinie et vrai signal | SIGBREAK ; 601 ticks ; 31 853 uniques | SIGINT ; 600 ticks ; 31 800 uniques |
| M-09 SIGTERM externe | ignoré (POSIX seulement) | réussi : 1 400 acquittés, code 0, latence 0,03 s |

Mesures du test de bout en bout [M] :
- Replay complet (25 493 messages) et Hybrid 53 + 7 (28 860) publiés en même temps, à la vitesse 1.0 ;
- 54 353 messages reçus, traités, écrits et acquittés ; 0 rejet ; 0 doublon ; 0 erreur d'écriture ;
- latence entre envoi et réception : p50 53,8 ms, p99 236,6 ms ;
- mémoire de l'Edge : pic de 60,1 Mo ; 6 964 `fsync` ;
- mêmes volumes qu'en J2.5.1-C (54 353 réceptions) [H].

**Observation** [M] : la sortie du test de bout en bout contient deux `ResourceWarning` (« unclosed file »), émis au nettoyage du test. Cause probable : les tubes `stdout` et `stderr` du processus Edge lancé par le test ne sont pas fermés [Hyp]. C'est une question d'hygiène du test, sans effet sur le résultat ni sur le code de l'Edge ; aucun rapport antérieur ne la mentionne. Elle n'est pas corrigée ici (hors périmètre).

**État après les tests** [M] :
- broker : même Id `d8b71eea…`, `StartedAt` 2026-12-21T06:54:55.41Z, 0 redémarrage, healthy ;
- compteurs `$SYS` : `clients/connected` 0, `clients/disconnected` 0 (aucune session persistante laissée), `store/messages/count` 51, comme en F5 ;
- aucun processus Python résiduel, aucun verrou `runs/*.lock` ;
- données et références : empreintes SHA-256 des 14 fichiers de `data/`, `schemas/`, `tests/reference/` et `scenarios/` **identiques** à celles du début de mission ; aucun diff git sur `schemas/`, `data/` et `tests/reference/`.

## 6. Tests non exécutés et raisons

| Test | Raison | Dernière exécution | Nature |
|---|---|---|---|
| 5 tests d'intégration du simulateur qui pilotent Docker : `BrokerUnavailableTest.test_broker_stopped_at_start`, `BrokerRestartTest`, `LoopBrokerRestartTest` (M-02), `AccumulationProtectionTest` (M-06, ×2) | ils arrêtent ou redémarrent le broker, ce que le brief interdit | J2.4.4-D, simulateur **0.7.0**, Windows, 16 sur 16 [H] | **non vérifiés sur le simulateur 0.10.0** [NV] : le simulateur a changé depuis (J2.5.2-A, B et D) |
| Ces 5 tests sous Linux | interdits depuis WSL (D138) | — | — |
| Tests MQTT de l'Edge et de l'évaluateur sous Linux | hors de la procédure validée : sous Linux, seuls les tests d'intégration du simulateur ont été validés (J2.4.5) | J2.5.2-D : 2 tests MQTT de l'évaluateur et de l'Edge réussis sous Linux [H] | [H] |
| `CorpusTest.test_corpus_through_real_broker` | ignoré par conception : corpus JSONL absent (`EDGE_JSONL_CORPUS`) | J2.5.2-C : ignoré pour la même raison [H] | — |
| Campagnes R1(a) étendue (PUBACK perdu) et R1(b) (redémarrage du broker) | non autorisées dans cette mission | jamais exécutées | [NV] |
| Edge de bout en bout sous Linux | non prévu ; sa durée est d'environ 9 min | jamais exécuté sous Linux | [NV] |

## 7. Réserves

Elles sont consignées au journal (note AB.2) et dans `HANDOVER.md`, § 8. Aucune n'est levée par cette mission.

1. **R1(a), partielle** : coupure de 5 s testée et réussie [H] ; renvoi après PUBACK perdu non vérifié [NV].
2. **R1(b)** : redémarrage du broker pendant une campagne, non couvert.
3. **R2** : run interrompu brutalement, non évaluable.
4. **R5** : vitesses validées : 1.0 et 10 seulement [H].
5. **R6** : évaluateur non mesuré au-delà de 28 860 événements.
6. **R3** : purge des sessions de test documentée ; elle reste une discipline.
7. **D177** : décidée, non implémentée (J2.5.3).
8. **Silver** : aucun seuil ; corpus non annoté ; éléments reportés par D176.
9. **Questions ouvertes** : E-Q15, E-Q17, E-Q18, E-Q20 (partie restante), E-Q22, E-Q23, E-Q24 ; Q6, Q7, Q8.
10. **Nouveau constat** : les 5 tests du simulateur qui pilotent Docker ne sont pas vérifiés sur la version 0.10.0 (§ 6). Ce point n'avait pas été signalé comme réserve dans les rapports A à F.

## 8. Fichiers modifiés et ajoutés

État relevé par `git status --short` après la rédaction de ce rapport : **81 entrées**, contre 79 au début de la mission. Les deux entrées nouvelles sont `?? HANDOVER.md` et `?? reports/FINAL_HANDOVER_AUDIT.md` ; les 79 entrées initiales sont inchangées dans la liste.

**Fichiers suivis modifiés** (20 ; `git diff --stat` : 20 files changed, 2713 insertions(+), 304 deletions(-) ; au début de la mission : +2669 et −304. L'écart, +44 lignes, vient de `README.md` et de `docs/DECISION_LOG.md`) [M] :

| Répertoire | Fichiers |
|---|---|
| racine | `README.md` |
| `docs/` | `DECISION_LOG.md`, `J2.4_ARCHITECTURE_CIBLE.md`, `J2.4_CAHIER_DES_CHARGES.md`, `J2.4_PLAN_DE_TEST.md`, `contrat_json_v2.md`, `mosquitto.md`, `simulateur.md` |
| `reports/` | `J2.4.2_CADRAGE.md` |
| `simulator/` | `__init__.py`, `cli.py`, `config.py`, `contract.py`, `manifest.py`, `reference.py`, `replay.py` |
| `tests/` | `integration/test_mqtt_integration.py`, `test_cli_loop.py`, `test_cli_selection.py`, `test_contract_v1.py` |

Cette mission n'a modifié que `README.md` et `docs/DECISION_LOG.md`. Les 18 autres fichiers portent les modifications des jalons J2.4.3 à J2.5.2, préservées [M].

**Fichiers nouveaux, non suivis** (120, dont les 2 créés par cette mission) [M] :

| Répertoire | Nombre | Fichiers |
|---|---|---|
| racine | 1 | `HANDOVER.md` (cette mission) |
| `docs/` | 2 | `edge.md`, `generateur_synthetic.md` |
| `edge/` | 20 | `README.md`, `__init__.py`, `__main__.py`, `checker.py`, `cli.py`, `config.py`, `decoder.py`, `deduplication.py`, `identity.py`, `measures.py`, `models.py`, `mqtt_config.py`, `offline.py`, `outputs.py`, `processor.py`, `requirements.txt`, `sequence_tracker.py`, `subscriber.py`, `topics.py`, `validator.py` |
| `edge/tests/` | 24 | `__init__.py`, `fake_mqtt.py`, `fixtures.py`, `streams.py`, `tcp_proxy.py`, `test_date_time.py`, `test_decoder.py`, `test_decoder_strictness.py`, `test_deduplication.py`, `test_edge_pipeline.py`, `test_instance.py`, `test_jsonl_replay.py`, `test_late_messages.py`, `test_mqtt_config.py`, `test_mqtt_e2e.py`, `test_mqtt_integration.py`, `test_mqtt_test_instance.py`, `test_offline.py`, `test_out_of_order.py`, `test_outputs.py`, `test_sequence_tracker.py`, `test_subscriber.py`, `test_topic_consistency.py`, `test_validator.py` |
| `evaluator/` | 6 | `README.md`, `__init__.py`, `__main__.py`, `cli.py`, `evaluate.py`, `inputs.py` |
| `evaluator/tests/` | 9 | `__init__.py` (vide), `chain.py`, `test_mqtt_chain.py`, `test_offline_chain.py`, `test_unit.py`, `scenarios/c-combined.json`, `scenarios/c-data-combined.json`, `scenarios/c-replay.json`, `scenarios/c-variants.json` |
| `reports/` | 40 | `FINAL_HANDOVER_AUDIT.md` (cette mission) ; `J2.4.2_VALIDATION.md` ; J2.4.3 : `A_CALIBRATION`, `B_CADRAGE`, `B_VALIDATION`, `CADRAGE`, `C_CADRAGE`, `C_VALIDATION`, `D_CADRAGE`, `MQTT_VALIDATION`, `VALIDATION` ; J2.4.4 : `A_VALIDATION`, `B_VALIDATION`, `CADRAGE`, `C_VALIDATION`, `D_VALIDATION`, `VALIDATION` ; J2.4.5 : `A_VALIDATION`, `B1_B2_VALIDATION`, `B3_VALIDATION`, `B4_VALIDATION`, `B5_VALIDATION`, `B6_VALIDATION`, `CADRAGE`, `C_VALIDATION`, `D_CLOTURE` ; `J2.5_ANOMALIES_AUDIT.md`, `J2.5.0_CADRAGE_ANOMALIES.md` ; J2.5.1 : `B_RAPPORT`, `CADRAGE_EDGE`, `C_RAPPORT`, `D_RAPPORT` ; J2.5.2 : `A_RAPPORT`, `B_MQTT_RAPPORT`, `B_RAPPORT`, `CADRAGE_ANOMALIES`, `C_RAPPORT`, `D_RAPPORT`, `E_RAPPORT`, `F_RAPPORT` (tous en `.md`, préfixe `J2.4.3_`, `J2.4.4_`, etc.) |
| `scenarios/` | 3 | `minimal.json`, `sc-donnees.json`, `sc-technique.json` |
| `scripts/` | 1 | `calibrate_synthetic.py` |
| `simulator/` | 4 | `scenario.py`, `scenario_data.py`, `scenario_publisher.py`, `synthetic.py` |
| `tests/` | 10 | `test_cli_hybrid.py`, `test_cli_scenario.py`, `test_cli_signals.py`, `test_cli_synthetic.py`, `test_hybrid_runner.py`, `test_scenario.py`, `test_scenario_data.py`, `test_scenario_injections.py`, `test_synthetic.py`, `test_synthetic_runner.py` |

**Fichiers supprimés** : aucun (`git ls-files --deleted` vide) [M].
**Fichiers indexés** : aucun (`git diff --cached --stat` vide) [M].
**Taille** : les 119 fichiers non suivis avant ce rapport font 1,83 Mo au total [M].
**Secrets** : aucun. Seul résultat de la recherche : le **nom** de variable `SMART_HOSPITAL_EDGE_MQTT_PASSWORD` (`edge/mqtt_config.py`, ligne 27), sans valeur [M].

## 9. État Git

| Élément | Valeur | Nature |
|---|---|---|
| Branche | `feature/iot-simulator-evolution` | [M] |
| HEAD | `c4e15dd06194823a6387246d172e41759a1c6549`, « feat(simulator): add replay patient selection », 2026-12-20 15:32:12 +0000 | [M] |
| Amont | **aucun** (« no upstream configured ») : la branche n'a jamais été poussée | [M] |
| `main` local | `bb769f8`, égal à `origin/main` local | [M] |
| Écart avec `main` | `main...HEAD` : 0 commit derrière, 1 devant (`c4e15dd`) | [M] |
| Synchronisation avec le dépôt distant | dernier fetch le 2026-12-19 ; aucun fetch dans cette mission : l'état distant actuel n'est **pas vérifié** | [NV] |
| Stash | aucun | [M] |
| `git diff --check` | propre | [M] |
| Ignorés présents | `.venv/`, `data/raw/`, `runs/`, `__pycache__/` (8 répertoires) | [M] |

## 10. Fichiers à committer

**À inclure** : les 20 fichiers suivis modifiés et les 120 fichiers nouveaux du § 8, soit **140 fichiers**. Ce sont tous des livrables du projet : code, tests, schémas inchangés, scénarios, documents et rapports.

**À exclure**. Tous sont déjà ignorés par `.gitignore` ; ne pas forcer leur ajout :
- `.venv/` ;
- `data/raw/` : données sources, jamais versionnées ;
- `runs/` : sorties des runs ;
- les `__pycache__/` ;
- le répertoire temporaire de la session : hors dépôt, non concerné.

`git add` sélectif proposé (**non exécuté**). Il nomme les fichiers modifiés et des répertoires dont **tous** les fichiers non ignorés sont à committer ; jamais `git add .` :

```bash
# Fichiers suivis modifiés (20)
git add -- README.md \
  docs/DECISION_LOG.md docs/J2.4_ARCHITECTURE_CIBLE.md docs/J2.4_CAHIER_DES_CHARGES.md docs/J2.4_PLAN_DE_TEST.md \
  docs/contrat_json_v2.md docs/mosquitto.md docs/simulateur.md \
  reports/J2.4.2_CADRAGE.md \
  simulator/__init__.py simulator/cli.py simulator/config.py simulator/contract.py simulator/manifest.py \
  simulator/reference.py simulator/replay.py \
  tests/integration/test_mqtt_integration.py tests/test_cli_loop.py tests/test_cli_selection.py tests/test_contract_v1.py

# Fichiers nouveaux (120)
git add -- HANDOVER.md docs/edge.md docs/generateur_synthetic.md \
  edge/ evaluator/ scenarios/ reports/ \
  scripts/calibrate_synthetic.py \
  simulator/scenario.py simulator/scenario_data.py simulator/scenario_publisher.py simulator/synthetic.py \
  tests/test_cli_hybrid.py tests/test_cli_scenario.py tests/test_cli_signals.py tests/test_cli_synthetic.py \
  tests/test_hybrid_runner.py tests/test_scenario.py tests/test_scenario_data.py tests/test_scenario_injections.py \
  tests/test_synthetic.py tests/test_synthetic_runner.py

# Contrôles avant le commit
git diff --cached --name-only | wc -l      # attendu : 140
git status --short | grep -v '^[AM] '      # attendu : aucune ligne
git diff --cached --check                  # attendu : aucune sortie
```

## 11. Message de commit proposé

Un seul commit, qui porte tout le travail depuis `c4e15dd` (J2.4.3 à J2.5.2). Le découper par jalon reste possible, mais demanderait des `git add` plus fins.

```
chore(project): close J2.5.2 and prepare handover

Simulator 0.10.0 (synthetic generator 1.0.0, JSON contract 2.0.0 unchanged):
- synthetic and hybrid modes, POSIX stop handling
- scenario engine: technical injections (drop, duplicate, delay, reorder,
  alter S-01..S-08) and synthetic data anomalies (Q-01, Q-03, Q-04)

Edge 0.4.0 (new): strict contract validation, deduplication, sequence
tracking, MQTT QoS 1 ingestion with ack after durable write, test
instance, offline JSONL replay. No Kafka output.

Evaluator 0.2.0 (new): scenario ground truth vs test Edge outputs.

Docs: decision log D01-D177 with J2.5.2 closure note AB.2, HANDOVER.md,
milestone reports J2.4.2 to J2.5.2, FINAL_HANDOVER_AUDIT.md.

J2.5.2 closed, validated with reservations. J2.5.3 (Edge -> Kafka) not started.
```

## 12. Push et Pull Request : instructions manuelles

Ces commandes sont à exécuter **par le porteur du projet**. Aucune ne l'a été.

```bash
# 1. Vérifier l'état distant avant de pousser (non vérifié depuis le 2026-12-19)
git fetch origin
git log --oneline main..origin/main        # si non vide, main a avancé : décider d'un rebase ou d'un merge avant la PR

# 2. Premier push de la branche, avec création de l'amont
git push -u origin feature/iot-simulator-evolution

# 3. Pull Request vers main (GitHub CLI), ou depuis l'interface web
gh pr create --base main --head feature/iot-simulator-evolution \
  --title "J2.4.3 to J2.5.2: synthetic/hybrid simulator, minimal Edge, scenario engine and handover"
```

La PR contiendra **2 commits** : `c4e15dd` (sélection des patients Replay, pas encore dans `main`) et le commit de passation. Le corps de la PR peut reprendre le § 1 de ce rapport et renvoyer à `HANDOVER.md`.

## 13. Prochaine étape : J2.5.3-A

J2.5.3 (Edge → Kafka) n'est **pas commencé**. Sa première étape devrait être un **cadrage** écrit, soumis à validation avant tout code. Points d'entrée, détaillés dans `HANDOVER.md`, § 12 [D] :

1. **D177 à implémenter en premier** : rejet `test_flow_on_production` sur l'instance de production, avec tests ; Edge 0.5.0. C'est un préalable à toute sortie vers Kafka.
2. **Arbitrages à rendre avant d'écrire la sortie** : Q6 (topics Kafka), Q8 (flux Synthetic et de scénario), E-Q22 (enveloppe).
3. **Contrainte déjà décidée** : l'instance de test ne publie jamais vers Kafka (D172).
4. **Points de conception** : articuler l'accusé MQTT après écriture durable (D159) avec la confirmation de Kafka ; E-Q15, E-Q17, E-Q18 et Q7 pour Bronze.
5. **Campagnes facultatives**, chacune sur autorisation : R1(a) étendue, R1(b), et les 5 tests Docker sur le simulateur 0.10.0.
