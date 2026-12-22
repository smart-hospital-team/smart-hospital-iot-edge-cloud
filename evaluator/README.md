# Évaluateur des scénarios d'anomalies (J2.5.2-C ; données : J2.5.2-D)

| | |
|---|---|
| **Composant** | `evaluator/`, version `0.2.0` (`EVALUATOR_VERSION` ; 0.1.0 en J2.5.2-C), rapport `evaluation_format: 1` |
| **Décisions** | D173 (évaluateur, arbitrage A-10 du cadrage J2.5.2), D175 (événements de données, évolution additive), D172 (instance de test de l'Edge) |
| **Dépendances** | bibliothèque standard seulement ; aucun import de `simulator/` ni d'`edge/` (vérifié par test) |

## Rôle

L'évaluateur confronte deux sources :
- la **vérité terrain** d'un run du simulateur avec scénario, `runs/<run_id>.scenario.json` (D144, D163, D169), qui dit ce qui a été injecté et ce qui est attendu ;
- les **sorties d'un run de l'instance de test de l'Edge** (D172), `runs/edge-test/<edge_run_id>/`, qui disent ce que l'Edge a réellement observé.

Pour chaque événement de la vérité terrain, il rend un verdict, avec une justification et les lignes de l'Edge qui le fondent. Il ne lit que des fichiers, ne modifie jamais ses entrées, et écrit un rapport distinct.

```
python -m evaluator --ground-truth runs/<run_id>.scenario.json --edge-run runs/edge-test/<edge_run_id> \
    [--output rapport.json]
```

Une ligne de résumé est toujours écrite sur la sortie standard, par exemple :

```
evaluation verdict=passed status=complete events=8 observed=8 not_observed=0 not_detectable=0 run_checks=4/4
```

| Code | Verdict | Sens |
|---|---|---|
| 0 | `passed` | évaluation complète, sans aucun écart |
| 1 | `failed` | évaluation complète, avec au moins un attendu non observé ou une détection inexpliquée |
| 2 | `not_evaluable` | précondition bloquante, entrée illisible, ou fichier `--output` existant (jamais remplacé) |
| 3 | `inconclusive` | évaluation partielle : run interrompu ou limité, run de l'Edge non terminé |

## Chaîne complète

Hors ligne, sans broker :

```
python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --speed 1000 \
    --scenario scenarios/sc-technique.json --runs-dir runs
python -m edge --instance test --input-jsonl runs/<run_id>.messages.jsonl
python -m evaluator --ground-truth runs/<run_id>.scenario.json --edge-run runs/edge-test/<edge_run_id>
```

Avec le broker réel, démarrer d'abord `python -m edge --instance test`, puis publier le run avec `--output-mode mqtt`. Arrêter l'Edge (Ctrl+C) quand il a reçu toutes les publications (`messages_published` du manifeste), puis évaluer. La session persistante de l'instance de test retient le trafic de test publié pendant ses absences : il faut la purger après une campagne (D172, point 6).

## Préconditions

| Contrôle | Gravité | Échec si |
|---|---|---|
| `ground_truth_format` | bloquante | format autre que 1, ou type autre que `scenario_ground_truth` |
| `ground_truth_final` | bloquante | vérité terrain non finale (`running`). Après un arrêt brutal, les événements postérieurs à sa dernière écriture sont perdus (D163) |
| `ground_truth_invariant` | bloquante | invariant de D147 non vérifié |
| `ground_truth_counters` | bloquante | compteurs différents des événements recomptés, `data_injected` compris (messages dont au moins une mesure a changé) |
| `test_topic_root` | bloquante | racine autre que `smart-hospital-test` (D146) |
| `simulator_manifest` | bloquante | manifeste absent, ou incohérent avec la vérité terrain (`run_id`, SHA-256 du scénario, nom de la vérité terrain) |
| `simulator_run_finished` | bloquante | run `running` : orphelin ou en cours (D103) |
| `simulator_run_complete` | partielle | run non `completed` : interruption, `--max-ticks`, erreur |
| `edge_manifest` | bloquante | manifeste de l'Edge absent ou illisible |
| `edge_test_instance` | bloquante | run de l'instance de production : un scénario ne va jamais en production |
| `edge_run_completed` | partielle | run de l'Edge non `completed` |
| `edge_all_processed` | partielle | réceptions non traitées |
| `data_on_synthetic_only` | bloquante | événement de données sur un appareil absent de `devices.synthetic` de la vérité terrain (D144, D174) |
| `edge_outputs` | partielle (bloquante si une ligne est illisible) | dernière ligne tronquée (arrêt brutal pendant une écriture), ou autre `record_version` |

Une précondition bloquante donne `not_evaluable` : aucun événement n'est évalué. Une précondition partielle donne `partial`, verdict `inconclusive` : les événements sont évalués, mais le run n'est **jamais** présenté comme complet.

## Contrôles par événement

Les attendus sont ceux de la vérité terrain (`expected`, `published`), sans recalcul. Chaque contrôle est de **détection** (ce que l'Edge signale) ou de **cohérence** (ce qui doit être vrai des sorties).

| Action | Contrôles |
|---|---|
| `drop` (T-02, H-05) | cohérence : octets d'origine jamais reçus ; détection : séquence comprise dans un trou observé, ou `not_detectable` si aucun message de l'appareil ne suit |
| `duplicate` (T-01) | cohérence : original accepté une fois ; détection : `copies` réceptions classées `duplicate` |
| `alter` (S-01 à S-08) | détection : un seul rejet des octets altérés, avec le motif attendu, sur le topic d'origine ; cohérence : original jamais reçu ; détection : trou au message suivant, ou `not_detectable` |
| `delay` (T-03), `reorder` (T-04) | cohérence : accepté une fois. **S'il a été dépassé** : détection de `out_of_order` et `recovered_gap`, et du trou ouvert avant lui. **Sinon** : aucun événement d'ordre, verdict `not_detectable` (l'Edge ne signale ce retard que par la latence, sans seuil, D158) |
| message non relâché (arrêt forcé) | comme une perte |

Verdict d'un événement : `not_observed` si un contrôle l'est ; sinon `observed` si une détection l'est ; sinon `not_detectable`.

**Événements de données** (`mechanism: "data"`, Q-01, Q-03, Q-04 ; D174, D175). Ils sont évalués **sans jamais être tenus pour une détection de l'Edge**, qui n'applique aucune règle sur les valeurs (D149). Chacun reçoit deux contrôles :

| Contrôle | Nature | Attendu |
|---|---|---|
| `injected_values_received` | cohérence | le message (run, appareil, séquence) est accepté **exactement une fois**. Ses mesures reçues valent les valeurs injectées (`injected`) pour les signaux visés, et les valeurs d'origine (`original`) pour les signaux qu'aucune donnée ne vise sur ce message : aucune fuite vers un autre signal |
| `edge_detection` | détection | toujours `not_detectable` (D149) ; la qualification relève de Silver |

Le verdict d'un événement de données est donc `not_detectable` quand le flux est conforme, et `not_observed` quand il contredit la vérité terrain. Le bloc additif `layers` sépare les quatre niveaux :

| Couche | Valeurs |
|---|---|
| `injected` | `true` : l'anomalie a été injectée (vérité terrain) |
| `in_stream` | `observed` (valeurs reçues conformes), `not_observed` (flux contraire) ou `not_observable` (une injection technique du même message, perte, altération ou message non relâché, empêche l'observation ; elle est lue dans `combined_with`) |
| `edge` | `not_detectable` |
| `silver` | `to_qualify` |

Un message qu'une injection technique devait empêcher, et qui est néanmoins accepté, donne `not_observed`. Les mesures ne sont décodées que pour les messages visés par des données. Les verdicts des événements techniques sont inchangés depuis 0.1.0.

**Effets combinés.** Ils sont lus dans les sorties, sans hypothèse d'indépendance. Un trou est cherché par inclusion : une perte suivie d'un retard donne un seul trou de deux séquences, que les deux événements citent. Un dépassement est vérifié par le trou réellement ouvert avant le message.

## Contrôles du run

| Contrôle | Attendu |
|---|---|
| `coverage` | chaque séquence construite (`messages_published_per_device`), ni perdue ni altérée, est acceptée **exactement une fois** ; aucune autre |
| `receptions_total` | réceptions attribuées au run, hors renvois MQTT, égales à `messages_published` |
| `publication_order` | messages visés reçus dans l'ordre de publication (`published.order`) |
| `no_unexplained_detection` | toute détection de l'Edge pour le run est expliquée par un événement : trou, événement d'ordre, doublon sans copie injectée ni drapeau DUP, collision, rejet d'un message du run. Sinon, c'est un **faux positif** |

**Attribution.** Les acceptés et les doublons sont rattachés au run par `run_id`. Un rejet l'est par le SHA-256 des octets altérés de la vérité terrain, ou à défaut par le `run_id` de sa charge, si elle se décode. Les autres rejets sont rapportés dans `information`, sans entrer dans le verdict : rejets d'un autre run, ou rejets non attribuables (JSON tronqué, octets non UTF-8). L'instance de test peut en effet recevoir plusieurs runs à la fois. Les renvois MQTT (drapeau DUP) sont comptés à part (`natural_redeliveries`, NC-06).

**Mesures.** La latence des messages retenus et la latence de référence du run sont rapportées dans `measures`, sans jugement (D158), et seulement pour un run MQTT. Hors ligne (`input.latency_meaningful: false`), elles n'ont pas de sens.

## Rapport (`evaluation_format` 1)

| Clé | Contenu |
|---|---|
| `evaluation_format`, `evaluator_version`, `generated_at` | identification |
| `inputs` | vérité terrain, manifeste du simulateur et run de l'Edge : fichiers, SHA-256, statuts, instance, type d'entrée, lignes lues |
| `evaluation_status` | `complete`, `partial` ou `not_evaluable` |
| `verdict` | `passed`, `failed`, `inconclusive` ou `not_evaluable` |
| `preconditions` | `check`, `ok`, `severity`, `detail` |
| `events` | un résultat par événement : `index`, `injection_id`, `catalog_id`, `action`, `variant`, `device_id`, `tick`, `sequence`, `expected`, `verdict`, `checks` (`check`, `kind`, `expected`, `verdict`, `justification`, `evidence` : fichier, ligne, `reception_seq`, statut et détails). Événements de données : en plus, `mechanism`, `signals` et `layers` |
| `run_checks` | les quatre contrôles du run |
| `information` | renvois MQTT, rejets d'autres runs, rejets non attribuables, autres runs présents |
| `measures` | type d'entrée, latences (MQTT seulement) |
| `summary` | événements par verdict, contrôles par verdict, verdicts par identifiant du catalogue, contrôles du run ; `data_events` (nombre, et répartition de `in_stream`) |
| `performance` | durée, lignes lues, pic de mémoire résidente |

## Tests

```
python -m unittest discover -s evaluator/tests -t .
SMART_HOSPITAL_MQTT_IT=1 python -m unittest evaluator.tests.test_mqtt_chain -v      # broker réel déjà démarré
```

| Module | Contenu |
|---|---|
| `test_unit.py` | événements de données (valeurs reçues, contradictions, fuite, valeurs masquées par une injection technique, recomptage de `data_injected`) ; agrégation des verdicts ; inclusion des trous ; lignes tronquées et `record_version` ; `run_id` d'une charge rejetée ; entrées illisibles ; vérité terrain `running` ; **indépendance** (imports limités à la bibliothèque standard, tests compris : ni `simulator` ni `edge`) |
| `test_offline_chain.py` | chaîne réelle hors ligne (simulateur et Edge en sous-processus) : les six scénarios techniques, les neuf variantes (dont S-08), les effets combinés, un run Replay et un run Hybrid. Puis, sur des copies modifiées : réception perdue, doublon manquant, mauvais motif, trou absent, événement d'ordre absent, doublon inexpliqué et renvoi MQTT, ligne tronquée, six préconditions bloquantes. Enfin, des runs réels incomplets : `--max-ticks` (partiel) et arrêt brutal (`not_evaluable`). Entrées inchangées et rapport reproductible. J2.5.2-D : `sc-donnees` (Synthetic et Hybrid), `c-data-combined` ; valeur injectée absente, fuite sur un signal non visé, compteur et appareils de la vérité terrain falsifiés |
| `test_mqtt_chain.py` | **broker réel** (`SMART_HOSPITAL_MQTT_IT=1`) : instances de production et de test de l'Edge en même temps, abonné de contrôle sur `smart-hospital/#`, six runs avec scénario publiés en parallèle à la vitesse 10, dont les deux de données, évaluation de chacun ; la production ne reçoit rien |

Les scénarios de test sont dans `evaluator/tests/scenarios/` (`c-variants`, `c-combined`, `c-replay`, `c-data-combined`). Les scénarios de référence restent dans `scenarios/`.

## Limites

- **Hors couverture** : les reconnexions, les coupures et les redémarrages du broker pendant un scénario ne sont pas évalués.
- Les attendus sont ceux de l'Edge 0.3.0 et 0.4.0 (D169), avec la fenêtre de 256 messages et sans seuil de retard. Un autre paramétrage de l'Edge peut changer les observations, par exemple `unverified` ou `late_message`.
- Une perte ou une altération finale n'est jamais détectable sans le manifeste (contrat 2.0.0, § 12.3).
- La mémoire croît avec le nombre de lignes de l'Edge lues : environ 58 Mo pour 4 798 lignes (mesure du rapport C). Pour 28 860 événements de données : 3,6 s et 219 Mo (rapport D). La recherche du message d'un événement de données parcourt les lignes acceptées de son appareil.
