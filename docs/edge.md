# Edge minimal : architecture, sorties et limites (J2.5.1 ; instance de test : J2.5.2-C)

| | |
|---|---|
| **Statut** | J2.5.1 clôturé le 2026-12-21 ; J2.5.2-C clôturé le 2026-12-22 (note AB.2). **J2.5.3 (2026-12-30)** : correction `A1` (`RecursionError`), implémentation `D177` (Edge `0.5.0`) et sortie **Edge → Kafka** (`Edge 0.6.0`, `D178` à `D180`), validée sur Mosquitto `2.0.23` et Kafka `4.2.2` ([`reports/J2.5.3_VALIDATION.md`](../reports/J2.5.3_VALIDATION.md)). Constats mineurs A3–A5 de la PR #26 : [`HANDOVER.md`](../HANDOVER.md), § 8.2 |
| **Composant** | [`edge/`](../edge/), version `0.6.0` (`EDGE_VERSION`), séparé de `simulator/`, dont il n'importe rien (D151). L'évaluateur des scénarios est un paquet séparé, [`evaluator/`](../evaluator/README.md) (D173) |
| **Contrat consommé** | JSON 2.0.0 ([`contrat_json_v2.md`](contrat_json_v2.md), schéma partagé [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json)) |
| **Décisions** | D150 à D160 (sections T, U et V du journal) ; D172 (section Z) ; D177 (section AB) ; **D178 à D180 (section AC)** |
| **Usage et commandes** | [`edge/README.md`](../edge/README.md) |
| **Rapports** | cadrage [`J2.5.1_CADRAGE_EDGE.md`](../reports/J2.5.1_CADRAGE_EDGE.md) ; [`J2.5.1_B_RAPPORT.md`](../reports/J2.5.1_B_RAPPORT.md) ; [`J2.5.1_C_RAPPORT.md`](../reports/J2.5.1_C_RAPPORT.md) ; clôture [`J2.5.1_D_RAPPORT.md`](../reports/J2.5.1_D_RAPPORT.md) ; cadrage [`J2.5.3_CADRAGE_KAFKA.md`](../reports/J2.5.3_CADRAGE_KAFKA.md) ; validation [`J2.5.3_VALIDATION.md`](../reports/J2.5.3_VALIDATION.md) |

Ce document décrit ce qui est **implémenté et vérifié** en Edge `0.6.0`. Les limites et questions ouvertes restent signalées (§ 7 et § 9).

## 1. Chaîne implémentée

```
Simulateur (python -m simulator) ─MQTT QoS 1─► Mosquitto ─MQTT QoS 1─► Edge (python -m edge) ─► JSONL locaux + Kafka (smart-hospital.vitals.*)
```

L'architecture cible complète est `Simulateur → Mosquitto → Edge → Kafka → Databricks` (D24). Bronze, Silver, Gold et Databricks **ne sont pas encore implémentés**. Les fichiers JSONL locaux restent écrits et synchronisés avant la publication Kafka (`D157`, `D180`).

Flux de test (J2.5.2-C, D172) : un run avec scénario publie sous `smart-hospital-test/` (D146). Seule l'**instance de test** de l'Edge le lit, en MQTT ou hors ligne, sans jamais publier vers Kafka (`D172`, `D178`), et un évaluateur séparé compare ses sorties à la vérité terrain (D173) :

```
Simulateur --scenario ─► Mosquitto (smart-hospital-test/…) ─► Edge --instance test ─► runs/edge-test/… ─┐
Simulateur --scenario ─► runs/<run_id>.messages.jsonl ─► Edge --instance test --input-jsonl ─────────────┤
runs/<run_id>.scenario.json (vérité terrain) ──────────────────────────────────────────────────────────────┴─► python -m evaluator
```

## 2. Responsabilités de l'Edge

| N° | Responsabilité | Où | Décisions |
|---|---|---|---|
| 1 | Réception MQTT : abonnement au seul topic de l'instance (production : `smart-hospital/v2/devices/+/vitals` ; test : `smart-hospital-test/v2/devices/+/vitals`), QoS 1, session persistante, accusé manuel | `subscriber.py` | D92, D159, D160, D172 |
| 2 | Topic (étape E0) et contrat JSON : version `2.0.0` exacte, puis schéma partagé (Draft 2020-12, `FormatChecker` limité à `uuid`) | `topics.py`, `validator.py` | D93, D150, D152 |
| 3 | Validation stricte : décodage UTF-8 et JSON strict, `NaN` et `Infinity` refusés, clés dupliquées refusées ; motifs revérifiés avec la fin de chaîne ECMA-262 ; dates calendaires réelles | `decoder.py`, `validator.py` | D150, D152, D154 |
| 4 | Cohérence (étape E3) : `device_id` du message égal à celui du topic ; `message_id` égal à l'UUIDv5 de (`run_id`, `device_id`, `sequence`) | `topics.py`, `identity.py` | D42, D153, D155 |
| 5 | Doublons et collisions, par contexte (`run_id`, `device_id`) | `deduplication.py`, `processor.py` | D56, D153, D155 |
| 6 | Séquences : trous, désordre, trous comblés ; aucune perte déclarée | `sequence_tracker.py` | D48, D153, D158 |
| 7 | Informations temporelles : `received_at` (horloge de l'Edge), latence `received_at − sent_time`, `late_message` seulement si un seuil est configuré (désactivé par défaut) | `processor.py`, `subscriber.py` | D153, D158 |
| 8 | Écriture des résultats dans les fichiers JSONL (`flush` + `fsync`) | `outputs.py` | D157, D159 |
| 9 | Publication Kafka par lot (instance de production : `.accepted`, `.rejected`, `.duplicates`, clé `patient_id`, `acks="all"`, idempotence) | `kafka_producer.py` | D32, D178, D179, D180 |
| 10 | Accusé MQTT (PUBACK) **après** l'écriture durable et la confirmation Kafka | `subscriber.py` | D159, D160, D180 |

**Hors de ses responsabilités** :
- aucune règle physiologique ni clinique : une valeur inhabituelle mais conforme est acceptée (D149) ;
- aucune correction des messages ;
- aucune lecture du manifeste du simulateur (D55, Q7).

### 2.1 Contrôles techniques d'un message (`MessageChecker`, sans état)

Les contrôles s'appliquent dans cet ordre. Le premier en échec donne le motif, stable, du rejet.

| Étape | Contrôle | Motif de rejet |
|---|---|---|
| E0 `topic` | topic exactement `smart-hospital/v2/devices/{device_id}/vitals` (instance de production) ; `smart-hospital-test/v2/devices/{device_id}/vitals` (instance de test, D172) | `invalid_topic` |
| E1 `decoding` | octets UTF-8 stricts | `invalid_encoding` |
| | JSON valide, non vide, sans `NaN` ni `Infinity`, imbrication non excessive (`RecursionError` traitée, A1) | `invalid_json` |
| | aucune clé répétée dans un même objet, à tout niveau | `duplicate_json_key` |
| | racine objet | `not_a_json_object` |
| E2 `contract` | `schema_version` présente et égale à `2.0.0` | `unsupported_schema_version` |
| | schéma 2.0.0 (types, champs, `const`, motifs, format `uuid`) | `schema_validation_failed` |
| | motifs sans saut de ligne final (ECMA-262) | `strict_pattern_validation_failed` |
| | `event_time`, `sent_time` : date et heure réelles | `invalid_date_time` |
| E3 `consistency` | `device_id` du message égal à celui du topic | `topic_device_mismatch` |
| | `message_id` égal à l'UUIDv5 de D42 | `message_id_mismatch` |
| | **instance de production uniquement (D177)** : `simulation.speed == 1.0` (`1` ou `1.0`) | `test_flow_on_production` |

### 2.2 Traitement avec état (`EdgeProcessor`)

Pour un message qui a passé tous les contrôles, le traitement dépend de son contexte (`run_id`, `device_id`) :

| Cas | Statut | Effet sur l'état |
|---|---|---|
| séquence jamais acceptée dans le contexte | `accepted`, avec les événements `sequence_gap`, `out_of_order`, `recovered_gap` et `late_message`, cumulables | séquence enregistrée ; octets retenus dans la fenêtre du contexte |
| séquence déjà acceptée, octets identiques ou contenu JSON identique (types compris) | `duplicate` (`identical_bytes` ou `identical_content`) | aucun |
| séquence déjà acceptée, copie retenue sortie de la fenêtre de 256 messages | `duplicate` (`unverified`) | aucun |
| séquence déjà acceptée, contenu différent | `message_id_collision`, avec `differing_fields` | aucun |
| contrôle de `MessageChecker` en échec | `rejected` | aucun |

Grâce au contrôle UUIDv5, un `message_id` désigne un seul triplet (run, appareil, séquence). La couverture des séquences sert donc de mémoire de déduplication pour tout le run. Seule la comparaison des contenus est bornée par la fenêtre.

Un trou reste **ouvert** tant que la séquence manquante n'est pas reçue : il n'y a aucun délai, et aucune perte n'est déclarée (D158).

### 2.3 Instances de production et de test (J2.5.2-C, D172)

| | Production (défaut) | Test (`--instance test`) |
|---|---|---|
| abonnement, fixé | `smart-hospital/v2/devices/+/vitals` (D92) | `smart-hospital-test/v2/devices/+/vitals` (D146) |
| étape E0 | racine de production seulement | racine de test seulement : un topic de production est rejeté (`invalid_topic`) |
| `client_id` par défaut | `smart-hospital-edge` | `smart-hospital-edge-test` ; celui de la production est **refusé** (code 2) |
| sorties par défaut | `runs/edge` | `runs/edge-test` ; `runs/edge` est **refusé** (code 2) |
| E1 à E3, déduplication, séquences, sorties, accusé | identiques, sauf `test_flow_on_production` (D177) | identiques (pas de barrière de vitesse) |
| sortie vers Kafka | active par défaut (`smart-hospital.vitals.*`, désactivable par `--no-kafka`, D178) | **jamais** (D172, D178) |
| rejeu hors ligne (`--input-jsonl`) | refusé (code 2) | permis |

L'instance de production est **inchangée** depuis J2.5.1. Non-régression : 393 442 lignes de sortie identiques à l'octet entre 0.3.0 et 0.4.0, hors `edge_version` (rapport J2.5.2-C).

**Rejeu hors ligne** (`edge/offline.py`, A-06 (b)) : `python -m edge --instance test --input-jsonl runs/<run_id>.messages.jsonl`.
- Chaque ligne du fichier du simulateur est soumise dans l'ordre, octets de la charge utile intacts, y compris une charge altérée, puis écrite dans les mêmes sorties qu'en MQTT.
- Aucune connexion, aucun accusé. `mqtt.dup`, `mqtt.mid` et `mqtt.connection` valent `null`, et `reception_seq` est le numéro de ligne.
- La latence n'a pas de sens hors ligne : le manifeste porte `input.latency_meaningful: false`, et `subscription` vaut `null`.
- Une ligne qui n'a pas la forme d'une ligne du simulateur arrête le rejeu (statut `failed`, code 1).

## 3. Architecture d'exécution

| Fil | Rôle |
|---|---|
| **Thread réseau de paho** (`loop_start`) | connexion, reconnexion, lecture des paquets. Le callback `on_message` ne fait que dater la réception (`received_at`, horloge UTC de l'Edge) et la mettre en file : aucun traitement lourd |
| **Fil de traitement** (`edge-worker`) | prend les réceptions par lots, les traite (`EdgeProcessor`), écrit, synchronise, puis demande les accusés |
| Fil principal (CLI) | attente, gestion des signaux SIGINT, SIGTERM et SIGBREAK (installés dans le fil principal seulement, comme D102), fermeture |

**File bornée.**
- La file entre les deux fils contient au plus 1000 réceptions (`--queue-max`). Si elle est pleine, le thread réseau **attend** (contre-pression) : aucune réception n'est perdue ni acquittée pour autant.
- En pratique, Mosquitto limite à 20 les messages QoS 1 en vol vers un abonné (valeur par défaut, non modifiée par `infra/mosquitto/mosquitto.conf`). La profondeur mesurée n'a jamais dépassé **19**.

**Traitement par lots.**
- Un lot compte au plus 100 réceptions (`--batch-max`). Ses lignes sont écrites, puis chaque fichier touché reçoit `flush` et `os.fsync`, **une fois par lot**.
- Un `fsync` coûte environ 1 ms, pour une ligne comme pour vingt (mesure de C).
- Sur l'instance de production (sauf `--no-kafka`), le lot est ensuite publié vers Kafka (`produce` + `flush` + contrôle de tous les callbacks `on_delivery`, `D180`). En cas d'erreur Kafka (`kafka_error`), l'Edge s'arrête avec le statut `failed` (code 1), **sans aucun PUBACK** : Mosquitto renverra le lot à la session suivante.
- Les PUBACK du lot ne sont demandés qu'**ensuite**, dans l'ordre de réception.

**Accusé sur la connexion d'origine.**
- Chaque réception porte le numéro de la connexion qui l'a reçue (`mqtt.connection`). L'accusé n'est demandé que si cette connexion est encore celle en cours.
- Sinon, il n'est pas envoyé (`acks.skipped_stale_connection`) : le broker renverra le message de lui-même.

**Reconnexion.**
- Elle est automatique, par paho, avec un délai de 1 s doublé à chaque échec et plafonné à 10 s (D74). Elle n'a pas de limite de durée.
- L'Edge se réabonne à chaque connexion. Un même filtre remplace l'abonnement existant : il n'y a qu'un seul consommateur.
- `session_present` est enregistré, et une session perdue par le broker est comptée (`mqtt.session_lost`), mais non compensée.
- La session étant persistante (`clean_session=False`), le broker garde les messages publiés pendant une coupure, puis les remet.

**Erreur d'écriture.**
- Une erreur de `write`, de `flush` ou de `fsync` arrête l'Edge, **sans accusé** pour le lot en cours : statut `failed`, raison `write_error`, code 1.
- Le broker renverra ces messages à la session suivante : vérifié sur le broker réel.
- La fermeture va à son terme même si le disque reste en erreur : tous les fichiers sont fermés. Le manifeste reste alors `running`, faute de pouvoir être réécrit.

## 4. Cycle de vie

| Phase | Comportement |
|---|---|
| Démarrage | création du répertoire neuf `runs/edge/<edge_run_id>/` et des trois fichiers JSONL ; manifeste `running` ; connexion asynchrone. paho retente lui-même la première connexion |
| Connexion initiale | abonnement accordé avec le QoS 1 en `--connect-timeout` secondes (10 par défaut ; `0` = sans limite), sinon statut `failed` (`connect_failed`), code 2. Un abonnement refusé ou rétrogradé donne `failed` |
| Fonctionnement | réception, traitement, écriture, accusé, sans fin, jusqu'à un arrêt demandé ou `--max-messages` |
| Premier signal | vidange de la file (traitement, écriture, accusé), puis `DISCONNECT`, émis après les PUBACK déjà en file, puis fermeture des fichiers ; métriques et manifeste finals |
| Second signal | arrêt après le lot en cours |
| Fin | `completed` (code 0) ; `incomplete` (code 1) si des réceptions n'ont été ni traitées ni acquittées, que le broker renverra ; `failed` (code 1, ou 2 pour `connect_failed`) |
| Plantage | manifeste resté `running`. Les messages écrits mais non acquittés sont renvoyés à la session suivante |
| Redémarrage | nouveau `edge_run_id` et état vide (D156) : un message renvoyé est **accepté de nouveau** dans le nouveau run, avec `mqtt.dup = true` |

## 5. Sorties : `runs/edge/<edge_run_id>/`

`runs/` est exclu de git. Chaque run de l'Edge crée un répertoire **neuf** et n'écrase jamais un run précédent. L'instance de test écrit, par défaut, dans `runs/edge-test/<edge_run_id>/`, avec les mêmes fichiers (D172).

| Fichier | Contenu |
|---|---|
| `accepted.jsonl` | une ligne par réception de statut `accepted` |
| `rejected.jsonl` | une ligne par réception de statut `rejected` |
| `duplicates.jsonl` | une ligne par réception de statut `duplicate` **ou** `message_id_collision` : aucun doublon n'est supprimé |
| `manifest.json` | manifeste **de l'Edge** (`kind: edge_run`), distinct de celui du simulateur (D62) |
| `metrics.json` | compteurs, durées, mémoire |

### 5.1 Lignes JSONL (`record_version` 1)

Une ligne correspond à une réception MQTT et à son résultat. Elle est sérialisée en JSON compact UTF-8 et terminée par `\n`.

| Champ | Type | Sens |
|---|---|---|
| `record_version` | entier | 1 : format **provisoire**, dont la forme définitive relève de J2.5.2 (E-Q22) |
| `edge_run_id` | UUID v4 | run de l'Edge (répertoire de sortie) |
| `edge_version` | chaîne | version de l'Edge (`0.4.0` ; `0.3.0` en J2.5.1) |
| `reception_seq` | entier ≥ 1 | rang de la réception dans le run de l'Edge, à partir du thread réseau. Avec `edge_run_id`, il identifie une réception de façon unique |
| `received_at` | chaîne | instant de réception, horloge UTC de l'Edge, à la microseconde, suffixe `Z` |
| `topic` | chaîne | topic MQTT reçu, tel quel |
| `mqtt` | objet | `qos`, `retain`, `dup` (renvoi par le broker), `mid` (identifiant de paquet), `connection` (numéro de la connexion de réception). Hors ligne : `qos` et `retain` de la ligne du fichier, les autres `null` |
| `status` | chaîne | `accepted`, `rejected`, `duplicate` ou `message_id_collision` |
| `message_id`, `run_id`, `device_id`, `sequence` | chaînes et entier, ou `null` | identifiants du message, `null` si le message n'a pas passé les contrôles (rejet) |
| `latency_ms` | nombre ou `null` | `received_at − sent_time`, en millisecondes, arrondie à 3 décimales ; elle peut être négative si les horloges diffèrent, et n'est jamais corrigée |
| `payload_sha256` | chaîne hexadécimale | SHA-256 des octets reçus |
| `payload_size` | entier | taille en octets des données reçues |
| `payload_b64` | chaîne | octets reçus, **exacts**, en base64 |

Champs propres à chaque statut :

| Statut | Champs | Interprétation |
|---|---|---|
| `accepted` | `events` (liste parmi `sequence_gap`, `out_of_order`, `recovered_gap`, `late_message`), `gap` (`first`, `last`, `size`, `initial`, ou `null`), `gap_closed` | message nouveau, transmissible en aval. `gap` décrit le trou ouvert par ce message (`initial` : premier message du contexte reçu à une séquence supérieure à 0) |
| `rejected` | `rejection` : `reason`, `stage`, `detail`, `path` | contrôle technique en échec (§ 2.1). Le message n'entre pas dans l'état |
| `duplicate` | `duplicate_check` (`identical_bytes`, `identical_content` ou `unverified`), `differing_fields` (vide) | copie d'un message déjà accepté dans ce run de l'Edge. Elle n'est pas transmise une seconde fois, mais elle est conservée |
| `message_id_collision` | `duplicate_check` (`null`), `differing_fields` (chemins pointés, par exemple `vitals.spo2_pct` ou `sent_time`) | même `message_id` et contenu différent : anomalie grave, et **pas** un doublon bénin |

**Pourquoi le base64.**
- La charge utile doit être conservée à l'octet près, y compris lorsqu'elle n'est ni UTF-8 ni JSON : c'est le cas de certains rejets.
- Une charge JSON valide peut aussi contenir des sauts de ligne, ce qui casserait le format JSONL si elle était incluse telle quelle.
- Le base64 rend chaque ligne autonome et l'original exactement relisible : `base64.b64decode(ligne["payload_b64"])`, contrôlable par `payload_sha256`.

### 5.2 `manifest.json`

| Champ | Contenu |
|---|---|
| `manifest_version` | 1 |
| `kind` | `edge_run` |
| `edge_run_id`, `edge_version`, `contract_version` | versions : `contract_version` vaut `2.0.0` |
| `status` | `running`, puis `completed`, `incomplete` ou `failed` |
| `started_at`, `ended_at`, `duration_s` | dates de début et de fin, et durée en secondes |
| `subscription` | filtre MQTT (`null` hors ligne) |
| `input` | hors ligne seulement : `type` (`jsonl`), `file`, `sha256`, `lines`, `latency_meaningful` (`false`) |
| `config` | configuration, **sans mot de passe** (`password_set` seulement) : hôte, port, `client_id`, keepalive, QoS, `clean_session`, délais, répertoire, file, lots, fenêtre, seuil, `max_messages`, `instance` (`production` ou `test`, D172), protocole, `manual_ack` |
| `outputs` | répertoire, fichiers, lignes et octets écrits, nombre de `fsync` |
| `runtime` | versions de Python, de la plateforme, de paho-mqtt et de jsonschema |
| `state` | rappel : état en mémoire seulement (D156) |
| `termination` | `reason` (`signal`, `max_messages`, `write_error`, `processing_error`, `connect_failed`, `subscription_refused` ou `subscription_qos_downgraded`), `signal`, `detail` |
| `counters` | à la fin seulement : réceptions, compteurs du processeur, lignes, erreurs d'écriture, accusés, total des erreurs MQTT |

Le manifeste est écrit au démarrage, puis à la fin, de façon atomique : fichier temporaire, `fsync`, puis `os.replace`.

### 5.3 `metrics.json`

| Bloc | Contenu |
|---|---|
| `receptions` | `received`, `processed` (écrites et synchronisées), `not_written`, `not_enqueued`, `not_processed`, `mqtt_dup_flag`, `retained`, `qos0`, `queue_full_waits`, `max_queue_depth` |
| `processor` | compteurs d'`EdgeProcessor` : reçus, acceptés, rejetés (et par motif), doublons (et par vérification), collisions, trous, trous initiaux, séquences manquantes et récupérées, trous fermés, désordre, retards ; `open_missing_sequences`, `contexts` |
| `outputs` | lignes et octets par fichier, `fsyncs`, `write_errors` |
| `acks` | `sent`, `errors`, `skipped_stale_connection`, `not_required_qos0`, `pending` (réceptions QoS 1 sans accusé envoyé) |
| `mqtt` | connexions, reconnexions, `session_present_last`, `session_lost`, demandes d'abonnement, QoS accordé, échecs et refus de connexion, déconnexions inattendues, erreurs de callback, `errors_total` |
| `timings_ms` | `reception_to_processing`, `processing`, `write_batch`, `ack_batch`, `reception_to_ack` : compte, moyenne, minimum, p50, p95, p99, maximum. Les centiles portent sur les 100 000 dernières valeurs |
| `batch_size` | même résumé, pour la taille des lots |
| `latency_sent_to_received_ms` | résumé de `received_at − sent_time` (hors rejets) |
| `process` | `peak_rss_bytes` : pic de mémoire du processus, ou `null` |

Invariants vérifiés par les tests, en l'absence d'erreur :
- les lignes de chaque fichier égalent les compteurs correspondants ;
- `received = accepted + rejected + duplicates + message_id_collisions` ;
- `acks.pending` vaut 0 après un arrêt `completed`.

## 6. Configuration

| Réglage | Défaut | Remarque |
|---|---|---|
| hôte, port | `127.0.0.1`, `1883` | D76 |
| instance | `production` | `--instance test` : racine de test, `client_id` et sorties propres (§ 2.3, D172) |
| `client_id` | `smart-hospital-edge` (test : `smart-hospital-edge-test`) | porte la session persistante |
| identifiants | aucun | `SMART_HOSPITAL_EDGE_MQTT_USERNAME` et `SMART_HOSPITAL_EDGE_MQTT_PASSWORD`, seulement par l'environnement |
| QoS, abonnement | 1, `smart-hospital/v2/devices/+/vitals` (test : `smart-hospital-test/v2/devices/+/vitals`) | **fixés** selon l'instance : toute autre valeur est refusée (code 2) |
| keepalive | 60 s | |
| connexion initiale | 10 s | `0` = sans limite |
| reconnexion | de 1 à 10 s | D74 |
| file, lots | 1000, 100 | |
| fenêtre de doublons | 256 | D155 |
| seuil de retard | désactivé | D158 |
| sorties | `runs/edge` (test : `runs/edge-test`) | |

Les options de la ligne de commande sont détaillées dans [`edge/README.md`](../edge/README.md).

Dépendances propres (`edge/requirements.txt`) : `jsonschema==4.26.0`, `paho-mqtt==2.2.0` et `confluent-kafka==2.16.2`.

## 7. Limites et réserves

Ces limites sont **assumées et documentées** : elles ne sont pas résolues.

1. L'état de déduplication et des séquences est **en mémoire** : il disparaît au redémarrage de l'Edge (D156).
2. Un message écrit dont le PUBACK n'a pas atteint le broker (arrêt, coupure, PUBACK encore dans la file de paho) est **renvoyé**. Le même Edge le classe en `duplicate`.
3. Un **nouvel** Edge, dont l'état est vide, **accepte de nouveau** un message déjà traité par une instance précédente. Le même `message_id` figure alors dans deux runs (vérifié en C).
4. La **déduplication en aval sur `message_id` reste indispensable** (D56, D156).
5. La fenêtre de **256** messages par contexte ne garantit pas la détection de toutes les collisions : au-delà, une répétition est `duplicate` / `unverified`, et une collision n'y est plus reconnaissable.
6. `forget_run()` n'est **jamais** déclenché automatiquement : ni délai, ni inactivité (D158). L'état d'un run terminé reste en mémoire jusqu'à l'arrêt de l'Edge.
7. Aucun seuil de retard n'est activé par défaut : `late_message` n'est jamais émis sans `--late-threshold-ms`.
8. Le **silence** d'un appareil ne signifie pas une perte : aucun trou n'est déclaré perdu, et la perte des derniers messages d'un run n'est pas détectable sans le manifeste du simulateur (contrat, § 12.3).
9. `client.ack()` de paho **ne confirme pas** la réception du PUBACK par le broker : il place le paquet dans la file d'envoi de la connexion courante, qu'une reconnexion vide. MQTT ne confirme pas les PUBACK.
10. Les fichiers JSONL **ne sont pas segmentés**, soit environ 1,31 ko par ligne acceptée. La résistance à une **coupure électrique** repose sur `fsync`, sans test. Un arrêt brutal pendant une écriture peut laisser une dernière ligne incomplète, qu'un lecteur doit ignorer. Sous Windows, l'entrée de répertoire n'est pas synchronisée explicitement.

Autres limites :
- Il n'existe aucune transaction commune à MQTT et au fichier.
- Deux Edges avec le même `client_id` se déconnectent l'un l'autre, et aucun verrou local ne l'empêche.
- Un producteur fautif qui publierait un flux accéléré sur le topic de production est désormais rejeté par la seconde barrière `test_flow_on_production` (D177, Edge 0.5.0+). En revanche, un scénario à la vitesse 1.0 reste isolé par la seule racine de topic.
- La session persistante d'une **instance de test** retient tout le trafic de test publié pendant ses absences, dans la limite du broker (`max_queued_messages`). Elle est à purger après une campagne, par une connexion `clean_session=True` du même identifiant (D172).
- Hors ligne, la latence n'a pas de sens, et les métadonnées MQTT (`dup`, `mid`, `connection`) sont absentes.

**Réserves non vérifiées** (rapport C, § 9) :
- redémarrage du broker pendant une ingestion active de l'Edge : interdit pendant C ;
- coupure électrique pendant une écriture ;
- tests de bout en bout et republication des corpus sous Linux : seule l'intégration hors corpus y a été exécutée ;
- plusieurs instances simultanées de l'Edge ;
- réseau distant ;
- authentification réelle : le broker de développement est anonyme ;
- débits au-delà de ceux mesurés (environ 477 à 527 msg/s) ;
- vrai Ctrl+C au clavier : les tests envoient Ctrl+Break et SIGINT par programme.

## 8. Tests et état de validation

| Module (`edge/tests/`) | Nature | Sous-jalon |
|---|---|---|
| `test_decoder.py`, `test_validator.py`, `test_topic_consistency.py` | unitaires : décodage, contrat, motifs stricts, topics, ordre des contrôles | A |
| `test_decoder_strictness.py`, `test_date_time.py`, `test_deduplication.py`, `test_sequence_tracker.py`, `test_out_of_order.py`, `test_late_messages.py`, `test_edge_pipeline.py` | unitaires : réserves A1 et A2, identité, doublons, collisions, séquences, retards, pipeline | B |
| `test_jsonl_replay.py` (3) | non-régression **hors ligne** sur des corpus JSONL du simulateur (`EDGE_JSONL_CORPUS`), avec une copie perturbée de façon déterministe | A, puis B |
| `test_mqtt_config.py`, `test_outputs.py`, `test_subscriber.py` (29) | unitaires sans réseau, avec un faux client paho | C |
| `test_mqtt_integration.py` (11) | intégration avec le **broker réel** (`SMART_HOSPITAL_MQTT_IT=1`), coupures par relais TCP. Le dernier test republie les corpus | C |
| `test_mqtt_e2e.py` (1) | **bout en bout**, simulateur réel à vitesse 1.0 (`SMART_HOSPITAL_EDGE_E2E=1`) | C |
| `test_instance.py` (20) | instance de test, isolation Kafka (`D172`, `D178`) et seconde barrière de vitesse (`D177`) | J2.5.2-C, J2.5.3 |
| `test_offline.py` (6) | rejeu hors ligne : lignes identiques à celles d'un run MQTT, charge altérée, ligne défectueuse, réservé à l'instance de test | J2.5.2-C |
| `test_mqtt_test_instance.py` (1) | **broker réel** (`SMART_HOSPITAL_MQTT_IT=1`) : instances de production et de test simultanées ; chacune ne reçoit que sa racine | J2.5.2-C |
| `test_kafka_producer.py` (9) | unitaires sans broker (`FakeProducer`, `FakeClient`) : config producteur, routage, clés, erreurs `BufferError`, ordre `fsync` → Kafka → `PUBACK`, `kafka_error` sans `PUBACK`, `--no-kafka` | J2.5.3 |
| `test_kafka_integration.py` (2) | **brokers réels** (`SMART_HOSPITAL_KAFKA_IT=1`) : `Simulateur → Mosquitto → Edge → Kafka`, rejets `D177`, doublons, panne Kafka sans `PUBACK` et reprise | J2.5.3 |

Le total est de **184 tests** : 142 à la clôture de J2.5.1, 1 test ajouté en J2.5.2-B, 22 en J2.5.2-C, et 19 ajoutés/adaptés en J2.5.3 (`A1`, `D177`, Kafka). Les résultats consolidés de J2.5.3 figurent dans [`reports/J2.5.3_VALIDATION.md`](../reports/J2.5.3_VALIDATION.md).

## 9. Questions ouvertes et suite

| Question | État | Jalon visé |
|---|---|---|
| E-Q15 : persistance ou reconstruction de l'état | état en mémoire conservé (`D156`, `D180`) ; déduplication aval sur `message_id` (`D56`) | évolution ultérieure si besoin |
| E-Q17 : seuils de tolérance, de retard et d'inactivité ; cycle de vie des états (`forget_run`) | ouverte (D158, D180) | arbitrage à part |
| E-Q18 : traitement en aval des doublons et collisions | **tranchée pour Kafka** (`D179`) : routage vers `smart-hospital.vitals.duplicates` | Bronze (Databricks) |
| E-Q19 : seconde barrière sur `simulation.speed` ; instances séparées | **tranchée et implémentée** (`D172`, `D177`, Edge 0.5.0+) | clos |
| E-Q20 : `event_time − tick` constant ; `patient_id` ↔ `device_id` | partielle : UUIDv5 et collision décidés (D153, D155) ; le reste est ouvert (Q7) | Bronze / Silver |
| E-Q22 : forme définitive de l'enveloppe | **tranchée** (`D180`) : `record_version` 1 partagée entre JSONL et Kafka | clos |
| E-Q23 : plafond de taille de la charge utile | ouverte (`RecursionError` A1 corrigée en J2.5.3) | à arbitrer |
| E-Q24 : plateforme cible de l'Edge | inconnue | à préciser |
| Q6, Q8 (J2.5.0) : topics Kafka et envoi Synthetic | **tranchées** (`D179`) : 3 topics `smart-hospital.vitals.*`, `synthetic` vitesse `1.0` transmis | clos |
| Q7 (J2.5.0) : transport du manifeste simulateur | différé hors J2.5.3 (`D180`) | Bronze |

E-Q16 (accusé après écriture, D159) et E-Q21 (sortie JSONL locale, D157 et D160) sont **décidées** pour J2.5.1.
