# Edge minimal : validation, déduplication, séquences et ingestion MQTT (J2.5.1-A, B, C ; instance de test : J2.5.2-C)

| | |
|---|---|
| **Composant** | `edge/`, séparé de `simulator/` (D151) ; version `0.6.0` (`EDGE_VERSION`) |
| **Sous-jalons** | J2.5.1-A : validation technique ; J2.5.1-B : déduplication et séquences ; J2.5.1-C : abonné MQTT réel, sorties JSONL ; J2.5.2-C : instance de test et rejeu hors ligne (D172) ; **J2.5.3 : barrière `D177`, correction `A1` et sortie Edge → Kafka (`D178` à `D180`)** |
| **Contrat** | JSON 2.0.0, schéma partagé [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json), jamais copié (D150) |
| **Décisions** | D150 à D160 (T–V) ; D172 (Z) ; D177 (AB) ; **D178 à D180 (AC)** ; appliquées : D31, D32, D42, D48, D52, D56, D62, D72, D74, D76, D92, D93, D147, D149 ([journal](../docs/DECISION_LOG.md)) |
| **Référence** | architecture, contrat des sorties, limites et état de validation : [`docs/edge.md`](../docs/edge.md) |
| **Cadrage, rapports** | [`reports/J2.5.1_CADRAGE_EDGE.md`](../reports/J2.5.1_CADRAGE_EDGE.md), [`reports/J2.5.1_B_RAPPORT.md`](../reports/J2.5.1_B_RAPPORT.md), [`reports/J2.5.1_C_RAPPORT.md`](../reports/J2.5.1_C_RAPPORT.md), [`reports/J2.5.1_D_RAPPORT.md`](../reports/J2.5.1_D_RAPPORT.md), [`reports/J2.5.3_CADRAGE_KAFKA.md`](../reports/J2.5.3_CADRAGE_KAFKA.md), [`reports/J2.5.3_VALIDATION.md`](../reports/J2.5.3_VALIDATION.md) |

## Rôle

L'Edge est le premier consommateur des messages publiés par le simulateur sur Mosquitto (chaîne D24 : simulateur → Mosquitto → Edge → Kafka → Databricks).

Il fournit aujourd'hui trois couches.

- **Contrôle technique** (`MessageChecker`, sans état) : chaque message est accepté ou rejeté, avec un motif stable.
- **Traitement avec état** (`EdgeProcessor`) : déduplication sur `message_id` et suivi des séquences par contexte (`run_id`, `device_id`). Les trous, le désordre et les retards y sont qualifiés sans modifier les messages et sans jamais déclarer de perte.
- **Ingestion MQTT réelle et sortie Kafka (`EdgeSubscriber`, `python -m edge`)** : abonnement au seul topic v2 de l'instance, QoS 1 et session persistante. Chaque lot est écrit en JSONL local (`fsync`), publié vers Kafka sur l'instance de production (`smart-hospital.vitals.{accepted,rejected,duplicates}`, `D178` à `D180`), puis acquitté sur MQTT (`PUBACK`).
- **Instance de test** (`--instance test`, J2.5.2-C, D172) : elle lit la seule racine `smart-hospital-test/`, a ses propres identifiant client et sorties, et n'a jamais de sortie vers Kafka. Elle peut aussi rejouer hors ligne un fichier JSONL du simulateur (`--input-jsonl`). Ses sorties sont évaluées par [`evaluator/`](../evaluator/README.md) (D173).

**Pas encore implémenté** :
- couches Databricks (Bronze, Silver, Gold) ;
- manifeste du simulateur reçu par l'Edge (D55, Q7) ;
- délais de tolérance et fin de run par inactivité (E-Q17, D158) ; persistance de l'état (D156) ;
- rotation des fichiers JSONL ; plafond de taille de la charge utile (E-Q23).

## Architecture

| Module | Rôle |
|---|---|
| `config.py` | chemin du schéma partagé, version prise en charge (`2.0.0`), racines de topic, espace de noms de `message_id` (D42), paramètres par défaut du suivi |
| `models.py` | `Reason`, `Stage`, `Rejection`, `Decision`, `EdgeRejection` ; `Status`, `Event`, `DuplicateCheck`, `GapInterval`, `EdgeResult` |
| `decoder.py` | étape E1 : UTF-8 strict, JSON strict, **clés uniques** (D152), racine objet |
| `validator.py` | étape E2 : `ContractValidator` (version, schéma, motifs stricts, **dates calendaires**, D152) |
| `topics.py` | étapes E0 et E3 : topic de production v2, cohérence avec `device_id` |
| `identity.py` | étape E3 : `message_id` égal à l'UUIDv5 de (`run_id`, `device_id`, `sequence`) (D42, D153) |
| `checker.py` | `MessageChecker.check(topic, payload)` enchaîne E0 → E1 → E2 → E3. Fonction pure, sans réseau, sans état ni horloge |
| `sequence_tracker.py` | `SequenceTracker` : plus haute séquence et intervalles manquants par contexte |
| `deduplication.py` | `DuplicateWindow` : octets des derniers messages acceptés, pour distinguer un doublon d'une collision |
| `processor.py` | `EdgeProcessor.process(topic, payload, received_at=None)` → `EdgeResult` ; compteurs `EdgeCounters` |
| `mqtt_config.py` | `EdgeMqttConfig` : configuration explicite de l'abonné et de Kafka, validée ; identifiants lus dans l'environnement |
| `outputs.py` | `EdgeOutputs` : trois fichiers JSONL, écriture par lots avec `flush` et `fsync` ; format des lignes ; `encode_json` ; JSON atomique |
| `kafka_producer.py` | `EdgeKafkaPublisher` : producteur Kafka par lot (`confluent-kafka`, `acks="all"`, idempotence, clé `patient_id`, routage par statut, D178 à D180) |
| `subscriber.py` | `EdgeSubscriber` : client paho, file bornée, fil de traitement, publication Kafka, accusé manuel, reconnexion, manifeste et métriques |
| `measures.py` | durées (`Timing`) et pic de mémoire du processus, sans dépendance |
| `cli.py`, `__main__.py` | `python -m edge` : options, signaux, codes de sortie |

`edge/` n'importe rien de `simulator/` (D151).

## Contrôle technique d'un message (`MessageChecker`)

1. **E0, topic.** Le topic doit être exactement `smart-hospital/v2/devices/{device_id}/vitals` (D92). Un topic de test (`smart-hospital-test/…`, D69, D72, D146), un autre segment de version, un joker MQTT ou une fin de ligne donnent `invalid_topic`.
2. **E1, décodage.**
   - Les octets doivent être en UTF-8 strict, sans caractère de remplacement. Sinon : `invalid_encoding`.
   - La charge est ensuite analysée en JSON strict. Une charge vide, une syntaxe invalide, ou `NaN`, `Infinity`, `-Infinity` (non JSON selon la RFC 8259) donnent `invalid_json`.
   - Une clé répétée dans un même objet, à la racine ou dans `vitals`, `source` ou `simulation`, donne `duplicate_json_key`, même avec deux valeurs égales (D152). Le module `json` garderait sinon en silence la dernière occurrence.
   - La racine doit être un objet. Sinon : `not_a_json_object`.
   - Aucune normalisation : rien n'est coupé ni corrigé.
3. **E2, contrat.**
   - `schema_version` doit valoir exactement `"2.0.0"`. Si elle est absente ou différente, `1.0.0` comprise, le motif est `unsupported_schema_version` (D93).
   - Le message est ensuite validé par le schéma partagé, avec `Draft202012Validator`, construit **une seule fois**. Le `FormatChecker` est limité **explicitement** au format `uuid` (D152) : le comportement ne dépend pas des paquets facultatifs installés. Motif : `schema_validation_failed`.
   - Vient ensuite le **contrôle strict des motifs** (ci-dessous). Motif : `strict_pattern_validation_failed`.
   - Enfin, chaque champ `format: date-time` du schéma (`event_time`, `sent_time`) doit désigner une date et une heure réelles. Le contrôle utilise `datetime.fromisoformat`, de la bibliothèque standard. Motif : `invalid_date_time` (D152).
4. **E3, cohérence.**
   - Le `device_id` du message doit être égal à celui du topic (contrat, § 11.3). Sinon : `topic_device_mismatch`.
   - Le `message_id` doit être égal à `uuid5(ec3d2514-05b8-5d48-a09c-852cf02c9cf1, "{run_id}:{device_id}:{sequence}")` (D42). Sinon : `message_id_mismatch`.

Le premier contrôle en échec donne le motif. Une erreur de **décodage** (étape `decoding`) est toujours distincte d'une erreur de **contrat** (étape `contract`).

### Motifs de rejet

| Motif (`Reason`) | Étape (`Stage`) | Cause |
|---|---|---|
| `invalid_topic` | `topic` | topic différent du motif de production v2, ou topic de test |
| `invalid_encoding` | `decoding` | octets non UTF-8 |
| `invalid_json` | `decoding` | charge vide, syntaxe invalide, `NaN` ou `Infinity` |
| `duplicate_json_key` | `decoding` | clé répétée dans un même objet JSON (D152) |
| `not_a_json_object` | `decoding` | racine JSON qui n'est pas un objet |
| `unsupported_schema_version` | `contract` | `schema_version` absente ou différente de `2.0.0` |
| `schema_validation_failed` | `contract` | non conforme au schéma 2.0.0 : champ absent ou supplémentaire, type, motif, `const`, format `uuid` |
| `strict_pattern_validation_failed` | `contract` | motif non satisfait selon la sémantique ECMA-262 (fin de chaîne stricte) |
| `invalid_date_time` | `contract` | `event_time` ou `sent_time` de bonne forme, mais date ou heure impossibles (D152) |
| `topic_device_mismatch` | `consistency` | `device_id` du message différent de celui du topic |
| `message_id_mismatch` | `consistency` | `message_id` différent de l'UUIDv5 de (`run_id`, `device_id`, `sequence`) (D42) |

Chaque rejet porte un `detail` lisible et, si possible, le chemin JSON en échec (`path`, par exemple `vitals/hr_bpm`).

### Contrôle strict des motifs

**Problème** (contrat, § 11.2). Le schéma suppose la sémantique ECMA-262, où `$` ne correspond qu'à la fin de la chaîne. La bibliothèque `jsonschema` utilise le moteur Python `re`, où `$` accepte aussi un saut de ligne final. Ainsi, `"device_id": "MON-501\n"` passe le schéma seul.

**Règle** (D150) : les champs soumis à un `pattern` sont **déduits du schéma lui-même** (`collect_strict_patterns`) ; chacun est revérifié avec son motif, dont le `$` final devient `\Z` ; aucune valeur n'est modifiée.

| Champ | Motif du schéma | Rejet d'une fin de ligne finale |
|---|---|---|
| `message_id`, `run_id` | UUID v5 et v4 en minuscules | déjà rejetée par le schéma : le contrôle du format `uuid` est actif |
| `device_id` | `^MON-[0-9]{3}$` | **contrôle strict** |
| `patient_id` | `^Patient_[1-9][0-9]*$` | **contrôle strict** |
| `event_time`, `sent_time` | horodatage UTC à la milliseconde | **contrôle strict**, puis contrôle calendaire (D152) |
| `source.generator_version` | `x.y.z` | **contrôle strict** |

### Dates (`date-time`, D152)

- La forme lexicale `AAAA-MM-JJThh:mm:ss.sssZ` est fixée par le motif, contrôlé strictement. La validité calendaire est ensuite contrôlée par la bibliothèque standard, **sans nouvelle dépendance**. `rfc3339-validator` est écarté.
- **Rejetés** : mois 00 ou 13, jour 00 ou 32, 30 février, 29 février d'une année non bissextile, heure 24, minute 60, seconde 60 et année 0000. Le type `datetime` ne représente ni la seconde intercalaire ni l'année 0, que le simulateur ne produit jamais.
- **Déjà rejetés par le schéma** : `+00:00`, absence de fuseau, absence de fraction, fraction de 6 chiffres, `z` minuscule, valeur non textuelle. Un saut de ligne final est rejeté par le contrôle strict.
- Aucune borne de date n'est appliquée : ce serait une règle métier (D149).

## Déduplication et séquences (`EdgeProcessor`, D153)

```python
from edge.processor import EdgeProcessor

processor = EdgeProcessor()                    # options : duplicate_window=256, late_threshold_ms=None, clock=…
result = processor.process(topic, payload_bytes, received_at=None)   # received_at : horloge de l'Edge
result.status        # accepted | duplicate | message_id_collision | rejected
result.events        # (sequence_gap, out_of_order, recovered_gap, late_message), cumulables
result.payload       # octets reçus, toujours conservés ; result.topic, result.payload_sha256
processor.counters.as_dict()
```

### Statuts

| Statut | Condition | Effet sur l'état |
|---|---|---|
| `rejected` | un contrôle de `MessageChecker` échoue (`result.rejection`) | **aucun** |
| `accepted` | séquence jamais acceptée dans le contexte (`run_id`, `device_id`) | séquence enregistrée ; octets retenus dans la fenêtre |
| `duplicate` | séquence déjà acceptée, et octets identiques (`identical_bytes`, cas des renvois QoS 1) ou contenu JSON identique (`identical_content`) ; `unverified` si la copie retenue est sortie de la fenêtre | **aucun** |
| `message_id_collision` | séquence déjà acceptée, contenu différent ; `result.differing_fields` donne les champs en cause (par exemple `sent_time` pour un message reconstruit, D42) | **aucun** ; compté à part, ce n'est **pas** un doublon bénin |

Invariant des compteurs : `received = accepted + rejected + duplicates + message_id_collisions`.

**Portée.**
- La déduplication porte sur `message_id` (D56). Grâce au contrôle UUIDv5, un `message_id` désigne exactement un triplet (run, appareil, séquence) : la couverture des séquences sert donc de mémoire de déduplication pour **tout le run**.
- Seule la comparaison des octets est bornée, par la fenêtre `duplicate_window`, qui vaut 256 messages par contexte par défaut.
- Deux runs ou deux appareils sont indépendants.
- L'état est en mémoire seulement : il est **perdu au redémarrage** de l'Edge. Les renvois sont alors acceptés de nouveau, et le premier message reçu à une séquence supérieure à 0 ouvre un trou initial. La déduplication de rattrapage se fera en aval, sur `message_id` (E-Q15, option a). Persistance : options présentées dans le rapport J2.5.1-B, non choisies.
- `forget_run(run_id)` libère l'état d'un run et rend ses trous encore ouverts. Son déclencheur (fin de run, inactivité) reste ouvert (E-Q17).

**Destination des doublons.** Elle n'est pas décidée (E-Q18). L'Edge ne supprime rien : chaque résultat conserve la charge utile et le topic.

### Événements d'un message accepté

| Événement | Condition |
|---|---|
| `sequence_gap` | séquence supérieure à la plus haute + 1 : `result.gap` donne l'intervalle manquant (`initial` si c'est le premier message du contexte) |
| `out_of_order` | séquence inférieure à la plus haute déjà acceptée (désordre selon `sequence` seulement) |
| `recovered_gap` | la séquence comble un trou ouvert ; `result.gap_closed` si l'intervalle est désormais vide |
| `late_message` | latence `received_at − sent_time` supérieure à `late_threshold_ms`. **Désactivé par défaut** : la valeur reste à fixer (E-Q17) |

- **Aucun délai d'attente, aucune perte déclarée** : un trou reste ouvert tant que la séquence n'est pas reçue (`processor.missing_count()`, `processor.open_gaps(run_id, device_id)`).
- La perte des derniers messages d'un run n'est pas détectable sans le manifeste (contrat, § 12.3).
- `event_time` est transmis inchangé. Il porte la chronologie métier (D93), et n'est **jamais** utilisé comme horloge de réception : la latence se calcule sur `sent_time`. `result.latency_ms` peut être négative si les horloges diffèrent ; elle n'est jamais corrigée.

### Compteurs (`EdgeCounters`)

Les compteurs sont distincts des compteurs de scénario de D147 :
- `received`, `accepted`, `rejected` et `rejected_by_reason` ;
- `duplicates` et `duplicates_by_check` ; `message_id_collisions` ;
- `gaps_detected`, `initial_gaps`, `missing_sequences_detected`, `recovered_sequences`, `gaps_closed` ;
- `out_of_order`, `late_messages`.

## Ingestion MQTT (`python -m edge`, J2.5.1-C)

```
Simulateur → Mosquitto → [thread réseau paho] → file bornée → [fil de traitement] EdgeProcessor
          → accepted.jsonl | rejected.jsonl | duplicates.jsonl (flush + fsync) → PUBACK
```

```
.venv/Scripts/python -m edge                                   # broker 127.0.0.1:1883, sorties runs/edge/<edge_run_id>/
.venv/Scripts/python -m edge --client-id edge-a --connect-timeout 0 --log-level DEBUG
```

| Réglage | Défaut | Remarque |
|---|---|---|
| `--broker-host`, `--broker-port` | `127.0.0.1`, `1883` | D76 : `127.0.0.1` plutôt que `localhost` |
| `--client-id` | `smart-hospital-edge` | la **session persistante** du broker est attachée à cet identifiant ; deux instances avec le même identifiant se déconnectent l'une l'autre |
| identifiants | aucun | `SMART_HOSPITAL_EDGE_MQTT_USERNAME`, `SMART_HOSPITAL_EDGE_MQTT_PASSWORD` : jamais en argument ni dans le dépôt ; le manifeste n'indique que `password_set` |
| `--keepalive` | 60 s | |
| `--connect-timeout` | 10 s | connexion initiale **et** abonnement ; au-delà, code 2. `0` : attente sans limite |
| reconnexion | 1 s, doublé, plafond 10 s | D74 ; automatique, sans limite de durée |
| QoS, abonnement | 1, `smart-hospital/v2/devices/+/vitals` | **fixés** (D31, D92) : toute autre valeur est refusée |
| `--output-root` | `runs/edge` | un répertoire neuf par run (`<edge_run_id>`) ; `runs/` est exclu de git |
| `--queue-max`, `--batch-max` | 1000, 100 | file bornée ; réceptions par lot d'écriture |
| `--duplicate-window` | 256 | D155 : inchangé pendant C |
| `--late-threshold-ms` | désactivé | D158 |
| `--max-messages` | aucun | essais : arrêt après N réceptions traitées |

**Accusé après écriture durable (D159).**
- `paho-mqtt` 2.2.0, MQTT 3.1.1, `clean_session=False`, `manual_ack=True`.
- Pour chaque lot, les lignes sont écrites, puis chaque fichier touché reçoit `flush` et `os.fsync`. Les PUBACK du lot ne sont demandés qu'**ensuite**, dans l'ordre de réception.
- Une erreur d'écriture n'entraîne **aucun** accusé : l'Edge s'arrête avec le statut `failed`, et le broker renverra les messages à la session suivante.
- Un accusé n'est envoyé que sur la connexion qui a reçu le message. Après une reconnexion, le broker renvoie de lui-même les messages non acquittés (drapeau `dup`), et l'Edge les classe en `duplicate`.
- « Accusé envoyé » signifie « remis à paho sur la connexion vivante » : MQTT ne confirme pas la réception d'un PUBACK.
- Il n'y a **pas de transaction** commune à MQTT et au fichier. Un arrêt entre le `fsync` et le PUBACK provoque une nouvelle livraison. Le même Edge la classe en `duplicate` ; un Edge redémarré, dont l'état en mémoire est perdu (D156), l'**accepte de nouveau** dans son propre run. La déduplication aval sur `message_id` reste nécessaire.

**File et contre-pression.**
- Le callback réseau ne fait que dater (`received_at`) et mettre en file. Si la file est pleine, le thread réseau attend : rien n'est perdu ni acquitté.
- Mosquitto limite de toute façon les messages QoS 1 en vol vers un abonné : 20 par défaut, et la configuration du projet ne change pas cette valeur. La file mesurée n'a jamais dépassé 19 réceptions (rapport J2.5.1-C, § 8).

**Arrêt.**
- Premier signal (Ctrl+C, SIGTERM, Ctrl+Break) : la file est vidée (traitement, écriture, accusé), puis `DISCONNECT`.
- Second signal : arrêt après le lot en cours.
- Une réception arrivée après la dernière vidange n'est ni traitée ni acquittée. Elle est comptée (`receptions.not_processed`, statut `incomplete`), et le broker la renverra.
- Codes de sortie : 0 (`completed`), 1 (`incomplete` ou `failed`), 2 (configuration invalide, ou connexion initiale impossible).

### Instance de test (`--instance test`, J2.5.2-C, D172)

```
.venv/Scripts/python -m edge --instance test                       # abonnement smart-hospital-test/v2/devices/+/vitals
.venv/Scripts/python -m edge --instance test --input-jsonl runs/<run_id>.messages.jsonl    # rejeu hors ligne
```

| | Production (défaut) | Test |
|---|---|---|
| abonnement, fixé | `smart-hospital/v2/devices/+/vitals` | `smart-hospital-test/v2/devices/+/vitals` |
| topic accepté (E0) | racine de production | racine de test ; un topic de production est rejeté (`invalid_topic`) |
| `--client-id` par défaut | `smart-hospital-edge` | `smart-hospital-edge-test` ; `smart-hospital-edge` refusé (code 2) |
| `--output-root` par défaut | `runs/edge` | `runs/edge-test` ; `runs/edge` refusé (code 2) |
| `--input-jsonl` | refusé (code 2) | rejeu hors ligne, sans MQTT ni accusé |
| Kafka | aucune sortie (J2.5.3) | **jamais** |

Le traitement, les sorties et les accusés sont identiques pour les deux instances : seuls l'abonnement, la racine acceptée, l'identifiant et les sorties diffèrent. La production est **inchangée** depuis 0.3.0.

Rejeu hors ligne (`edge/offline.py`) :
- chaque ligne `{"topic":…,"qos":…,"retain":…,"payload":<octets>}` du simulateur est soumise dans l'ordre, avec la charge utile intacte, même altérée ;
- les sorties sont les mêmes qu'en MQTT, avec `mqtt.dup`, `mqtt.mid` et `mqtt.connection` à `null`, et `reception_seq` égal au numéro de ligne ;
- le manifeste porte `input` (`type: jsonl`, `file`, `sha256`, `lines`, `latency_meaningful: false`) et `subscription: null` ;
- une ligne défectueuse arrête le rejeu : statut `failed`, code 1.

La session persistante d'une instance de test retient le trafic de test publié pendant ses absences. Il faut la purger après une campagne, par une connexion `clean_session=True` du même identifiant (procédure ci-dessous).

### Purge de la session persistante d'une instance de test (réserve R3, J2.5.2-F)

**Pourquoi une session existe.** L'Edge se connecte avec `clean_session=False` (D159, D160). Le broker garde, pour son identifiant client, l'abonnement et les messages QoS 1 non acquittés. Pendant une coupure ou un arrêt, rien n'est perdu : les messages sont livrés à la reconnexion. L'instance de test a la même mécanique (D172).

**Pourquoi une ancienne session contamine une campagne suivante.** Tant que la session existe, le broker y range **tout** message publié sous `smart-hospital-test/v2/devices/+/vitals` pendant l'absence de l'Edge, dans la limite de `max_queued_messages` (100 000, `infra/mosquitto/mosquitto.conf`). Une instance relancée avec le même identifiant reçoit alors des messages d'autres runs, publiés parfois longtemps avant. Les latences mesurées n'ont plus de sens, et le broker garde ces messages en mémoire.

Mesuré en J2.5.2-E (rapport E, § 11.5) : 1 443 messages publiés pendant l'arrêt de l'instance de test ont été livrés à sa relance, avec une latence médiane de 5,4 s. L'évaluateur, qui rattache les messages par `run_id`, est resté juste.

**Règles** :
1. **Un identifiant client unique par campagne** pour l'instance de test (`--client-id`), par exemple `edge-it-…` ou `f-r5-edge-test-…` dans les tests et les campagnes. N'utiliser l'identifiant par défaut `smart-hospital-edge-test` que pour une instance de test unique et durable.
2. **Purger la session en fin de campagne**, une fois l'Edge arrêté.
3. **Ne jamais purger une session de production.** L'identifiant `smart-hospital-edge` (défaut de l'instance de production, D160) et tout identifiant d'une instance de production sont **exclus** de cette procédure. La purge supprimerait des messages non encore traités par la production.

**1. Identifier le client.** Lire le manifeste du run de l'Edge : `runs/edge-test/<edge_run_id>/manifest.json`, ou le répertoire donné par `--output-root`. Vérifier que `config.instance` vaut `test` et relever `config.client_id`. Ne poursuivre que si l'instance est `test`.

**2. Vérifier la présence d'une session**, l'Edge étant arrêté. La connexion de contrôle se fait avec `clean_session=False` et lit `session_present`. Elle n'abonne à rien, mais elle crée elle-même une session vide si aucune n'existait : il faut donc toujours enchaîner par la purge.

```bash
EDGE_TEST_CLIENT_ID=<client_id relevé à l'étape 1> .venv/Scripts/python - <<'PY'
import os, time
import paho.mqtt.client as mqtt
cid = os.environ["EDGE_TEST_CLIENT_ID"]
assert cid != "smart-hospital-edge", "identifiant de production : purge interdite"
flags = {}
c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=cid,
                protocol=mqtt.MQTTv311, clean_session=False)
c.on_connect = lambda cl, u, f, rc, p=None: flags.update(present=bool(f.session_present))
c.connect("127.0.0.1", 1883, 10); c.loop_start(); time.sleep(0.5); c.disconnect(); c.loop_stop()
print("session_present =", flags.get("present"))
PY
```

**3. Purger.** Une connexion `clean_session=True` du même identifiant, suivie d'une déconnexion, supprime la session et les messages qu'elle retient. C'est la fonction `purge_session` des tests (`edge/tests/test_mqtt_integration.py`).

```bash
EDGE_TEST_CLIENT_ID=<client_id relevé à l'étape 1> .venv/Scripts/python - <<'PY'
import os, time
import paho.mqtt.client as mqtt
cid = os.environ["EDGE_TEST_CLIENT_ID"]
assert cid != "smart-hospital-edge", "identifiant de production : purge interdite"
c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=cid,
                protocol=mqtt.MQTTv311, clean_session=True)
c.connect("127.0.0.1", 1883, 10); c.loop_start(); time.sleep(0.3); c.disconnect(); c.loop_stop()
print("session purgée :", cid)
PY
```

**4. Vérifier que la purge est effective.** Relancer l'étape 2 : `session_present = False` est attendu. Relancer ensuite l'étape 3, pour supprimer la session vide créée par cette vérification.

**5. Vérifier l'état du broker**, en lecture seule. Le broker ne doit être ni redémarré ni modifié par la procédure.

```bash
docker inspect smart-hospital-dev-mosquitto-1 --format '{{.Id}} {{.State.StartedAt}} {{.RestartCount}} {{.State.Health.Status}}'
```

L'identifiant, la date de démarrage et le nombre de redémarrages doivent être inchangés, et la santé doit valoir `healthy`. Cette commande est vérifiée sous Git Bash ; sous `cmd.exe`, les guillemets simples ne sont pas interprétés de la même façon.

Les compteurs `$SYS` de Mosquitto, publiés périodiquement (`sys_interval` n'est pas modifié dans `infra/mosquitto/mosquitto.conf`), donnent aussi le nombre de sessions déconnectées conservées (`$SYS/broker/clients/disconnected`) et de messages stockés (`$SYS/broker/store/messages/count`). On les lit par un simple abonnement QoS 0 à ces deux topics, avec un client `clean_session=True`. Hors campagne, `clients/disconnected` vaut 0 (relevé du 2026-12-22, rapport J2.5.2-F).

### Sorties : `runs/edge/<edge_run_id>/`

| Fichier | Contenu |
|---|---|
| `accepted.jsonl` | réceptions `accepted` |
| `rejected.jsonl` | réceptions `rejected`, avec `rejection` : `reason`, `stage`, `detail`, `path`. La charge utile est conservée même si elle n'est ni UTF-8 ni JSON |
| `duplicates.jsonl` | `duplicate` (`duplicate_check`) **et** `message_id_collision` (`differing_fields`) ; aucun doublon n'est supprimé |
| `manifest.json` | manifeste **de l'Edge** (`kind: edge_run`), distinct de celui du simulateur. Il est écrit au démarrage (`running`) et à la fin (`completed`, `incomplete` ou `failed`) ; il contient la configuration sans secret, les versions, la terminaison et les compteurs |
| `metrics.json` | compteurs (réceptions, processeur, lignes et octets écrits, erreurs d'écriture, accusés envoyés et en attente, erreurs MQTT), durées, pic de mémoire |

Chaque ligne (`record_version` 1) contient :
- `edge_run_id`, `edge_version`, `reception_seq`, `received_at` (UTC, microseconde) ;
- `topic`, `mqtt` : `qos`, `retain`, `dup`, `mid`, `connection` ;
- `status`, `message_id`, `run_id`, `device_id`, `sequence`, `latency_ms` ;
- selon le statut : `events`, `gap`, `gap_closed` ; ou `rejection` ; ou `duplicate_check`, `differing_fields` ;
- `payload_sha256`, `payload_size` et **`payload_b64`** : les octets exacts reçus, en base64.

Pour relire une charge utile : `base64.b64decode(ligne["payload_b64"])`.

**Durabilité et limites.**
- Les compteurs de lignes ne progressent qu'après un `fsync` réussi.
- Les manifestes sont écrits de façon atomique : fichier temporaire, `fsync`, puis `os.replace`.
- Sous POSIX, les répertoires sont synchronisés après création ; Windows n'a pas d'équivalent.
- Un arrêt brutal pendant une écriture peut laisser une dernière ligne sans fin de ligne : un lecteur doit l'ignorer. Le message correspondant, non acquitté, sera renvoyé.
- C'est une sortie **technique locale**, et non Bronze. Elle ne protège pas d'une panne matérielle du disque.
- Les fichiers ne sont pas segmentés. Volume mesuré : environ 1,31 ko par ligne acceptée, soit environ 33 Mo pour un run Replay complet.

## Frontière avec Silver

L'Edge fait une validation **structurelle**, et non clinique.
- Une valeur physiologique inhabituelle, mais conforme au contrat, est **acceptée**. Exemples : RESP = 0, SpO2 = 83, une discordance HR/PULSE, une valeur `null`, `time_s = -1` (D10, D149).
- La plausibilité technique est traitée plus loin, en **Silver**, par marquage, sans correction ni imputation (D149).
- Aucun seuil clinique n'est appliqué (D39).

## Installation

L'Edge a ses **propres dépendances** (`edge/requirements.txt`) : `jsonschema==4.26.0` (D150), `paho-mqtt==2.2.0` (J2.5.1-C) et `confluent-kafka==2.16.2` (J2.5.3, D178). Depuis la racine du dépôt :

```
python -m venv .venv
.venv/Scripts/python -m pip install -r edge/requirements.txt      # Windows ; .venv/bin/python sous Linux
```

`jsonschema` tire `attrs`, `referencing`, `jsonschema-specifications` et `rpds-py`. `rpds-py` est une extension compilée, qui exige une roue disponible pour la plateforme cible.

## Tests

Les tests de l'Edge sont dans `edge/tests/`. Ils sont indépendants de `simulator/` et de `tests/`. Leurs données d'essai sont les exemples du contrat (§ 9), et les flux fabriqués de `streams.py`, dont le `message_id` est recalculé selon le contrat. Depuis la racine du dépôt :

```
.venv/Scripts/python -m unittest discover -s edge/tests -t . -v
```

| Module | Contenu |
|---|---|
| `test_decoder.py` | JSON valide (octets et chaîne) ; JSON invalide ; charge vide ; octets non UTF-8 ; `NaN` et `Infinity` ; racine autre qu'un objet ; aucune normalisation |
| `test_decoder_strictness.py` | clés dupliquées à la racine et dans `vitals`, `source`, `simulation` ; valeurs égales ; avant le contrôle de version ; casse distincte (D152) |
| `test_validator.py` | Replay et Synthetic valides ; valeurs inhabituelles acceptées ; version ; champ absent ou supplémentaire ; type ; UUID ; motifs ; sources mélangées ; **`MON-501\n` rejeté** ; validateur construit une seule fois ; schéma partagé |
| `test_date_time.py` | dates valides et impossibles ; forme lexicale ; champs déduits du schéma ; `FormatChecker` explicite (D152) |
| `test_topic_consistency.py` | topic de production ; cohérence avec `device_id` ; topic de test ; ordre des contrôles ; valeurs stables des motifs |
| `test_deduplication.py` | vecteurs UUIDv5 du contrat ; `message_id_mismatch` ; premier message ; doublon exact ; même `message_id` et contenu différent ; message reconstruit ; même contenu sérialisé autrement ; `message_id` différent et charge identique ; deux runs ; deux appareils ; redémarrage ; fin de run ; fenêtre |
| `test_sequence_tracker.py` | 0,1,2,3 ; 0,1,3 ; 0,2,1 ; 0,3,1,2 ; séquence répétée ; changement de run et d'appareil ; reprise après interruption ; redémarrage et trou initial |
| `test_out_of_order.py` | bloc inversé ; appareils entrelacés ; `event_time` non utilisé pour l'ordre |
| `test_late_messages.py` | seuil désactivé par défaut ; seuil ; cumul avec le désordre ; latence sur `sent_time` ; latence négative ; doublon jamais en retard ; horloge par défaut |
| `test_edge_pipeline.py` | un message invalide ne modifie aucun état ; charge utile et topic conservés ; champs du résultat ; invariant des compteurs ; statuts et événements stables |
| `test_mqtt_config.py` | valeurs par défaut ; QoS et abonnement fixés ; valeurs invalides ; identifiants lus dans l'environnement et jamais décrits ; options de la CLI |
| `test_outputs.py` | lignes de chaque statut ; octets exacts en base64 ; routage ; un `fsync` par fichier touché ; répertoire neuf ; échec de `fsync` non compté ; JSON atomique |
| `test_subscriber.py` | faux client paho : accusé seulement quand la ligne est sur le disque ; aucun accusé sur erreur d'écriture ; fermeture sans exception si le disque reste en erreur ; aucun accusé sur une connexion ultérieure ; QoS 0 ; manifeste et métriques cohérents ; vidange à l'arrêt ; `max_messages` ; contre-pression sans perte ; abonnement refusé ou rétrogradé ; délai de connexion ; erreurs de callback ; déconnexions |
| `test_mqtt_integration.py` | **broker réel**, activé par `SMART_HOSPITAL_MQTT_IT=1` (D75) : réception et accusé ; rejets, doublon, collision, trou ; topics de test et v1 non consommés ; flux du simulateur à vitesse 10 non consommé ; erreur d'écriture suivie d'un renvoi ; arrêt entre écriture et accusé ; reconnexion par relais TCP ; doublons QoS 1 après perte des accusés ; broker indisponible au démarrage ; arrêt de la CLI par signal ; corpus republiés (`EDGE_JSONL_CORPUS`). Le broker n'est jamais arrêté |
| `test_mqtt_e2e.py` | **bout en bout**, activé par `SMART_HOSPITAL_MQTT_IT=1` et `SMART_HOSPITAL_EDGE_E2E=1` (environ 9 minutes) : simulateur réel Replay et Hybrid à vitesse 1.0 en parallèle, Edge par sa CLI, comptes par run et par appareil |
| `test_instance.py` | instance de test (D172), isolation Kafka (`D178`) et seconde barrière de vitesse (`D177`) |
| `test_offline.py` | rejeu hors ligne : extraction des octets, lignes identiques à celles d'un run MQTT (doublon, trou, JSON tronqué, topic de production), ligne défectueuse, réservé à l'instance de test, CLI |
| `test_mqtt_test_instance.py` | **broker réel** (`SMART_HOSPITAL_MQTT_IT=1`) : instances de production et de test simultanées, chacune ne reçoit que sa racine |
| `test_kafka_producer.py` | unitaires producteur Kafka sans broker (`FakeProducer`, `FakeClient`) : config, routage, clé `patient_id`, ordre `fsync` → Kafka → `PUBACK`, `kafka_error` sans `PUBACK`, `--no-kafka` |
| `test_kafka_integration.py` | **brokers réels** (`SMART_HOSPITAL_KAFKA_IT=1`) : `Simulateur → Mosquitto → Edge → Kafka`, rejets `D177`, doublons, panne Kafka sans `PUBACK` et reprise |
| `test_jsonl_replay.py` | relecture des lignes JSONL par octets bruts, y compris une charge utile tronquée ou non UTF-8 (J2.5.2-B, D171) ; non-régression sur des sorties JSONL du simulateur (non versionnées), désignées par `EDGE_JSONL_CORPUS` (chemins séparés par `os.pathsep`). Le corpus doit être accepté à 100 %, sans doublon, trou ni désordre. Une copie perturbée de façon déterministe (pertes, copies, retards) est comparée à un oracle indépendant. Test ignoré, avec sa raison, sans la variable |

Exemple de non-régression sur des runs à vitesse 1.0 (topics de production) :

```
EDGE_JSONL_CORPUS=<run Replay>.messages.jsonl;<run Hybrid>.messages.jsonl \
  .venv/Scripts/python -m unittest discover -s edge/tests -t . -v -k JsonlReplay
```

Le séparateur est `;` sous Windows et `:` sous Linux.

La suite du simulateur (`python -m unittest discover -s tests`) n'exécute pas ces tests.
