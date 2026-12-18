# Simulateur IoT : mode Replay (V1)

| | |
|---|---|
| **Version** | `simulator 0.2.0` |
| **Date** | 2026-12-18 (J2.3 : intégration Mosquitto) ; 2026-12-17 (J2.2) |
| **Statut** | implémenté et testé en **JSONL** et en **MQTT réel** avec Mosquitto 2.0.23 ([`docs/mosquitto.md`](mosquitto.md)) ; jalon J2.3 **validé** le 2026-12-18 |
| **Contrat appliqué** | [`docs/contrat_json_v1.md`](contrat_json_v1.md), [`schemas/vital_signs_v1.schema.json`](../schemas/vital_signs_v1.schema.json) (non modifiés) |
| **Décisions** | D60 à D71 (section I) et D72 à D76 (section J) de [`DECISION_LOG.md`](DECISION_LOG.md), en plus de D01 à D59 |
| **Audit préalable** | audit J2.2 (présenté le 2026-12-17) |

Le simulateur rejoue `data/raw/bidmc/Numerics.csv` : 53 moniteurs émettent chacun un message par seconde, pendant 481 s. Il ne corrige rien, n'impute rien et ne supprime rien.

---

## 1. Installation

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt   # Windows (Linux/macOS : .venv/bin/python)
```

| Fichier | Contenu | Usage |
|---|---|---|
| `requirements.txt` | `paho-mqtt>=2.1,<3` | exécution (publication MQTT) |
| `requirements-dev.txt` | `requirements.txt` + `jsonschema>=4.23,<5` | **tests uniquement** : validation des messages avec le véritable schéma Draft 2020-12 |

`data/raw/` n'est pas versionné : il faut placer `Numerics.csv` dans `data/raw/bidmc/` (son SHA-256 est vérifié).

## 2. Utilisation

```bash
# Essai JSONL (défaut, aucun réseau) : run complet en temps réel, 8 min
.venv/Scripts/python -m simulator

# Essai court
.venv/Scripts/python -m simulator --max-ticks 5

# Essai accéléré : publié OBLIGATOIREMENT sous la racine de test (D69)
.venv/Scripts/python -m simulator --speed 100

# Publication MQTT réelle (broker local : docker compose up -d --wait, voir docs/mosquitto.md)
.venv/Scripts/python -m simulator --output-mode mqtt --speed 10 --max-ticks 5   # essai court, topics de test
.venv/Scripts/python -m simulator --output-mode mqtt                            # run nominal, 8 min
```

| Option | Défaut | Rôle |
|---|---|---|
| `--source` | `data/raw/bidmc/Numerics.csv` | fichier source (doit s'appeler `Numerics.csv`) |
| `--reference-dir` | `data/reference/synthetic` | `assignments.csv` et `devices.csv` |
| `--runs-dir` | `runs/` (exclu de git) | manifestes et fichiers JSONL |
| `--output-mode` | `jsonl` | `jsonl` ou `mqtt` |
| `--output` | `<runs-dir>/<run_id>.messages.jsonl` | fichier JSONL |
| `--broker-host`, `--broker-port` | `127.0.0.1`, `1883` | MQTT. `127.0.0.1` plutôt que `localhost` : voir D76 |
| `--connect-timeout` | `10` s | délai maximal de la connexion MQTT **initiale**, TCP et CONNACK compris (§ 6 ter) |
| `--speed` | `1.0` | 1.0 = temps réel ; toute autre valeur fait du run un **run de test** (§ 5) |
| `--max-ticks` | aucun | limite le nombre de tops (essais) |
| `--allow-source-mismatch` | non | **dérogation** au contrôle SHA-256 (§ 4) |
| `--flush-timeout` | `10` s | attente maximale des accusés QoS 1 en fin de run |
| `--skew-warning-ms` | `250` ms | seuil d'avertissement lorsque `sent_time` précède `event_time` (§ 6 bis) ; n'interrompt jamais le rejeu |
| `--log-level` | `INFO` | niveau des logs |

**Codes de sortie** :

| Code | Signification |
|---|---|
| 0 | run terminé comme demandé (complet, ou limité volontairement par `--max-ticks`) |
| 1 | run incomplet (messages non acquittés ou publications refusées) |
| 2 | configuration, source ou référentiel invalide, ou connexion MQTT initiale impossible : **rien n'a été publié** |
| 130 | interruption (Ctrl+C) |

---

## 3. Architecture

```
simulator/
├── __init__.py    SIMULATOR_VERSION
├── __main__.py    python -m simulator
├── cli.py         arguments, contrôles préalables, assemblage, codes de sortie
├── config.py      SimulatorConfig (figée), valeurs par défaut, empreinte auditée
├── source.py      lecture stricte de Numerics.csv → SourceSample (couche LECTURE)
├── reference.py   assignments.csv + devices.csv → DeviceAssignment (couche LECTURE)
├── contract.py    construction et sérialisation des messages V1 (fonctions pures)
├── manifest.py    manifeste de run (D54, D62)
├── publisher.py   JsonlPublisher, MqttPublisher (couche PUBLICATION)
└── replay.py      ReplayRunner : boucle d'horloge unique pour les 53 flux (ORCHESTRATION)
```

Déroulement :
1. **Contrôles préalables.** Le SHA-256 de la source est vérifié. `Numerics.csv` est lu entièrement (17 ms), avec ses formats contrôlés strictement. `assignments.csv` doit correspondre exactement aux patients de la source. **Le moindre échec arrête tout, avec le code 2, avant toute publication** (D65, D66).
2. **Démarrage.** `run_id` (UUID v4) et `replay_start` (UTC, tronqué à la milliseconde) sont fixés. Le manifeste est écrit avec `status = running`.
3. **Boucle de tops.** Au top k, prévu à `t0 + k / speed` sur l'horloge monotone, chacun des 53 appareils, dans l'ordre des numéros de patient, émet son échantillon k. Un top en retard est publié immédiatement : **aucun échantillon n'est jamais sauté**.
4. **Fin.** Le simulateur attend les accusés de réception. Le manifeste est réécrit avec `status = completed` ou `incomplete`.

`patients.csv` n'est **pas lu** : le simulateur ne manipule aucune donnée démographique (D15). `room_id` n'apparaît pas dans les messages, qui n'acceptent aucune clé hors contrat.

### Correspondance avec le contrat

| Règle du contrat | Mise en œuvre |
|---|---|
| Cellule vide → `null` ; `93.0` → `93` ; aucune correction (D10, D50) | `source.parse_vital` : conversion textuelle stricte, toute autre forme est une erreur |
| `message_id` en UUID v5 (D42) | `contract.message_id` (espace de noms `ec3d2514-…`) |
| `run_id` en UUID v4 à la racine (D43) | `contract.new_run_id`, contrôlé par `RunContext` |
| `event_time = replay_start + sample_index s` (D46) | `contract.event_time` : ne dépend ni de `time_s` ni de `speed` |
| `sent_time` lu à la sérialisation (D47) | lu juste avant `serialize()`. Les octets sont produits une fois, puis publiés et retransmis à l'identique |
| `sequence` de 0 à 480, égal à `sample_index` (D48, D49) | compteur par appareil, avec contrôle d'égalité à chaque message |
| Format UTC `Z` à la milliseconde (D52) | `contract.format_utc_ms` (refuse les dates sans fuseau ou hors UTC) |
| QoS 1, `retain = false` (D31) | `contract.MQTT_QOS`, `contract.MQTT_RETAIN` |

---

## 4. Intégrité de la source (D66)

- Par défaut, le SHA-256 de `Numerics.csv` doit être égal à celui de la source auditée : `0f68a409…c0fd968`. Sinon, le simulateur s'arrête avec le code 2 sans rien publier.
- Seule l'option explicite **`--allow-source-mismatch`** permet une dérogation. Elle est alors :
  - **tracée dans les logs** (niveau WARNING, avec les deux empreintes) ;
  - **enregistrée dans le manifeste** : `source.sha256`, `source.expected_sha256`, `source.sha256_matches_expected = false`, `source.sha256_mismatch_accepted = true`.

## 5. Isolation des flux accélérés (D45, D69, D70, D72) : consignes pour l'Edge

| Vitesse | Mode | Racine du topic | Topic |
|---|---|---|---|
| `1.0` | normal | `smart-hospital` | `smart-hospital/v1/devices/{device_id}/vitals` (D30) |
| toute autre valeur | **test** | `smart-hospital-test` | `smart-hospital-test/v1/devices/{device_id}/vitals` |

**Garanties côté simulateur** :
- La racine du topic se **déduit de la vitesse**. **Aucune option** ne permet de publier un flux accéléré sous `smart-hospital/`.
- `ReplayRunner` refuse toute configuration où le mode test ne correspond pas à la vitesse ; un test le vérifie.
- `smart-hospital-test` est une racine **différente** : un abonnement `smart-hospital/#` ne la reçoit pas.
- Le manifeste enregistre `isolation.test_mode` et `isolation.topic_root`. Chaque message porte `replay.speed`.

**Consignes pour la future implémentation de l'Edge** (D70, D72) :
1. **Validée** (D70 point 2, D72) : l'Edge de production ne s'abonne **qu'à** `smart-hospital/v1/devices/+/vitals` : jamais `#`, jamais `+/v1/...`, jamais la racine de test.
2. **Proposée** (D70 point 3, à confirmer lors de la conception de l'Edge) : **seconde barrière**, l'Edge de production **rejette** tout message dont `replay.speed != 1.0`, même s'il arrive sur un topic de production. Ces messages ne doivent jamais être transmis à Kafka.
3. **Proposée** (D70 point 4) : si les flux de test doivent être traités, ils le sont par une instance de l'Edge **distincte**, sans sortie vers le Kafka de production. Un broker de test séparé est préférable.

L'isolation par topic a été vérifiée avec le broker réel (J2.3) : un rejeu accéléré de 25 493 messages arrive entièrement sous `smart-hospital-test/`, et un abonné à `smart-hospital/#` ne reçoit rien.

Un simple avertissement dans les logs n'est **pas** considéré comme une protection. Le simulateur en émet un, mais en plus de l'isolation par topic, pas à sa place.

## 6. Arrêt (Ctrl+C) et accusés (D68)

- **Ctrl+C**, ou un arrêt demandé par le programme, **arrête immédiatement la production** de nouveaux messages. Le sommeil entre les tops est découpé en tranches de 100 ms, ce qui le rend réactif sous Windows.
- Le simulateur attend ensuite les accusés QoS 1 pendant au plus `--flush-timeout` secondes. Un second Ctrl+C abandonne cette attente.
- Le manifeste est réécrit avec `status = incomplete` et les raisons de l'interruption :

| Raison | Cause |
|---|---|
| `interrupted` | Ctrl+C ou arrêt demandé |
| `max_ticks_limit` | `--max-ticks` inférieur à 481 |
| `unacknowledged_messages` | des accusés manquaient encore à la fin du délai |
| `publish_failures` | publications refusées par le client MQTT |

## 6 bis. Horloges : `sent_time` peut précéder `event_time` (D71)

Le simulateur utilise **deux horloges**, et leur rôle n'est pas modifié (D46, D47) :

| Horloge | Rôle |
|---|---|
| **Monotone** (`time.monotonic`) | **cadence** des tops : le top k est prévu à `t0 + k / speed` |
| **Système** (UTC) | `replay_start` (lu une fois) et `sent_time` (lu à la sérialisation de chaque message) |

`event_time = replay_start + sample_index s` suit la progression **nominale** de 1 s par top. `sent_time` suit l'horloge système. Si celle-ci avance **un peu moins vite** que l'horloge monotone, ou si elle est ajustée par petits sauts par la synchronisation horaire du système, l'écart `sent_time − event_time` diminue progressivement et **peut devenir légèrement négatif**. Le message semble alors envoyé un peu avant l'instant de mesure simulé.

**Mesure réelle** : premier run complet à vitesse 1.0, le 2026-12-17, sous Windows. L'écart diminue d'environ **0,21 ms par seconde** (−213 ppm) : il vaut +2 ms au début du run, −89 ms au top 480, et −101 ms au pire.

Décision (D71) : **ce comportement est conservé**.
- Le cadencement reste sur l'horloge monotone, qui ne subit pas les sauts de l'horloge système.
- **Aucune attente n'est ajoutée** pour aligner `sent_time` sur `event_time`.
- Le contrat V1 n'impose pas `sent_time ≥ event_time`.

En contrepartie, l'écart est **surveillé** :
- **Manifeste** : `stats.sent_minus_event_ms` contient `min`, `max` et `negative_count` (nombre de messages dont l'écart est négatif). Il contient aussi `warning_threshold_ms` et `beyond_warning_count` (nombre de messages au-delà du seuil). Les écarts sont en millisecondes entières, car les deux horodatages sont précis à la milliseconde.
- **Avertissement** : si `sent_time` précède `event_time` de plus de `--skew-warning-ms` (250 ms par défaut), un WARNING est émis **au premier dépassement**, puis un bilan à la fin du run. **Le rejeu n'est jamais interrompu.**

Conséquences pour les consommateurs (Edge, Databricks) : un `sent_time` légèrement antérieur à `event_time` n'est **pas une anomalie de données**. Un retard calculé par rapport à `sent_time` ou à `event_time` peut être faiblement négatif ; il ne faut pas le corriger dans les messages.

## 6 ter. Connexion MQTT, reconnexion et doublons (J2.3, D74)

Un seul client paho (MQTT 3.1.1, `clean_session = true`, keepalive 60 s, 100 messages en vol au plus) publie pour les 53 appareils (D61).

| Phase | Comportement |
|---|---|
| **Connexion initiale** | TCP puis CONNACK, le tout borné par `--connect-timeout` (10 s par défaut). En cas d'échec (refus, délai dépassé, connexion fermée avant CONNACK), le client est **fermé**, thread réseau compris, puis le simulateur s'arrête avec le code 2 : aucun run n'est démarré, aucun manifeste n'est écrit et rien n'est publié |
| **Coupure pendant le run** | le rejeu **continue** à la même cadence. paho conserve les messages QoS 1 non acquittés (et ceux publiés pendant la coupure) et les **renvoie après la reconnexion, avec des octets identiques** (`sent_time` compris, D47). Ils restent comptés « en attente » jusqu'à leur accusé |
| **Reconnexion** | automatique (thread réseau de paho) : délai de 1 s, doublé à chaque échec, **plafonné à 10 s** (120 s par défaut dans paho). Chaque perte et chaque reconnexion sont journalisées (WARNING) |
| **Fin de run** | attente des accusés (`--flush-timeout`), **puis** déconnexion volontaire (D68). Cette déconnexion n'est ni comptée ni signalée comme une perte |

**Doublons.** Après une coupure, un message déjà transmis par le broker mais dont l'accusé a été perdu est renvoyé. Un abonné peut donc le recevoir deux fois. Ce n'est pas une anomalie : les deux copies sont identiques à l'octet près, et l'Edge les supprime sur `message_id` (D56). Mesure lors du redémarrage du broker pendant un rejeu (quatre essais) : 12, 13, 18 et 3 doublons sur 25 493 messages, aucun message manquant. Le nombre varie selon l'instant de la coupure.

**Statistiques** (`stats.mqtt` du manifeste, `null` en JSONL) :

| Champ | Contenu |
|---|---|
| `disconnections` | pertes d'une connexion établie (la déconnexion volontaire de fin de run n'est pas comptée) |
| `reconnections` | connexions réussies après la première |
| `failed_reconnect_attempts` | tentatives de reconnexion échouées : TCP refusé, ou connexion fermée ou refusée avant CONNACK |

Ces compteurs sont aussi résumés dans les logs en fin de run lorsqu'ils ne sont pas nuls.

## 7. Sorties

### 7.1 Fichier JSONL (`runs/<run_id>.messages.jsonl`)

Chaque ligne est une enveloppe. Le champ `payload` contient **exactement les octets** qui seraient publiés sur MQTT :

```json
{"topic":"smart-hospital/v1/devices/MON-001/vitals","qos":1,"retain":false,"payload":{...message V1...}}
```

### 7.2 Manifeste (`runs/<run_id>.json`)

| Champ | Contenu |
|---|---|
| `run_id`, `mode`, `status`, `incomplete_reasons` | identification et état du run |
| `schema_version`, `simulator_version` | `1.0.0`, `0.1.0` |
| `replay_start`, `speed` | origine de `event_time`, vitesse |
| `isolation` | `test_mode`, `topic_root` |
| `source` | `dataset`, `file`, `sha256`, `expected_sha256`, `sha256_matches_expected`, `sha256_mismatch_accepted` |
| `expected_messages_total`, `expected_messages_per_device` | 25 493 ; 481 par appareil (calculés à partir des données) |
| `publisher` | type et paramètres de publication. En MQTT : hôte, port, `client_id`, protocole, `clean_session`, `max_inflight`, `connect_timeout_s`, `keepalive_s`, `reconnect_delay_s` (`min`, `max`) |
| `started_at`, `ended_at` | horloge réelle |
| `stats` | tops prévus, commencés et terminés ; messages publiés, acquittés, en attente, en échec ; retard maximal ; messages par appareil |
| `stats.sent_minus_event_ms` | `min`, `max`, `negative_count`, `warning_threshold_ms`, `beyond_warning_count` (§ 6 bis) |
| `stats.mqtt` | `disconnections`, `reconnections`, `failed_reconnect_attempts` (§ 6 ter) ; `null` en JSONL |

Le manifeste est un **support provisoire** (D62) : son transport vers l'Edge reste à concevoir (D55).

## 8. Tests

```bash
.venv/Scripts/python -m unittest discover -s tests -v
```

Les tests unitaires s'exécutent sans réseau ni broker : le client MQTT est remplacé par un faux client, et l'horloge par une horloge simulée. `jsonschema` est **obligatoire** ; les tests qui lisent `data/raw/` sont ignorés si la source est absente. Les **tests d'intégration** avec le broker réel (`tests/integration/`) sont **ignorés par défaut** et activés par `SMART_HOSPITAL_MQTT_IT=1` (D75, `docs/mosquitto.md`, § 7).

| Fichier | Ce qu'il vérifie |
|---|---|
| `test_source.py` | format strict, conversion sans imputation, ordre, numéros de ligne, `null` attendus, SHA-256 et dérogation |
| `test_reference.py` | correspondance un pour un patient → appareil ; refus des référentiels incohérents |
| `test_contract_builder.py` | exemples du contrat reproduits **à l'octet près** ; **25 493 messages validés par `jsonschema`** avec le vrai schéma ; fidélité à la source par relecture indépendante ; violations refusées |
| `test_replay.py` | run complet avec horloge simulée, échéances absolues, aucun échantillon sauté, isolation, Ctrl+C, manifeste ; écart `sent_time − event_time` avec une horloge système qui dérive : statistiques exactes, avertissement au-delà du seuil configurable, rejeu jamais interrompu, cadence et `event_time` inchangés |
| `test_publisher.py` | enveloppe JSONL ; MQTT avec faux client : QoS 1, octets inchangés, accusés, échecs de connexion, fermeture du client après un échec, délai de reconnexion plafonné à 10 s, compteurs de connexion, renvoi après reconnexion ; ligne de commande en MQTT : déconnexion **après** l'attente des accusés, `--connect-timeout` |
| `test_cli.py` | bout en bout en JSONL : 25 493 lignes, topics, codes de sortie, dérogation SHA-256, `stats.mqtt` nul |
| `integration/test_mqtt_integration.py` | avec Mosquitto réel (désactivés par défaut) : connexion, octets, QoS 1, `retain`, accusés, 25 493 messages sous la racine de test, aucun sous `smart-hospital/`, broker indisponible, redémarrage du broker pendant un rejeu |

## 9. Limites connues

- Après une coupure MQTT, un abonné peut recevoir des **doublons** (§ 6 ter) : leur suppression revient à l'Edge (D56), qui n'est pas encore développé.
- À une vitesse différente de 1.0, l'avertissement D71 (`sent_time` antérieur à `event_time`) se déclenche systématiquement, car `event_time` avance plus vite que le temps réel (D45). Il est sans objet pour ces runs de test, mais il est conservé tel quel (D71 inchangée).
- Les messages en file pour un abonné à session persistante sont sauvegardés à l'arrêt **normal** du broker. Un arrêt brutal (`docker kill`, panne) peut perdre ceux reçus depuis la dernière sauvegarde automatique (1 800 s).
- Avec `jsonschema` seul, le format `date-time` n'est pas vérifié (il faudrait le paquet `rfc3339-validator`). Les **expressions régulières** du schéma le contrôlent à sa place (D52), et elles sont bien vérifiées.
- Le manifeste n'est pas encore transmis à l'Edge (D55).
- `sent_time` peut être légèrement antérieur à `event_time` (§ 6 bis, D71). Ce comportement est connu, accepté et surveillé.
