# Simulateur IoT : mode Replay (contrat 2.0.0)

| | |
|---|---|
| **Version** | `simulator 0.5.0` (D115 : 0.5.0 sélection des patients, J2.4.2 ; 0.4.0 Replay Loop, J2.4.1-B ; 0.3.0 contrat 2.0.0 ; 0.1.0 et 0.2.0 contrat V1) |
| **Date** | 2026-12-20 (J2.4.2 : sélection des patients ; J2.4.1-B : Replay Loop ; J2.4.1-A : contrat 2.0.0) ; 2026-12-18 (J2.3 : intégration Mosquitto) ; 2026-12-17 (J2.2) |
| **Statut** | implémenté et testé en **JSONL** et en **MQTT réel** avec Mosquitto 2.0.23 ([`docs/mosquitto.md`](mosquitto.md)) ; J2.3 validé le 2026-12-18 ; J2.4.1-A et J2.4.1-B validés le 2026-12-20 ; J2.4.2 (sélection) implémenté le 2026-12-20, en attente de validation |
| **Contrat appliqué** | [`docs/contrat_json_v2.md`](contrat_json_v2.md), [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json) (D89 à D96). Le contrat V1 ([`docs/contrat_json_v1.md`](contrat_json_v1.md)) est archivé : il n'est plus émis |
| **Décisions** | D60 à D71 (section I), D72 à D76 (section J), D77 à D88 (section L), D89 à D96 (section M), D97 à D107 (section N, Replay Loop) et D108 à D116 (section O, sélection) de [`DECISION_LOG.md`](DECISION_LOG.md), en plus de D01 à D59 |
| **Audit préalable** | audit J2.2 (présenté le 2026-12-17) |

Le simulateur rejoue `data/raw/bidmc/Numerics.csv` : 53 moniteurs émettent chacun un message par seconde, pendant 481 s par passage. Par défaut, il fait un seul passage avec tous les patients ; il peut en faire N, ou boucler jusqu'à l'arrêt en MQTT (§ 6 quater), et ne rejouer qu'une sélection de patients (§ 6 septies). Il ne corrige rien, n'impute rien et ne supprime rien.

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

# Replay Loop (§ 6 quater)
.venv/Scripts/python -m simulator --loops 3 --speed 100                         # JSONL, 3 passages, 76 479 messages
.venv/Scripts/python -m simulator --output-mode mqtt --loops infinite           # jusqu'à Ctrl+C (MQTT seulement)

# Sélection des patients (§ 6 septies)
.venv/Scripts/python -m simulator --replay-patients 5 --speed 100                # Patient_1 à Patient_5, 2 405 messages
.venv/Scripts/python -m simulator --replay-patient-ids Patient_23,Patient_5      # émis dans l'ordre 5, puis 23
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
| `--loops` | `1` | nombre de passages (entier ≥ 1), ou `infinite` : boucle jusqu'à l'arrêt, **MQTT seulement** (§ 6 quater) |
| `--max-ticks` | aucun | plafond du tick global (essais) ; combiné avec `--loops`, le run s'arrête au premier des deux |
| `--max-pending` | `50000` | MQTT : arrêt protecteur si les messages non acquittés atteignent N (100 à 64 000) (§ 6 quinquies) |
| `--max-disconnected` | `300` s | MQTT : arrêt protecteur après N secondes de déconnexion continue (§ 6 quinquies) |
| `--replay-patients` | tous | les N premiers patients dans l'ordre numérique (§ 6 septies) ; exclusive avec `--replay-patient-ids` |
| `--replay-patient-ids` | aucune | liste explicite de `Patient_n`, séparés par des virgules et/ou des espaces (§ 6 septies) |
| `--allow-source-mismatch` | non | **dérogation** au contrôle SHA-256 (§ 4) |
| `--flush-timeout` | `10` s | attente maximale des accusés QoS 1 en fin de run |
| `--skew-warning-ms` | `250` ms | seuil d'avertissement (§ 6 bis) : à vitesse 1.0, `sent_time` antérieur à `event_time` ; à une autre vitesse, dérive de l'horloge système. N'interrompt jamais le rejeu |
| `--log-level` | `INFO` | niveau des logs |

**Codes de sortie** :

| Code | Signification |
|---|---|
| 0 | run terminé comme demandé : complet ; limité volontairement par `--max-ticks` ; ou boucle infinie arrêtée sur demande avec tous les messages acquittés (D78) |
| 1 | run incomplet : messages non acquittés, publications refusées, erreur interne (`internal_error`), arrêt protecteur (`pending_limit_exceeded`, `broker_unavailable`) |
| 2 | configuration, source ou référentiel invalide, sélection de patients invalide (§ 6 septies), connexion MQTT initiale ou verrou impossible, boucle infinie demandée en JSONL : **rien n'a été publié**, aucun manifeste. Une valeur non numérique est rejetée par l'analyseur d'arguments, avec le même code |
| 130 | arrêt demandé d'un run **fini** (Ctrl+C, SIGTERM, Ctrl+Break), ou arrêt forcé (second signal) |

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
├── contract.py    construction et sérialisation des messages 2.0.0 (fonctions pures)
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
| `1.0` | normal | `smart-hospital` | `smart-hospital/v2/devices/{device_id}/vitals` (D30, D92) |
| toute autre valeur | **test** | `smart-hospital-test` | `smart-hospital-test/v2/devices/{device_id}/vitals` |

**Garanties côté simulateur** :
- La racine du topic se **déduit de la vitesse**. **Aucune option** ne permet de publier un flux accéléré sous `smart-hospital/`.
- `ReplayRunner` refuse toute configuration où le mode test ne correspond pas à la vitesse ; un test le vérifie.
- `smart-hospital-test` est une racine **différente** : un abonnement `smart-hospital/#` ne la reçoit pas.
- Le manifeste enregistre `isolation.test_mode` et `isolation.topic_root`. Chaque message porte `simulation.speed` (anciennement `replay.speed`, D90) et `simulation.tick` (D91).

**Consignes pour la future implémentation de l'Edge** (D70, D72) :
1. **Validée** (D70 point 2, D72) : l'Edge de production ne s'abonne **qu'à** `smart-hospital/v2/devices/+/vitals` (D92) : jamais `#`, jamais `+/v2/...`, jamais la racine de test.
2. **Proposée** (D70 point 3, à confirmer lors de la conception de l'Edge) : **seconde barrière**, l'Edge de production **rejette** tout message dont `simulation.speed != 1.0`, même s'il arrive sur un topic de production. Ces messages ne doivent jamais être transmis à Kafka.
3. **Proposée** (D70 point 4) : si les flux de test doivent être traités, ils le sont par une instance de l'Edge **distincte**, sans sortie vers le Kafka de production. Un broker de test séparé est préférable.

L'isolation par topic a été vérifiée avec le broker réel (J2.3) : un rejeu accéléré de 25 493 messages arrive entièrement sous `smart-hospital-test/`, et un abonné à `smart-hospital/#` ne reçoit rien.

Un simple avertissement dans les logs n'est **pas** considéré comme une protection. Le simulateur en émet un, mais en plus de l'isolation par topic, pas à sa place.

## 6. Arrêt, accusés et fermeture contrôlée (D68, D78, D81, D102)

- **Ctrl+C, SIGTERM et Ctrl+Break** (Windows) sont convertis en **demande d'arrêt** par la ligne de commande, qui installe ses gestionnaires dans le **fil principal** seulement (un appel depuis un autre fil garde l'ancien comportement : `KeyboardInterrupt`). La production s'arrête à la **frontière du tick suivant** : le tick en cours est terminé, aucun message n'est produit à moitié. Le sommeil entre les ticks est découpé en tranches de 100 ms : l'arrêt est pris en compte en moins de 100 ms. Les gestionnaires précédents sont restaurés à la fin du run.
- Le simulateur attend ensuite les accusés QoS 1 pendant au plus `--flush-timeout` secondes. Un **second signal** force l'arrêt : il abandonne cette attente, ou interrompt la production au milieu d'un tick.
- **Statut final** : un run **fini** arrêté sur demande est `incomplete` (`interrupted`, code 130), quel que soit le signal, dont le nom est enregistré dans `termination.signal`. Une **boucle infinie** arrêtée sur demande est `completed` (code 0) si tous les messages produits sont acquittés, sinon `incomplete` (`unacknowledged_messages`, code 1) (D78).
- **Toute exception** pendant le run (publieur, écriture du manifeste, défaut interne), y compris pendant l'attente des accusés, conduit à une **fermeture contrôlée** : arrêt de la production, attente des accusés, manifeste final, fermeture du publieur, libération du verrou. Raison `internal_error`, code 1 ; type et message de l'exception dans `termination.error` (D81, D100).

| Raison | Cause |
|---|---|
| `interrupted` | arrêt demandé d'un run fini, arrêt forcé (second signal), Ctrl+C hors du fil principal |
| `max_ticks_limit` | `--max-ticks` a tronqué le plan |
| `pending_limit_exceeded` | arrêt protecteur : trop de messages non acquittés (§ 6 quinquies) |
| `broker_unavailable` | arrêt protecteur : déconnexion continue trop longue (§ 6 quinquies) |
| `internal_error` | exception pendant le run |
| `unacknowledged_messages` | des accusés manquaient encore à la fin du délai |
| `publish_failures` | publications refusées par le client MQTT |

La **cause de fin** de la production figure dans `termination.cause` : `plan_completed`, `max_ticks`, `stop_requested`, `pending_limit_exceeded`, `broker_unavailable`, `internal_error` ou `interrupted`.

## 6 bis. Horloges : `sent_time` peut précéder `event_time` (D71)

Le simulateur utilise **deux horloges**, et leur rôle n'est pas modifié (D46, D47) :

| Horloge | Rôle |
|---|---|
| **Monotone** (`time.monotonic`) | **cadence** des tops : le top k est prévu à `t0 + k / speed` |
| **Système** (UTC) | `replay_start` (lu une fois) et `sent_time` (lu à la sérialisation de chaque message) |

`event_time = replay_start + simulation.tick s` (D77, D91) suit la progression **nominale** de 1 s par top ; en passage unique, le tick vaut `sample_index`. `sent_time` suit l'horloge système. Si celle-ci avance **un peu moins vite** que l'horloge monotone, ou si elle est ajustée par petits sauts par la synchronisation horaire du système, l'écart `sent_time − event_time` diminue progressivement et **peut devenir légèrement négatif**. Le message semble alors envoyé un peu avant l'instant de mesure simulé.

**Mesure réelle** : premier run complet à vitesse 1.0, le 2026-12-17, sous Windows. L'écart diminue d'environ **0,21 ms par seconde** (−213 ppm) : il vaut +2 ms au début du run, −89 ms au top 480, et −101 ms au pire.

Décision (D71) : **ce comportement est conservé**.
- Le cadencement reste sur l'horloge monotone, qui ne subit pas les sauts de l'horloge système.
- **Aucune attente n'est ajoutée** pour aligner `sent_time` sur `event_time`.
- Le contrat (2.0.0, comme le V1) n'impose pas `sent_time ≥ event_time`.

En contrepartie, l'écart est **surveillé** :
- **Manifeste** : `stats.sent_minus_event_ms` contient `min`, `max` et `negative_count` (nombre de messages dont l'écart est négatif). Il contient aussi `warning_threshold_ms` et `beyond_warning_count` (nombre de messages au-delà du seuil). Les écarts sont en millisecondes entières, car les deux horodatages sont précis à la milliseconde.
- **Avertissement** : si `sent_time` précède `event_time` de plus de `--skew-warning-ms` (250 ms par défaut), un WARNING est émis **au premier dépassement**, puis un bilan à la fin du run. **Le rejeu n'est jamais interrompu.** Depuis la version 0.4.0, cet avertissement n'est émis qu'**à vitesse 1.0** (D105) : à une autre vitesse, l'écart est structurel (à vitesse 100, l'écart final vaut −(480 − 4,8) s, et le rejeu complet du 2026-12-20 avait émis 25 440 avertissements sans valeur). Les statistiques `stats.sent_minus_event_ms` sont inchangées, à toute vitesse.

**Dérive d'horloge, indépendante de la vitesse (D105, option B).**
- **Référence temporelle** : le couple (horloge système, horloge monotone) lu en `t0`, au début de la cadence.
- **Formule**, au début de chaque tick : `dérive = (système − système(t0)) − (monotone − t0)`, en millisecondes. L'accélération volontaire n'y apparaît pas : `speed` ne change que le rythme des ticks, pas la comparaison des deux horloges sur le même intervalle réel.
- **Manifeste** : `stats.clock.drift_ms` (`min`, `max`, `last`, `beyond_warning_count`) et `stats.clock.sent_minus_event_last_ms` (dernier écart).
- **Seuil** : `--skew-warning-ms`. À vitesse 1.0, l'avertissement d'écart ci-dessus couvre déjà ce phénomène ; à toute autre vitesse, un WARNING de dérive est émis au premier dépassement de `|dérive|`, puis un bilan final. Un phénomène, un avertissement.
- **Points de contrôle** (§ 7.2) : une ligne INFO donne la dérive courante, le dernier écart et le retard maximal des ticks de la fenêtre.
- **Aucune correction** : l'horloge n'est jamais corrigée et `event_time` n'est jamais réaligné (D80). Une correction exigerait une mesure sur un run long (INF-05) et une décision distincte.
- **Limites de la mesure** : sous Python 3.12 et Windows, les deux horloges ont une résolution de 15,6 ms (`GetTickCount64`, `GetSystemTimeAsFileTime`) : la dérive et le retard sont connus à environ ±16 ms près. Un saut de l'horloge système (synchronisation horaire) apparaît comme un saut de dérive. Le comportement de l'horloge monotone pendant une mise en veille de la machine n'a pas été vérifié.

Conséquences pour les consommateurs (Edge, Databricks) : un `sent_time` légèrement antérieur à `event_time` n'est **pas une anomalie de données**. Un retard calculé par rapport à `sent_time` ou à `event_time` peut être faiblement négatif ; il ne faut pas le corriger dans les messages.

## 6 quater. Replay Loop : passages et boucle infinie (D97 à D99, D106)

| Option | Effet |
|---|---|
| (aucune) ou `--loops 1` | **un passage** : comportement et messages identiques aux versions précédentes |
| `--loops N` | N passages consécutifs, dans **un seul run** (un `run_id`) |
| `--loops infinite` | boucle jusqu'à l'arrêt demandé (Ctrl+C, SIGTERM, Ctrl+Break), **en MQTT seulement** : refusée en JSONL, même avec `--max-ticks` (D79, D107) |
| `--max-ticks T` | plafond du tick global, combinable avec `--loops` : le run s'arrête au premier des deux |

Un passage dure `L` ticks, où `L` est la longueur du plus long enregistrement (481). Au tick `k`, chaque appareil émet l'échantillon `i = k mod L` (D97). Le fichier est lu et vérifié **une seule fois** ; `t0`, `replay_start` et `run_id` sont uniques pour tout le run.

| Grandeur | Portée | D'un passage à l'autre |
|---|---|---|
| `simulation.tick` | run | **continue** (481, 482… au passage 2), jamais remis à 0 |
| `sequence` | appareil | **continue**, +1 par message produit |
| `source.sample_index`, `source.line`, `source.time_s` | ligne rejouée | **reviennent** à leur valeur du passage 1 (D98) |
| `event_time` | run | `replay_start + tick s` : continu, sans retour en arrière |
| `sent_time` | message | instant de la sérialisation (D47), inchangé |
| `message_id` | message | `UUIDv5(run_id, device_id, sequence)` (D42) : nouveau à chaque message, identique lors d'une retransmission QoS 1 |

Exemple pour MON-001 sur 3 passages : `tick` 480 → `sample_index` 480, `sequence` 480 ; `tick` 481 → `sample_index` 0, `sequence` 481, `source.line` 2 ; `tick` 962 → `sample_index` 0, `sequence` 962. Trois passages produisent 3 × 53 × 481 = **76 479 messages**. La même ligne source rejouée au passage suivant reçoit un autre `message_id` : un doublon QoS 1 (même `message_id`, mêmes octets) ne peut jamais être confondu avec une répétition de boucle.

**Longueurs inégales (D99, stratégie S2).** Si un enregistrement est plus court que les autres (source dérogatoire, `--allow-source-mismatch`), l'appareil concerné **se tait** en fin de passage : aucun message, aucun numéro de `sequence` consommé. Tous les appareils reprennent ensemble au passage suivant. Pour un appareil de longueur `len_d` : `sequence = ℓ × len_d + i`, vérifié à chaque message (une violation est une erreur interne). Exemple (A de longueur 3, B de longueur 2, 2 passages) : B émet aux ticks 0, 1, 3 et 4 avec les `sequence` 0, 1, 2 et 3. Un écart d'`event_time` sans trou de `sequence` est un **silence**, pas une perte. La source auditée a 53 enregistrements de 481 échantillons : elle n'est pas concernée.

**Messages attendus** (manifeste) : `len_d × N` par appareil pour un run fini, même si `--max-ticks` le tronque (raison `max_ticks_limit`) ; pour une boucle infinie, les messages **produits**, connus à la fin du run (`null` pendant le run).

**Aucune reprise** (D106) : un run interrompu n'est jamais repris ; une nouvelle exécution est un nouveau run (nouveau `run_id`, `tick` et `sequence` à 0).

## 6 quinquies. Protection contre l'accumulation des messages non acquittés (MQTT, D101)

| Limite | Option | Défaut | Plage |
|---|---|---|---|
| Messages non acquittés (en vol, en file chez paho, conservés pendant une coupure) | `--max-pending` | 50 000 | 100 à 64 000 |
| Déconnexion **continue** du broker | `--max-disconnected` | 300 s | nombre > 0 |

- Les deux limites s'appliquent à **tous** les runs MQTT, finis comme infinis. Elles sont sans effet en JSONL (rien n'y est en attente).
- Elles sont contrôlées à la **frontière de tick**, avant toute production, dans cet ordre : protection, arrêt demandé, point de contrôle. Un arrêt protecteur ne laisse donc jamais de tick partiel.
- La durée de déconnexion est mesurée par l'ordonnanceur, sur son horloge monotone (injectable : les tests la simulent sans attendre 300 s), du premier tick où le client se déclare déconnecté jusqu'à la reconnexion.
- **Dépassement** : arrêt de la production, attente des accusés (`--flush-timeout`), manifeste `incomplete` avec la raison `pending_limit_exceeded` ou `broker_unavailable` (et `unacknowledged_messages` s'il reste des messages en attente), **code 1**. Un arrêt protecteur n'est **jamais** `completed`, même si l'attente finale fait acquitter tous les messages.
- **Mémoire mesurée** (cadrage J2.4.1-B, messages 2.0.0, objets paho sans réseau) : environ **2,3 Ko** par message en attente côté client, soit 60 Mo pour 25 493 messages, **116 Mo pour 50 000** et 151 Mo pour 65 535. Dans une boucle infinie, la file de paho est la seule structure qui pourrait croître sans borne : le seuil la borne.
- **Pourquoi 64 000 au plus** : paho numérote les messages en vol sur 16 bits (65 535 valeurs) et refuse un message dont le numéro est encore utilisé. Un contrôle à chaque frontière de tick laisse au plus « seuil + 999 appareils » messages en attente, toujours sous 65 535.
- **Limites** : un PUBACK signifie « reçu par le broker », pas « reçu par l'Edge ». Un abonné à session persistante voit au plus 100 000 messages en file chez Mosquitto (`max_queued_messages`, D73) : au-delà, le broker les abandonne sans que le simulateur le sache, et c'est l'Edge qui le détectera par les trous de `sequence`. Le débit de rattrapage après une longue coupure n'a pas encore été mesuré (test M-06).
- **Refus de paho** : chacun est compté (`publish_failures`) ; la journalisation se limite au premier refus, à un bilan au plus toutes les 60 s, puis à un bilan final.
- Manifeste : `limits` (`max_pending`, `max_disconnected_s`, `flush_timeout_s`) et `stats.protection` (`max_pending_observed`, `max_disconnected_s_observed`), `null` en JSONL.

## 6 sexies. Verrou de run et manifestes orphelins (D103)

- Pendant tout le run, le simulateur tient un **verrou exclusif** sur `runs/<run_id>.lock` (pris après la connexion, avant la première écriture du manifeste). Il le relâche puis supprime le fichier après l'écriture finale du manifeste. Le système d'exploitation libère le verrou à la mort du processus, quelle qu'en soit la cause. Sous Windows, le fichier ne peut pas être supprimé tant qu'il est verrouillé.
- `simulator.manifest.classify_run(runs_dir, run_id)` classe un run **en lecture seule** (aucun fichier créé ni modifié) : `terminated` (statut final), `active` (verrou détenu), `orphaned` (manifeste `running`, verrou libre : le processus est mort sans écriture finale), `indeterminate` (fichier de verrou absent : manifeste copié ou ancien). Aucune règle n'est fondée sur l'âge d'un fichier.
- Le statut `abandoned` est **réservé** : le simulateur ne l'écrit jamais, et aucune commande de marquage n'existe encore.
- La garantie « jamais `running` après l'arrêt du processus » vaut pour les arrêts **interceptables** (fin normale, Ctrl+C, SIGTERM, Ctrl+Break, exception). Un arrêt brutal (SIGKILL, `TerminateProcess`, coupure de courant) laisse le manifeste à `running`, et le run est alors reconnu comme orphelin.

## 6 septies. Sélection des patients Replay (J2.4.2, D108 à D114)

| Option | Effet |
|---|---|
| (aucune) | **tous les patients** de la source (53) : comportement par défaut, inchangé |
| `--replay-patients N` | les **N premiers patients** dans l'ordre numérique de `Patient_id` (Patient_1 à Patient_N), N de 1 au nombre de patients de la source |
| `--replay-patient-ids ID [ID ...]` | une **liste explicite** de `Patient_n`, séparés par des virgules et/ou des espaces |

- Les deux options sont **exclusives**. Elles se combinent avec `--loops`, `--max-ticks`, `--speed`, `--output-mode` et les options de protection.
- **Ordre d'émission** : toujours l'ordre numérique des patients, quel que soit l'ordre de la liste. `--replay-patient-ids Patient_23,Patient_5,Patient_13` émet, à chaque tick, Patient_5, puis Patient_13, puis Patient_23.
- **Identités inchangées** : `patient_id`, `device_id` (issu de `assignments.csv`), `source.line`, `source.time_s` et `source.sample_index` sont ceux du run complet ; aucune renumérotation, aucun CSV modifié.
- **Syntaxe de la liste** (D109) : les arguments sont réunis par une espace, puis découpés aux virgules ; un segment vide est refusé. Toutes ces formes sont équivalentes, sous PowerShell comme sous bash :

```powershell
--replay-patient-ids Patient_23,Patient_5
--replay-patient-ids Patient_23 Patient_5
--replay-patient-ids Patient_23, Patient_5      # PowerShell la transmet en deux arguments, sans virgule
--replay-patient-ids "Patient_23,Patient_5"
```

- **Contrôles sur le jeu complet** (D111) : le SHA-256, le format de toutes les lignes et la correspondance exacte entre la source et les affectations sont vérifiés **avant** la sélection. Un patient non sélectionné mais non conforme bloque le run (code 2).
- **Erreurs** (D110), toutes avec le **code 2**, sans aucun message, manifeste ni fichier de verrou, et sans correction silencieuse :

| Cas | Exemple | Détecté |
|---|---|---|
| N < 1, ou N non numérique | `--replay-patients 0`, `--replay-patients abc` | avant toute lecture de fichier |
| identifiant malformé (motif `^Patient_[1-9][0-9]*$`) | `Patient_01`, `patient_5`, `MON-005` | avant toute lecture de fichier |
| liste vide, segment vide, doublon | `""`, `Patient_5,,Patient_13`, `Patient_5,Patient_5` | avant toute lecture de fichier |
| les deux options ensemble | `--replay-patients 5 --replay-patient-ids Patient_1` | avant toute lecture de fichier |
| N supérieur au nombre de patients de la source | `--replay-patients 54` | après les contrôles du jeu complet |
| identifiant absent de la source | `--replay-patient-ids Patient_99` | après les contrôles du jeu complet |

- **Messages** : avec la même horloge et le même `run_id`, les messages d'un patient sélectionné sont **identiques à l'octet près** à ceux du run complet. La longueur d'un passage `L` est celle du plus long enregistrement **sélectionné** (D112). Limite acceptée : avec des enregistrements de longueurs inégales (source dérogatoire), au moins deux passages et une sélection qui exclut le plus long, les ticks des passages suivants diffèrent de ceux du run complet. La source auditée (53 × 481) n'est pas concernée.
- **Manifeste** (D113) : élément `replay_selection`, toujours présent (§ 7.2). Les messages attendus et les statistiques par appareil ne concernent que les appareils retenus ; `source.sha256` reste celui du fichier complet.
- **Implémentation** : module `simulator/selection.py` (fonction pure `select_replay_patients`), appelé par `cli.run` entre `resolve` et la construction de `ReplayRunner` ; `source.py` et `reference.py` sont inchangés (D111).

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
{"topic":"smart-hospital/v2/devices/MON-001/vitals","qos":1,"retain":false,"payload":{...message 2.0.0...}}
```

### 7.2 Manifeste (`runs/<run_id>.json`)

| Champ | Contenu |
|---|---|
| `run_id`, `mode`, `status`, `incomplete_reasons` | identification et état du run |
| `schema_version`, `simulator_version` | `2.0.0`, `0.5.0` |
| `replay_start`, `speed` | origine de `event_time`, vitesse |
| `isolation` | `test_mode`, `topic_root` |
| `source` | `dataset`, `file`, `sha256`, `expected_sha256`, `sha256_matches_expected`, `sha256_mismatch_accepted` |
| `expected_messages_total`, `expected_messages_per_device` | `len_d × N` par appareil (25 493 et 481 pour un passage) ; boucle infinie : messages produits, `null` pendant le run (§ 6 quater) |
| `publisher` | type et paramètres de publication. En MQTT : hôte, port, `client_id`, protocole, `clean_session`, `max_inflight`, `connect_timeout_s`, `keepalive_s`, `reconnect_delay_s` (`min`, `max`) |
| `started_at`, `ended_at` | horloge réelle |
| `stats` | tops prévus, commencés et terminés ; messages publiés, acquittés, en attente, en échec ; retard maximal ; messages par appareil |
| `stats.sent_minus_event_ms` | `min`, `max`, `negative_count`, `warning_threshold_ms`, `beyond_warning_count` (§ 6 bis) |
| `stats.mqtt` | `disconnections`, `reconnections`, `failed_reconnect_attempts` (§ 6 ter) ; `null` en JSONL |
| `stats.protection` | `max_pending_observed`, `max_disconnected_s_observed` (§ 6 quinquies) ; `null` en JSONL |
| `stats.clock` | `drift_ms` (`min`, `max`, `last`, `beyond_warning_count`), `sent_minus_event_last_ms` (§ 6 bis) |
| `updated_at` | instant de la dernière écriture du manifeste |
| `plan` | `loops_requested` (`null` si infini), `ticks_per_loop`, `ticks_planned`, `max_ticks`, `loops_completed` |
| `termination` | `cause`, `signal`, `error` (§ 6) ; `null` pendant le run |
| `limits` | `max_pending`, `max_disconnected_s`, `flush_timeout_s` (MQTT) ; `null` en JSONL |
| `liveness` | `lock_file`, `pid` (informatif), `checkpoint_interval_s` (§ 6 sexies) |
| `replay_selection` | `strategy` (`all`, `count` ou `ids`), `requested` (`null`, N, ou la liste dans l'ordre saisi), `patient_ids` et `device_ids` (ordre numérique), `count` ; toujours présent (§ 6 septies) |

Le manifeste est écrit au démarrage (`running`) puis à la fin. Dans les runs à plusieurs passages ou infinis, il est aussi réécrit à chaque **point de contrôle** : au premier tick dont l'échéance planifiée atteint 60 s, 120 s, etc. (D104). Le nombre d'écritures est donc déterministe : 2 pour un passage, 26 pour 3 passages à vitesse 1.0. Toutes les clés des versions précédentes sont conservées, avec la même forme (D100).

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
| `test_replay_loop.py` | Replay Loop : passage unique inchangé (empreintes V1 et 2.0.0), 3 passages (76 479 messages validés), tick, `sequence`, `sample_index` et `event_time`, longueurs inégales, `--max-ticks`, arrêts, points de contrôle, manifeste additif, vecteurs `message_id`, doublon QoS 1 contre répétition de boucle, dérive à vitesse 1.0 et 10, invariants des compteurs |
| `test_replay_stop.py` | erreur interne et fermeture contrôlée, refus de paho, seuil de messages en attente, déconnexion continue, erreurs d'écriture du manifeste et de l'attente des accusés, protocole `pending()` / `is_connected()`, verrou et manifeste orphelin (sous-processus tué) |
| `test_selection.py` | sélection : syntaxe de la liste (formes PowerShell et bash), ordre numérique et non lexical, erreurs sans correction, entrées jamais modifiées, contrôles de la configuration ; avec la source réelle : défaut inchangé (empreintes), identité à l'octet avec le run complet, liste explicite, manifeste, deux passages, déterminisme, 53 patients, longueurs inégales |
| `test_cli_selection.py` | bout en bout : `--replay-patients 5` (2 405 lignes), entrées invalides (code 2, rien de publié), contrôles sur le jeu complet (format, SHA-256, affectations), syntaxes de la liste, sélection avec `--loops` et `--max-ticks`, MQTT avec faux client, aide |
| `test_cli_loop.py` | bout en bout : 2 passages en JSONL, `--loops` et `--max-ticks`, refus de la boucle infinie en JSONL, validation des options, aide, boucle infinie en MQTT (faux client), arrêts protecteurs, **vrais signaux** SIGINT, SIGTERM et SIGBREAK, second signal, verrou pendant le run |
| `integration/test_mqtt_integration.py` | avec Mosquitto réel (désactivés par défaut) : connexion, octets, QoS 1, `retain`, accusés, 25 493 messages sous la racine de test, aucun sous `smart-hospital/`, broker indisponible, redémarrage du broker pendant un rejeu ; J2.4.1-B : 2 passages, redémarrage au second passage, boucle infinie arrêtée par un vrai signal, arrêts protecteurs (broker arrêté) |

## 9. Limites connues

- Après une coupure MQTT, un abonné peut recevoir des **doublons** (§ 6 ter) : leur suppression revient à l'Edge (D56), qui n'est pas encore développé.
- Depuis la version 0.4.0, l'avertissement D71 n'est émis qu'à vitesse 1.0 ; à une autre vitesse, la dérive d'horloge est surveillée à sa place (D105, § 6 bis).
- Après une mise en veille de la machine, les ticks en retard sont rattrapés **sans saut** (règle existante) : une rafale de messages, un retard maximal élevé et, si les accusés ne suivent pas, un arrêt protecteur possible (§ 6 quinquies).
- Le verrou de run est fiable sur la machine du run et sur un disque local ; un manifeste lu sur une autre machine est classé `indeterminate` (§ 6 sexies). Le verrou POSIX (`fcntl.flock`) n'a pas été testé sur cette machine Windows.
- La fermeture de la fenêtre de console sous Windows n'est pas interceptée : le run devient orphelin (§ 6 sexies).
- Sélection et longueurs inégales : avec une source dérogatoire, au moins deux passages et une sélection qui exclut le plus long enregistrement, les ticks des passages suivants diffèrent de ceux du run complet (D112, § 6 septies).
- Les messages en file pour un abonné à session persistante sont sauvegardés à l'arrêt **normal** du broker. Un arrêt brutal (`docker kill`, panne) peut perdre ceux reçus depuis la dernière sauvegarde automatique (1 800 s).
- Avec `jsonschema` seul, le format `date-time` n'est pas vérifié (il faudrait le paquet `rfc3339-validator`). Les **expressions régulières** du schéma le contrôlent à sa place (D52), et elles sont bien vérifiées.
- Le manifeste n'est pas encore transmis à l'Edge (D55).
- `sent_time` peut être légèrement antérieur à `event_time` (§ 6 bis, D71). Ce comportement est connu, accepté et surveillé.
