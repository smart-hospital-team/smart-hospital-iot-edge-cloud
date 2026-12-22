# Simulateur IoT : modes Replay, Synthetic et Hybrid (contrat 2.0.0)

| | |
|---|---|
| **Version** | `simulator 0.10.0` (J2.5.2-D : 0.10.0 anomalies de données Synthetic, D174 ; J2.5.2-B : 0.9.0 injections techniques, D167 ; J2.5.2-A : 0.8.0 Scenario Engine minimal, D161 ; J2.4.4 : 0.7.0 mode Hybrid, règle D115 ; D125 : 0.6.0 mode Synthetic, J2.4.3 ; D115 : 0.5.0 sélection des patients, J2.4.2 ; 0.4.0 Replay Loop, J2.4.1-B ; 0.3.0 contrat 2.0.0 ; 0.1.0 et 0.2.0 contrat V1). Générateur `smart-hospital-synthetic` 1.0.0, versionné à part |
| **Date** | 2026-12-22 (J2.5.2-D : anomalies de données, version 0.10.0 ; J2.5.2-B : injections techniques, version 0.9.0) ; 2026-12-21 (J2.5.2-A : Scenario Engine minimal, version 0.8.0 ; J2.4.4 : mode Hybrid, version 0.7.0 ; J2.4.3-D : documentation, version 0.6.0) ; 2026-12-20 (J2.4.3-A à C : mode Synthetic ; J2.4.2 : sélection des patients ; J2.4.1-B : Replay Loop ; J2.4.1-A : contrat 2.0.0) ; 2026-12-18 (J2.3 : intégration Mosquitto) ; 2026-12-17 (J2.2) |
| **Statut** | implémenté et testé en **JSONL** et en **MQTT réel** avec Mosquitto 2.0.23 ([`docs/mosquitto.md`](mosquitto.md)) ; J2.3 validé le 2026-12-18 ; J2.4.1-A et J2.4.1-B validés le 2026-12-20 ; J2.4.2 (sélection) validé le 2026-12-20 ([`reports/J2.4.2_VALIDATION.md`](../reports/J2.4.2_VALIDATION.md)) ; J2.4.3 (mode Synthetic) **clôturé** le 2026-12-21 ([`reports/J2.4.3_VALIDATION.md`](../reports/J2.4.3_VALIDATION.md)). Campagne MQTT réelle du 2026-12-21 sur la version 0.6.0, avec Mosquitto 2.0.23 : les **15 tests d'intégration automatisés** réussissent (Replay) ; un **contrôle ponctuel distinct** du mode Synthetic, hors suite automatisée, a publié et reçu 3 367 messages valides (25 vérifications sur 25) ([`reports/J2.4.3_MQTT_VALIDATION.md`](../reports/J2.4.3_MQTT_VALIDATION.md)). J2.4.4 (mode Hybrid) **implémenté et validé** en sous-jalons A à C ([`reports/J2.4.4_A_VALIDATION.md`](../reports/J2.4.4_A_VALIDATION.md), [`B`](../reports/J2.4.4_B_VALIDATION.md), [`C`](../reports/J2.4.4_C_VALIDATION.md)) ; documentation et version 0.7.0 en J2.4.4-D ; J2.4.4 **clôturé** le 2026-12-21. Campagne MQTT réelle de J2.4.4-C (Mosquitto 2.0.23, version 0.6.0 du code, identique hors constante de version) : **16 tests d'intégration sur 16**, dont M-03 (Hybrid 53 + 7), dimensionnement et vrai Ctrl+C (§ 6, § 6 nonies). J2.4.5 (A, B et C validés ; clôture documentaire en D, 2026-12-21) : arrêts vérifiés sous **Linux** (WSL2 Ubuntu 26.04, Python 3.12.7) avec de vrais SIGINT et SIGTERM envoyés par un autre processus (§ 6) ; mode Synthetic seul validé sur le broker réel par M-08 (§ 6 octies, § 8) ; J2.4.5 **clôturé** le 2026-12-21 (note R.3 du journal). J2.5.0 (cadrage de la gestion des anomalies) **clôturé** le 2026-12-21 (note S.3). J2.5.1 (Edge minimal, composant distinct [`edge/`](../edge/), décrit dans [`edge.md`](edge.md)) **clôturé, validé avec réserves** (notes W et W.1). J2.5.2 **clôturé, validé avec réserves** le 2026-12-22 (note AB.2). Côté simulateur, J2.5.2 a livré le Scenario Engine : injections techniques et anomalies de données Synthetic (§ 6 decies, versions 0.8.0 à 0.10.0). L'instance de test de l'Edge et l'évaluateur des scénarios ([`evaluator/`](../evaluator/README.md)) sont des composants distincts. J2.5.3 (Edge → Kafka) **non commencé** : Kafka, Bronze, Silver et Gold ne sont pas implémentés |
| **Contrat appliqué** | [`docs/contrat_json_v2.md`](contrat_json_v2.md), [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json) (D89 à D96), pour les trois modes. Le contrat V1 ([`docs/contrat_json_v1.md`](contrat_json_v1.md)) est archivé : il n'est plus émis |
| **Décisions** | D60 à D71 (section I), D72 à D76 (section J), D77 à D88 (section L), D89 à D96 (section M), D97 à D107 (section N, Replay Loop), D108 à D116 (section O, sélection), D117 à D131 (section P, mode Synthetic) D132 à D136 (section Q, mode Hybrid), D143 à D149 (section S, anomalies) D161 à D166 (section X, Scenario Engine minimal) et D167 à D169 (section Y, injections techniques) de [`DECISION_LOG.md`](DECISION_LOG.md), en plus de D01 à D59 |
| **Rôle de ce document** | **référence** de l'utilisation (options, codes de sortie, sorties, manifeste, limites) et de l'**architecture implémentée** (§ 3), selon D131. Le modèle du générateur Synthetic est décrit dans [`generateur_synthetic.md`](generateur_synthetic.md) ; la conception J2.4 et son historique, dans [`J2.4_ARCHITECTURE_CIBLE.md`](J2.4_ARCHITECTURE_CIBLE.md) |
| **Audit préalable** | audit J2.2 (présenté le 2026-12-17) |

Le simulateur a trois modes, choisis par `--mode` :
- **Replay** (défaut) : il rejoue `data/raw/bidmc/Numerics.csv`. 53 moniteurs émettent chacun un message par seconde, pendant 481 s par passage. Par défaut, il fait un seul passage avec tous les patients ; il peut en faire N, ou boucler jusqu'à l'arrêt en MQTT (§ 6 quater), et ne rejouer qu'une sélection de patients (§ 6 septies). Il ne corrige rien, n'impute rien et ne supprime rien.
- **Synthetic** : il génère en mémoire K patients synthétiques (1 à 499), à partir d'une graine, sans lire `data/raw` (§ 6 octies). Ces séries sont des **données de simulation logicielle, non cliniques**.
- **Hybrid** : il exécute dans le **même run** les patients Replay sélectionnés (tous par défaut) **puis** K patients synthétiques, avec un seul ordonnanceur, une seule horloge et un seul `run_id` (§ 6 nonies).

Les trois modes partagent le même ordonnanceur, le même contrat 2.0.0, les mêmes topics, les mêmes arrêts, protections et manifestes.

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

`data/raw/` n'est pas versionné : pour le mode Replay, il faut placer `Numerics.csv` dans `data/raw/bidmc/` (son SHA-256 est vérifié). Le mode Synthetic n'en a pas besoin ; il exige seulement les trois référentiels de `data/reference/synthetic/` (versionnés), pour le contrôle des collisions.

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

# Source explicite (mode Replay)
.venv/Scripts/python -m simulator --source data/raw/bidmc/Numerics.csv --max-ticks 3

# Mode Synthetic (§ 6 octies) : K patients, graine fournie ou tirée
.venv/Scripts/python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5
.venv/Scripts/python -m simulator --mode synthetic --synthetic-patients 7 --max-ticks 5      # graine tirée, journalisée
.venv/Scripts/python -m simulator --mode synthetic --synthetic-patients 3 --loops 2 --speed 1000   # 2 886 messages

# Mode Hybrid (§ 6 nonies) : patients Replay (tous par défaut), puis K patients synthétiques, dans le même run
.venv/Scripts/python -m simulator --mode hybrid --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5           # 53 + 7 : 300 messages
.venv/Scripts/python -m simulator --mode hybrid --replay-patients 5 --synthetic-patients 3 --loops 2 --speed 1000  # 7 696 messages
```

| Option | Défaut | Rôle |
|---|---|---|
| `--mode` | `replay` | `replay` (rejeu de `Numerics.csv`), `synthetic` (générateur, § 6 octies) ou `hybrid` (les deux dans le même run, § 6 nonies). Toute autre valeur (casse comprise : `HYBRID`) est refusée par l'analyseur d'arguments (D126, D133) |
| `--source` | `data/raw/bidmc/Numerics.csv` en modes Replay et Hybrid | fichier source (doit s'appeler `Numerics.csv`). **Refusée en mode Synthetic**, même avec le chemin par défaut (D127) |
| `--reference-dir` | `data/reference/synthetic` | référentiels : `assignments.csv` et `devices.csv` en mode Replay ; `devices.csv`, `assignments.csv` et `rooms.csv` en modes Synthetic et Hybrid (contrôle des collisions, D129) |
| `--synthetic-patients` | aucun | modes Synthetic et Hybrid, **obligatoire** : nombre K de patients synthétiques, de 1 à 499. Refusée en mode Replay |
| `--synthetic-seed` | tirée | modes Synthetic et Hybrid : graine, entier de 0 à 2^53 − 1 ; absente, elle est tirée, journalisée et enregistrée au manifeste. Refusée en mode Replay |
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
| `--replay-patients` | tous | modes Replay et Hybrid : les N premiers patients dans l'ordre numérique (§ 6 septies) ; exclusive avec `--replay-patient-ids` |
| `--replay-patient-ids` | aucune | modes Replay et Hybrid : liste explicite de `Patient_n`, séparés par des virgules et/ou des espaces (§ 6 septies) |
| `--allow-source-mismatch` | non | modes Replay et Hybrid : **dérogation** au contrôle SHA-256 (§ 4) |
| `--flush-timeout` | `10` s | attente maximale des accusés QoS 1 en fin de run. À forte cadence, la file d'envoi peut demander plus de 10 s pour se vider (§ 6 nonies, dimensionnement) |
| `--skew-warning-ms` | `250` ms | seuil d'avertissement (§ 6 bis) : à vitesse 1.0, `sent_time` antérieur à `event_time` ; à une autre vitesse, dérive de l'horloge système. N'interrompt jamais le rejeu |
| `--log-level` | `INFO` | niveau des logs (`DEBUG`, `INFO`, `WARNING`, `ERROR`). La graine tirée du mode Synthetic est journalisée au niveau INFO |
| `--scenario` | aucun | définition de scénario JSON (format 1), de `scenarios/` ou externe (§ 6 decies). Le run publie sous la racine de test à **toute** vitesse (D146), doit être fini, et écrit la vérité terrain. Injections techniques (0.9.0) ; anomalies de données sur les appareils Synthetic (0.10.0, D174) |

Les options de durée, de vitesse, de sortie, de broker et de protection valent pour les trois modes (D127, D133). `--version` affiche `simulator 0.10.0`.

**Codes de sortie** :

| Code | Signification |
|---|---|
| 0 | run terminé comme demandé : complet ; limité volontairement par `--max-ticks` ; ou boucle infinie arrêtée sur demande avec tous les messages acquittés (D78) |
| 1 | run incomplet : messages non acquittés (sauf arrêt demandé d'un run fini : code 130), publications refusées, erreur interne (`internal_error`), arrêt protecteur (`pending_limit_exceeded`, `broker_unavailable`) |
| 2 | configuration, source ou référentiel invalide, sélection de patients invalide (§ 6 septies), options du mode Synthetic invalides ou incompatibles avec le mode, référentiel manquant ou invalide, collision entre identités Synthetic et référentiels (§ 6 octies, § 6 nonies), connexion MQTT initiale ou verrou impossible, boucle infinie demandée en JSONL : **rien n'a été publié**, aucun manifeste. Une valeur non numérique ou un mode inconnu est rejeté par l'analyseur d'arguments, avec le même code |
| 130 | arrêt demandé d'un run **fini** (Ctrl+C, SIGTERM, Ctrl+Break), même si des accusés manquent (raisons `interrupted` et `unacknowledged_messages`), ou arrêt forcé (second signal) (D102) |

---

## 3. Architecture (telle qu'implémentée)

Cette section est la **référence** de l'architecture réellement implémentée (D131). [`J2.4_ARCHITECTURE_CIBLE.md`](J2.4_ARCHITECTURE_CIBLE.md) en garde la conception, l'historique (dont la conception d'origine du mode Hybrid, implémenté en J2.4.4) et la cible future (Scenario Engine).

```
simulator/
├── __init__.py    SIMULATOR_VERSION (seule déclaration de la version)
├── __main__.py    python -m simulator
├── cli.py         arguments, contrôles préalables, graine, assemblage, signaux, codes de sortie
├── config.py      SimulatorConfig (figée) : valeurs par défaut, empreinte auditée, contrôles des options et des modes
├── source.py      lecture stricte de Numerics.csv → SourceSample (couche LECTURE, mode Replay)
├── reference.py   assignments.csv + devices.csv → DeviceAssignment (Replay) ; load_reference_ids,
│                  find_collisions : identifiants des trois référentiels, rooms.csv compris (Synthetic, D129)
├── selection.py   sélection des patients Replay, fonction pure (J2.4.2, D108 à D113)
├── synthetic.py   générateur smart-hospital-synthetic 1.0.0 : SyntheticSeries, SyntheticGenerator (J2.4.3-A)
├── contract.py    construction et sérialisation des messages 2.0.0 : build_message (Replay),
│                  build_synthetic_message (Synthetic) ; fonctions pures
├── manifest.py    manifeste de run (D54, D62, D100, D113, D123, D148), verrou de vivacité (D103)
├── publisher.py   protocole Publisher ; JsonlPublisher, MqttPublisher (couche PUBLICATION)
├── scenario.py    Scenario Engine (J2.5.2-A et B, D161 à D169) : définition, actions, validation, dérivation SHA-256,
│                  compteurs, vérité terrain (§ 6 decies)
├── scenario_publisher.py  décorateur ScenarioPublisher : drop, duplicate, delay, reorder, alter (D168)
└── replay.py      ReplayRunner : ordonnanceur unique ; flux PatientStream (ReplayStream, SyntheticStream), seuls ou
                   ensemble (Hybrid)
```

**Composants de l'ordonnanceur** (`simulator/replay.py`, D121) :

| Élément | Rôle |
|---|---|
| `PatientStream` (protocole) | flux d'un patient, dont l'ordonnanceur ignore l'origine : `assignment` (`patient_id`, `device_id` ; affectation et chambre pour les logs), `topic`, `length` (longueur de l'enregistrement, `None` pour un flux continu), `sample_at(k, loop_index, i, sequence)`, `build(ctx, sample, sequence, tick=, sent_time=)`. La couture du futur Scenario Engine se situe entre `sample_at` et `build` (P30) |
| `ReplayStream` | un enregistrement de `Numerics.csv` : rend l'échantillon `i`, ou `None` (silence) au-delà de sa longueur ; vérifie l'invariant D99 (`sample_index = i`, `sequence = ℓ × len_d + i`) ; construit le message par `build_message` |
| `SyntheticStream` | une `SyntheticSeries` : un échantillon à **chaque** tick, jamais de silence ; vérifie `sequence = tick = pas du générateur` (D121) ; construit le message par `build_synthetic_message` |
| `ReplayRunner` | l'ordonnanceur. Mode Replay : `ReplayRunner(recordings, assignments, publisher, integrity, …)`, un `ReplayStream` par patient retenu, dans l'ordre numérique. Mode Synthetic : `recordings` et `assignments` vides, `integrity = None`, paramètre `synthetic=` (un `SyntheticGenerator` neuf) et `synthetic_seed_origin` ; un `SyntheticStream` par patient, dans l'ordre des `k_s`. **Mode Hybrid** (D134) : les enregistrements, `integrity` **et** `synthetic=` ; une seule liste, les `ReplayStream` d'abord, puis les `SyntheticStream`. Le mode (`replay`, `synthetic` ou `hybrid`) se déduit des flux présents. Tout `device_id` ou `patient_id` en double est refusé, toutes sources confondues (D120) |

**Ordonnanceur commun.** Une seule boucle d'horloge pour tous les flux : le tick `k` est prévu à `t0 + k / speed` sur l'horloge monotone. À chaque frontière de tick, avant toute production : protection (D101), arrêt demandé (D102), point de contrôle du manifeste (D104). Puis chaque flux, dans l'ordre, reçoit `sample_at(k, ℓ, i, sequence)`, avec `ℓ, i = divmod(k, L)`. `L` est la longueur du plus long enregistrement **Replay** dès qu'il y a du Replay, en Replay comme en Hybrid (D97, D112, D134), et 481 ticks sans Replay (`SYNTHETIC_TICKS_PER_LOOP`, D121). La boucle n'a aucune branche selon l'origine des flux.

**Construction et publication des messages.** Pour chaque échantillon rendu : `sent_time` est lu sur l'horloge système ; `build` produit le message 2.0.0 ; `serialize` le convertit en octets, une seule fois ; le publieur le publie sur le topic du flux, en QoS 1, sans `retain`. `JsonlPublisher` écrit une enveloppe par ligne (§ 7.1). `MqttPublisher` publie par un client paho unique (§ 6 ter). La fin du run attend les accusés, puis écrit le manifeste final.

Déroulement :
1. **Contrôles préalables**, tous avant la création d'un fichier. **Le moindre échec arrête tout, avec le code 2, avant toute publication** (D65, D66, D110, D127, D129).
   - Options : `SimulatorConfig` contrôle les valeurs, les exclusions et la cohérence avec le mode, avant toute lecture de fichier.
   - **Replay** : le SHA-256 de la source est vérifié. `Numerics.csv` est lu entièrement (17 ms), avec ses formats contrôlés strictement. `assignments.csv` doit correspondre exactement aux patients de la source. La sélection est appliquée ensuite (D111).
   - **Synthetic** : aucune lecture de `data/raw`. Les identifiants des trois référentiels sont lus, et les identités Synthetic sont comparées à ceux-ci. La graine est fixée (fournie ou tirée), puis le générateur est créé.
   - **Hybrid** : les contrôles Replay, **puis** les contrôles Synthetic, dans cet ordre (D133, D134).
2. **Démarrage.** `run_id` (UUID v4) est tiré ; en MQTT, le client se connecte (D74) ; le verrou est pris (D103). Puis `replay_start` (UTC, tronqué à la milliseconde) est fixé et le manifeste est écrit avec `status = running`.
3. **Boucle de ticks.** Au tick `k`, chaque flux émet, dans l'ordre (patients Replay par numéro, puis patients Synthetic par `k_s`). En Replay, il s'agit de l'échantillon `k mod L` de son enregistrement, ou d'un silence s'il est plus court (D99). En Synthetic, c'est l'échantillon suivant de sa série. Un tick en retard est publié immédiatement : **aucun échantillon n'est jamais sauté**.
4. **Fin.** Fin du plan, plafond `--max-ticks`, arrêt demandé, arrêt protecteur ou exception. Le simulateur attend les accusés de réception, puis le manifeste est réécrit avec `status = completed` ou `incomplete`. Le publieur est fermé et le verrou supprimé.

`patients.csv` n'est **pas lu** : le simulateur ne manipule aucune donnée démographique (D15). `room_id` et `assignment_id` n'apparaissent pas dans les messages, qui n'acceptent aucune clé hors contrat.

### Correspondance avec le contrat

| Règle du contrat | Mise en œuvre |
|---|---|
| Cellule vide → `null` ; `93.0` → `93` ; aucune correction (D10, D50) | `source.parse_vital` : conversion textuelle stricte, toute autre forme est une erreur |
| `message_id` en UUID v5 (D42) | `contract.message_id` (espace de noms `ec3d2514-…`), calculé sur `run_id`, `device_id` et `sequence` |
| `run_id` en UUID v4 à la racine (D43) | `contract.new_run_id`, contrôlé par `RunContext` |
| `event_time = replay_start + tick s` (D77, D91), à toute vitesse, dans les trois modes | `contract.event_time(replay_start, tick)` : ne dépend ni de `time_s`, ni de `sample_index`, ni de `speed`. En passage unique Replay, `tick = sample_index`. *La règle d'origine `replay_start + sample_index s` (D46) est amendée par D77 depuis J2.4.1-B* |
| `sent_time` lu à la sérialisation (D47) | lu juste avant `serialize()`. Les octets sont produits une fois, puis publiés et retransmis à l'identique |
| `sequence` : rang du message de l'appareil, monotone, sans remise à zéro (D48, D77) | compteur par appareil, contrôlé à chaque message. **Replay** : `sequence = ℓ × len_d + sample_index` (D99), soit `sample_index` en passage unique (0 à 480). **Synthetic** : `sequence = tick` (D121). *La règle d'origine « de 0 à 480, égal à `sample_index` » (D49) ne vaut que pour un passage unique Replay* |
| `simulation.tick`, `simulation.speed` (D91) | tick global `k` et vitesse du run, dans chaque message |
| `source` discriminée par `kind` (D90) | Replay : `kind = "replay"`, `dataset`, `file`, `line`, `time_s`, `sample_index` ; Synthetic : `kind = "synthetic"`, `generator`, `generator_version` (D122) |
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
| toute valeur, **avec un scénario** (`--scenario`) | **test** | `smart-hospital-test` | `smart-hospital-test/v2/devices/{device_id}/vitals` (D146, D162) |

**Garanties côté simulateur** :
- La racine du topic se **déduit de la vitesse et de la présence d'un scénario** (D162). **Aucune option** ne permet de publier un flux accéléré, ou un run avec scénario, sous `smart-hospital/`.
- `ReplayRunner` refuse toute configuration où le mode test ne correspond pas à la vitesse et au scénario (`test_mode` vrai si et seulement si `speed != 1.0` ou un scénario est actif) ; des tests le vérifient.
- `smart-hospital-test` est une racine **différente** : un abonnement `smart-hospital/#` ne la reçoit pas.
- Le manifeste enregistre `isolation.test_mode` et `isolation.topic_root`. Chaque message porte `simulation.speed` (anciennement `replay.speed`, D90) et `simulation.tick` (D91).

**Consignes pour la future implémentation de l'Edge** (D70, D72) :
1. **Validée** (D70 point 2, D72) : l'Edge de production ne s'abonne **qu'à** `smart-hospital/v2/devices/+/vitals` (D92) : jamais `#`, jamais `+/v2/...`, jamais la racine de test.
2. **Décidée** par D177 (J2.5.2-F ; D70 point 3, option B), implémentation en J2.5.3 : **seconde barrière**, l'Edge de production **rejette** tout message dont `simulation.speed != 1.0`, même s'il arrive sur un topic de production. Ces messages ne doivent jamais être transmis à Kafka.
3. **Mise en œuvre** par D172 (J2.5.2-C ; D70 point 4) : si les flux de test doivent être traités, ils le sont par une instance de l'Edge **distincte**, sans sortie vers le Kafka de production. Un broker de test séparé est préférable.

L'isolation par topic a été vérifiée avec le broker réel (J2.3) : un rejeu accéléré de 25 493 messages arrive entièrement sous `smart-hospital-test/`, et un abonné à `smart-hospital/#` ne reçoit rien.

Un simple avertissement dans les logs n'est **pas** considéré comme une protection. Le simulateur en émet un, mais en plus de l'isolation par topic, pas à sa place.

## 6. Arrêt, accusés et fermeture contrôlée (D68, D78, D81, D102)

- **Ctrl+C, SIGTERM et Ctrl+Break** (Windows) sont convertis en **demande d'arrêt** par la ligne de commande, qui installe ses gestionnaires dans le **fil principal** seulement (un appel depuis un autre fil garde l'ancien comportement : `KeyboardInterrupt`). La production s'arrête à la **frontière du tick suivant** : le tick en cours est terminé, aucun message n'est produit à moitié. Le sommeil entre les ticks est découpé en tranches de 100 ms : l'arrêt est pris en compte en moins de 100 ms. Les gestionnaires précédents sont restaurés à la fin du run.
- Le simulateur attend ensuite les accusés QoS 1 pendant au plus `--flush-timeout` secondes. Un **second signal** force l'arrêt : il abandonne cette attente, ou interrompt la production au milieu d'un tick.
- **Statut final** : un run **fini** arrêté sur demande est `incomplete` (`interrupted`, code 130), quel que soit le signal, dont le nom est enregistré dans `termination.signal`. S'il manque des accusés à l'échéance, les raisons sont `interrupted` et `unacknowledged_messages`, et le code reste 130 : `interrupted` l'emporte (D102 ; vérifié par T-STOP-15b). Une **boucle infinie** arrêtée sur demande est `completed` (code 0) si tous les messages produits sont acquittés, sinon `incomplete` (`unacknowledged_messages`, code 1) (D78).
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

**Vérification avec un vrai Ctrl+C** (J2.4.4-C, [`reports/J2.4.4_C_VALIDATION.md`](../reports/J2.4.4_C_VALIDATION.md), § E). Sous Windows, un véritable `CTRL_C_EVENT` a été envoyé à un run Hybrid 53 + 7 publié sur le broker réel, à vitesse 20 :

| Cas | Code | Statut | `termination` | Messages |
|---|---|---|---|---|
| run fini (`--loops 2`), Ctrl+C au 20 031e message reçu | 130 | `incomplete`, [`interrupted`] | `stop_requested`, `SIGINT` | 20 040 publiés, acquittés et reçus (334 ticks complets) |
| boucle infinie, Ctrl+C au 40 020e message reçu | 0 | `completed` | `stop_requested`, `SIGINT` | 40 020 publiés, acquittés et reçus (667 ticks complets) |

Dans les deux cas : arrêt en moins de 0,1 s, aucun tick partiel, attente des accusés, manifeste final, verrou supprimé ; un nouveau run démarre normalement juste après. **Limites** :
- ces deux cas ont été mesurés sous Windows ; la branche POSIX (SIGINT, SIGTERM) est vérifiée en réel depuis J2.4.5-B (paragraphe suivant) ;
- le second signal a depuis été envoyé en réel par un autre processus, pendant la production et pendant l'attente des accusés (T-STOP-13, T-STOP-16, J2.4.5-B), sous Windows et sous Linux ;
- les messages encore dans la file de paho quand `--flush-timeout` expire sont **abandonnés** à la fermeture du client ; ils sont comptés comme non acquittés (`incomplete`, raison `unacknowledged_messages`) : code 1 pour une boucle infinie, code 130 pour un run fini arrêté par un signal, où `interrupted` l'emporte (D102 ; T-STOP-15a, T-STOP-15b) ;
- un arrêt non interceptable (fermeture de la console, `TerminateProcess`) laisse le manifeste à `running` ; le verrou permet alors de reconnaître le run comme orphelin (§ 6 sexies).

**Statut, raisons et cause de fin.** Trois champs du manifeste répondent à trois questions distinctes :

| Champ | Question | Valeurs |
|---|---|---|
| `status` | le run a-t-il fait tout ce qui était demandé ? | `running` pendant le run ; `completed` ou `incomplete` à la fin |
| `incomplete_reasons` | pourquoi est-il incomplet ? (vide si `completed`) | tableau des raisons ci-dessus, dans un ordre fixe (D100) |
| `termination` | pourquoi la production s'est-elle arrêtée, et par quel signal ? | `cause` (ci-dessus), `signal` (SIGINT, SIGTERM, SIGBREAK ou `null`), `error` |

Par exemple, une boucle infinie arrêtée par SIGTERM avec tous les accusés reçus donne `completed`, raisons `[]`, `termination.cause = stop_requested` et `termination.signal = SIGTERM`, avec le code 0. Un run fini arrêté de la même façon donne `incomplete`, [`interrupted`], la même `termination`, et le code 130.

**Vérification sous POSIX (J2.4.5-B, Linux WSL2 Ubuntu 26.04, Python 3.12.7).** Les signaux sont de **vrais signaux, envoyés par un autre processus** au simulateur : SIGINT et SIGTERM sous Linux ; `CTRL_BREAK_EVENT` sous Windows, où il est reçu comme SIGBREAK. Sous Windows, un SIGTERM envoyé par un autre processus termine le processus par `TerminateProcess`, sans gestionnaire : il n'est donc vérifiable que sous POSIX. Rapports : [`J2.4.5_B1_B2_VALIDATION.md`](../reports/J2.4.5_B1_B2_VALIDATION.md), [`J2.4.5_B3_VALIDATION.md`](../reports/J2.4.5_B3_VALIDATION.md), [`J2.4.5_B4_VALIDATION.md`](../reports/J2.4.5_B4_VALIDATION.md) et [`J2.4.5_B5_VALIDATION.md`](../reports/J2.4.5_B5_VALIDATION.md).

| Cas | Moyen | Résultat sous Linux | Sous Windows |
|---|---|---|---|
| Run fini arrêté par SIGINT, puis par SIGTERM (T-STOP-11, T-STOP-12) | Synthetic, JSONL, sous-processus | code 130 ; `incomplete`, [`interrupted`] ; `termination.cause = stop_requested` ; aucun tick partiel ; verrou supprimé | T-STOP-11 réussi (SIGBREAK) ; T-STOP-12 ignoré (SIGTERM non interceptable) |
| Second signal pendant la production (T-STOP-13) | enfant qui marque une pause au milieu d'un tick | code 130 ; `termination.cause = interrupted` ; un tick partiel | réussi |
| Relance immédiate après un arrêt (T-STOP-14) | même répertoire `runs/` | nouveau `run_id`, code 0, aucun verrou restant | réussi |
| Accusés manquants à l'échéance (T-STOP-15a, T-STOP-15b) | faux broker local qui ne renvoie **jamais** de PUBACK, `--flush-timeout 3` | boucle infinie + SIGTERM : code 1, [`unacknowledged_messages`] ; run fini + SIGINT : code 130, [`interrupted`, `unacknowledged_messages`] ; attente de 3,00 à 3,01 s | réussis (attente de 3,00 à 3,03 s) |
| Second signal pendant l'attente des accusés (T-STOP-16) | faux broker, `--flush-timeout 10` | attente abandonnée après environ 1 s ; code 130, [`interrupted`, `unacknowledged_messages`] | réussi |
| Boucle infinie Synthetic sur le broker réel, SIGTERM externe (M-09, 3 exécutions) | 7 patients, graine 42, vitesse 20 | à chaque exécution : code 0, `completed`, 1 400 messages publiés, acquittés et reçus, sans perte ni doublon ; verrou supprimé ; aucun processus restant | ignoré (POSIX seulement) |
| Vrai Ctrl+C au terminal Linux (INF-06, procédure manuelle) | boucle infinie Synthetic, broker réel, vitesse 20 ; puis relance d'un passage à vitesse 100 | code 0, `completed`, `stop_requested`, SIGINT ; 1 149 ticks, 8 043 messages publiés et acquittés ; relance : code 0, `completed`, `plan_completed`, 481 ticks, 3 367 messages ; aucun `.lock` | — |
| `kill -TERM` depuis une autre session WSL (INF-07a) | boucle infinie, broker réel | code 0, `completed` ; 1 435 messages publiés et acquittés ; réception 1 ms et arrêt de la production 5 ms après l'envoi | — |
| `timeout -s TERM 12` (INF-07b) | boucle infinie, broker réel | le simulateur s'arrête proprement (`completed`, 0), mais `timeout` rend **124** ; avec `--preserve-status`, il rend 0 | — |

**Latence** entre l'envoi du signal et l'arrêt de la production : de 0 à 0,045 s sous Linux, de 0,003 à 0,013 s sous Windows, pour un seuil de 0,5 s. L'abandon de l'attente des accusés par un second signal prend au plus 0,088 s sous Windows, où le signal n'est traité qu'à la fin de la tranche d'attente de 0,1 s en cours. La latence d'INF-06 n'a pas été mesurée.

**Signaux reçus hors de la fenêtre des gestionnaires, et SIGHUP (D140).** Ces situations sont documentées sans modification du code. Une correction ne sera envisagée que si un défaut est démontré.

| Cas | Situation | Conséquence | Statut |
|---|---|---|---|
| P-1 | signal reçu **avant** l'installation des gestionnaires : contrôles préalables, connexion au broker | SIGTERM : action par défaut, le processus est tué ; SIGINT : `KeyboardInterrupt` non intercepté. Rien n'a encore été publié ; ni manifeste ni verrou | identifié par lecture du code (J2.4.5-B0), **non reproduit** |
| P-2 | signal reçu **après** la restauration des gestionnaires, pendant `publisher.close()` et `lock.release()` | le manifeste est déjà final ; un fichier `.lock` libre peut rester à côté, et le run est classé `terminated` | identifié par lecture du code, **non reproduit** |
| P-2b | second signal reçu entre la fin de l'attente des accusés et l'écriture finale du manifeste | le `KeyboardInterrupt` n'est intercepté nulle part : le manifeste peut rester `running` alors que le verrou est supprimé, et le run serait classé `indeterminate` | identifié par lecture du code (fenêtre de quelques millisecondes), **non reproduit** |
| P-3 | **SIGHUP** : fermeture du terminal, déconnexion SSH ; signal non géré | processus tué (code 129 vu par un shell) ; manifeste `running`, `termination: null`, statistiques à zéro si aucun point de contrôle n'a eu lieu ; fichier `.lock` présent mais libre ; run classé `orphaned` | **observé** sous Linux (INF-07c : fermeture d'un pseudo-terminal) |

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

- Pendant tout le run, le simulateur tient un **verrou exclusif** sur `runs/<run_id>.lock` (pris après la connexion, avant la première écriture du manifeste). Il le relâche puis supprime le fichier après l'écriture finale du manifeste. Le système d'exploitation libère le verrou à la mort du processus, quelle qu'en soit la cause. Sous Windows, le fichier ne peut pas être supprimé tant qu'il est verrouillé. Sous POSIX (`fcntl.flock`, vérifié sous Linux en J2.4.5-A, sur tmpfs et sur le disque Windows monté `/mnt/d`), un autre processus **peut** le supprimer pendant le run ; le run est alors classé `indeterminate`.
- `simulator.manifest.classify_run(runs_dir, run_id)` classe un run **en lecture seule** (aucun fichier créé ni modifié) : `terminated` (statut final), `active` (verrou détenu), `orphaned` (manifeste `running`, verrou libre : le processus est mort sans écriture finale), `indeterminate` (fichier de verrou absent : manifeste copié ou ancien). Aucune règle n'est fondée sur l'âge d'un fichier.
- Le statut `abandoned` est **réservé** : le simulateur ne l'écrit jamais, et aucune commande de marquage n'existe encore.
- La garantie « jamais `running` après l'arrêt du processus » vaut pour les arrêts **interceptables** (fin normale, Ctrl+C, SIGTERM, Ctrl+Break, exception). Un arrêt brutal (SIGKILL, `TerminateProcess`, coupure de courant) laisse le manifeste à `running`, et le run est alors reconnu comme orphelin. Cas observé sous Linux (J2.4.5-B4, INF-07c) : SIGHUP, non géré, tue le processus ; le manifeste reste `running`, le fichier `.lock` reste mais libre, et le run est classé `orphaned`.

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

## 6 octies. Mode Synthetic (J2.4.3, D117 à D130)

> **Données de simulation logicielle, non cliniques.** Les séries sont produites par le générateur `smart-hospital-synthetic` 1.0.0. Leurs paramètres sont calibrés sur des statistiques descriptives de `Numerics.csv` ou fixés comme valeurs de conception : ce ne sont ni des mesures, ni des normes physiologiques, ni des seuils cliniques. Modèle, paramètres, graines et reproductibilité : [`generateur_synthetic.md`](generateur_synthetic.md).

**Principe.** `--mode synthetic --synthetic-patients K` remplace les 53 enregistrements de `Numerics.csv` par K patients générés en mémoire. Le mode ne lit **rien** dans `data/raw/` et ne vérifie aucun SHA-256 (D127). Il n'écrit rien dans `data/` (D120). L'ordonnanceur, le contrat 2.0.0, les topics, les arrêts, la protection, le verrou et le manifeste sont ceux du Replay (§ 3).

```powershell
# 7 patients, graine fixée, essai court (JSONL) : 35 messages
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5

# Graine tirée : elle est affichée dans le log et enregistrée dans le manifeste
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --max-ticks 5
#   INFO simulator : mode Synthetic : 7 patient(s), de Patient_1001 (MON-501) à Patient_1007 (MON-507) ;
#   graine 2706691883850023 (generated) : --synthetic-seed 2706691883850023 reproduit les mêmes séries (D128)
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 2706691883850023 --max-ticks 5

# Deux passages accélérés (topics de test) : 3 × 962 = 2 886 messages
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 3 --loops 2 --speed 1000

# MQTT réel, sous la racine de test (broker local requis, docs/mosquitto.md)
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --output-mode mqtt --speed 10 --max-ticks 5
```

Les quatre premières commandes ont été exécutées le 2026-12-21 (simulateur 0.6.0), avec les résultats indiqués. La graine tirée diffère à chaque exécution. Depuis J2.4.5-C, la commande MQTT réelle est couverte par le test d'intégration automatisé **M-08** (`--synthetic-patients 7 --synthetic-seed 42 --speed 10`, un passage) : 3 367 messages publiés, acquittés et reçus, octets identiques, contrat 2.0.0, sous Windows et sous Linux ([`reports/J2.4.5_C_VALIDATION.md`](../reports/J2.4.5_C_VALIDATION.md)). Dans la suite par défaut, ce chemin est aussi vérifié avec un faux client paho (T-SYN-24). Une commande équivalente (`--synthetic-patients 7 --synthetic-seed 42 --output-mode mqtt --speed 100`) a été exécutée avec le broker Mosquitto 2.0.23 réel le 2026-12-21, lors d'un contrôle ponctuel distinct : 3 367 messages reçus, sans perte ni doublon, valides 2.0.0, en QoS 1, `retain = false`, sous les topics de test uniquement ; 25 vérifications sur 25 ([`reports/J2.4.3_MQTT_VALIDATION.md`](../reports/J2.4.3_MQTT_VALIDATION.md)).

**Durée** (D121). Un passage dure **481 ticks** (`SYNTHETIC_TICKS_PER_LOOP`), soit un message par patient et par tick, sans silence. `--loops N`, `--loops infinite` (MQTT seulement, D79), `--max-ticks` et `--speed` ont le même sens qu'en Replay. La série **continue** d'un passage à l'autre : le passage 2 ne rejoue pas le passage 1. Messages attendus : 481 × N par appareil.

**Identités** (D94, D120). Pour `k_s` de 1 à K :

| Élément | Valeur | Où |
|---|---|---|
| patient | `Patient_{1000 + k_s}` : `Patient_1001` à `Patient_1499` | messages et manifeste |
| appareil | `MON-{500 + k_s}` : `MON-501` à `MON-999` | messages, topics et manifeste |
| affectation | `ASG-S{k_s:03d}` : `ASG-S001`… | manifeste seulement |
| chambre | `ROOM-S{k_s:03d}` : `ROOM-S001`… | manifeste seulement |

Ces identités restent **en mémoire** et dans le manifeste ; elles ne sont jamais écrites dans `data/`.

**Graine** (D119, D128). `--synthetic-seed S` (entier de 0 à 2^53 − 1) donne `seed_origin = "user"`. Sans elle, la graine est tirée par le module `secrets` (`seed_origin = "generated"`), journalisée au niveau INFO avec l'option qui reproduit le run, et enregistrée dans le manifeste (`synthetic.seed`). **Reproduire un run** : relancer avec le même K, `--synthetic-seed <synthetic.seed du manifeste>`, sur la même version du générateur et la même version mineure de Python. Les mesures, les identités et les écarts `event_time − replay_start` sont alors identiques ; `run_id`, `message_id`, `replay_start` et `sent_time` diffèrent, ce qui est voulu.

**Référentiels et collisions** (D129). Avant toute création de fichier, le simulateur lit en lecture seule, dans `--reference-dir`, `devices.csv`, `assignments.csv` et `rooms.csv` (colonnes requises, `is_synthetic = true`, clé primaire non vide et unique). Il compare ensuite les identités Synthetic à ces identifiants, **espace par espace** :

| Espace | Identifiants de référence |
|---|---|
| `device_id` | `devices.csv`, et colonne `device_id` d'`assignments.csv` |
| `patient_id` | `assignments.csv` |
| `assignment_id` | `assignments.csv` |
| `room_id` | `rooms.csv`, et colonne `room_id` d'`assignments.csv` |

Une même chaîne dans deux espaces différents n'est pas une collision. Avec les référentiels du dépôt (MON-001 à MON-053, `Patient_1` à `Patient_53`, `ASG-001` à `ASG-053`, chambres `ROOM-A101`…), aucune collision n'est possible pour K de 1 à 499 ; le contrôle compare des ensembles et ne suppose aucune plage. Le mode Replay ne lit pas `rooms.csv`.

**Nom du répertoire `data/reference/synthetic/`.** Malgré son nom, il contient les référentiels **fabriqués du Replay** : appareils, affectations et chambres des 53 patients de `Numerics.csv`, MON-001 à MON-053. Il ne contient **aucune** donnée du mode Synthetic, dont les identités sont générées en mémoire. Le nom est conservé (valeur par défaut de `--reference-dir`) ; un renommage exigerait une décision.

**Messages** (D122). Même structure que le Replay (contrat 2.0.0), avec `source = {"kind": "synthetic", "generator": "smart-hospital-synthetic", "generator_version": "1.0.0"}`, sans champ BIDMC. `sequence = simulation.tick` ; `event_time = replay_start + tick s`. Les quatre mesures sont des entiers, jamais négatifs, jamais `null`, avec SpO2 ≤ 100. Les topics sont ceux du Replay : `smart-hospital/v2/devices/MON-5xx/vitals` à vitesse 1.0, `smart-hospital-test/…` sinon. Les messages Synthetic se distinguent par `source.kind` (D93, D130). Leur envoi vers Kafka reste une question ouverte, à traiter avec l'Edge (P21, question 2).

**Manifeste** (D123). `mode = "synthetic"` ; `source = null` ; `replay_selection = null` ; bloc `synthetic` (§ 7.2).

**Erreurs** (D126, D127, D129), toutes avec le **code 2**, sans message publié, manifeste, verrou ni fichier de sortie :

| Cas | Exemple | Message journalisé (extrait) |
|---|---|---|
| K absent | `--mode synthetic` | `--synthetic-patients est obligatoire avec --mode synthetic (1 à 499)` |
| K hors bornes | `--synthetic-patients 0`, `500` | `nombre de patients synthétiques invalide : 0 (entier de 1 à 499)` |
| graine hors plage | `--synthetic-seed -1` | `graine invalide : -1 (entier de 0 à 2^53 - 1 attendu)` |
| option Replay en mode Synthetic | `--replay-patients 5`, `--replay-patient-ids`, `--allow-source-mismatch`, `--source …` | `--replay-patients : sans objet en mode synthetic (aucune lecture de Numerics.csv, D127)` |
| option Synthetic en mode Replay | `--synthetic-patients 3` sans `--mode synthetic` | `--synthetic-patients n'est valable qu'avec --mode synthetic` |
| mode inconnu | `--mode hybrid` | analyseur d'arguments (en anglais) : `invalid choice: 'hybrid' (choose from 'replay', 'synthetic')` |
| boucle infinie en JSONL | `--loops infinite` sans `--output-mode mqtt` | `boucle infinie interdite en sortie JSONL (D79)…` |
| référentiel manquant ou invalide | `--reference-dir` sans `rooms.csv` | `référentiel manquant ou invalide, contrôle des collisions impossible (D129) : …` |
| collision | copie des référentiels contenant `MON-503` | `collision entre identités Synthetic et référentiels (D129) : device_id ['MON-503'] ; rien n'a été publié` |

Les messages ci-dessus ont été observés le 2026-12-21, sauf celui du référentiel manquant : il est extrait du code (`cli.prepare_synthetic`), et T-SYN-35 vérifie le code 2 et la présence du nom du fichier manquant dans le log. La collision a été provoquée sur une **copie temporaire** des référentiels, jamais sur les fichiers du dépôt.

## 6 nonies. Mode Hybrid (J2.4.4, D132 à D136)

**Principe.** `--mode hybrid` exécute dans **un même run** les patients Replay sélectionnés et K patients synthétiques. Il n'y a qu'un `ReplayRunner`, un ordonnanceur, une horloge, un `run_id`, un `replay_start` et une racine de topic (D134). Le mode est **explicite** : il n'est jamais déduit des options présentes (D133).

```powershell
# 53 patients Replay (défaut : tous) et 7 patients synthétiques, graine fixée, essai court : 300 messages
.venv\Scripts\python -m simulator --mode hybrid --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5

# 5 premiers patients Replay et 3 synthétiques, deux passages accélérés (topics de test) : 8 × 962 = 7 696 messages
.venv\Scripts\python -m simulator --mode hybrid --replay-patients 5 --synthetic-patients 3 --loops 2 --speed 1000

# Liste explicite : émis à chaque tick dans l'ordre MON-005, MON-023, puis MON-501, MON-502
.venv\Scripts\python -m simulator --mode hybrid --replay-patient-ids Patient_23,Patient_5 --synthetic-patients 2 --max-ticks 3 --speed 10

# MQTT réel, sous la racine de test (broker local requis, docs/mosquitto.md)
.venv\Scripts\python -m simulator --mode hybrid --synthetic-patients 7 --synthetic-seed 42 --output-mode mqtt --speed 10
```

Les trois premières commandes ont été exécutées le 2026-12-21 (simulateur 0.7.0), avec les résultats indiqués. La quatrième correspond au scénario nominal mesuré sur le broker réel en J2.4.4-C (version 0.6.0 du code, identique hors constante de version) : 28 860 messages publiés, acquittés et reçus.

**Composition** (D133).

| Population | Options | Règles |
|---|---|---|
| Replay | `--replay-patients N` ou `--replay-patient-ids …` ; aucune : **tous** les patients ; `--source`, `--allow-source-mismatch` | celles du mode Replay (§ 4, § 6 septies) : SHA-256, format et correspondance contrôlés sur le jeu complet, puis sélection |
| Synthetic | `--synthetic-patients K` **obligatoire**, de 1 à 499 ; `--synthetic-seed` facultative | celles du mode Synthetic (§ 6 octies) : collisions sur les trois référentiels, graine fournie ou tirée |
| Total | N + K appareils (au plus 53 + 499 = 552 avec la source auditée) | aucune borne supplémentaire |

**Contrôles préalables**, dans cet ordre, avant la création du moindre fichier (D133, D134) :
1. configuration ;
2. Replay (SHA-256, format, correspondance, sélection) ;
3. collisions Synthetic (D129) ;
4. graine (D128) ;
5. générateur.

Tout échec donne le **code 2**, sans message, manifeste ni verrou.

**Ordonnancement** (D134).
- À chaque tick, les flux Replay, triés par numéro de patient, puis les flux Synthetic, triés par `k_s`, ce qui revient à l'ordre des `device_id`. Tous les messages d'un même tick ont le même `event_time`.
- **Longueur d'un passage `L`** : celle du plus long enregistrement Replay sélectionné (481 pour la source auditée). Les flux Synthetic émettent à **chaque** tick du plan (`sequence = tick`) ; un flux Replay plus court se tait au-delà de sa longueur (D99). Aucune source ne continue seule : `--loops`, `--max-ticks` et la boucle infinie (MQTT seulement) s'appliquent à tous les flux.
- Toute erreur d'une source, Replay ou Synthetic, arrête **tout** le run par la fermeture contrôlée (`internal_error`, code 1), sans mode dégradé.
- **Propriété vérifiée** (T-HYB-03, T-HYB-04, J2.4.4-A) : avec la même horloge et le même `run_id`, la sous-suite Replay d'un run Hybrid est identique à l'octet près au run Replay seul, la sous-suite Synthetic au run Synthetic seul, et le run entier est leur entrelacement tick par tick.

**Messages et topics** (D136). Contrat 2.0.0 inchangé : les deux provenances se distinguent par `source.kind`. Les topics, la QoS 1 et `retain = false` sont ceux des autres modes. À vitesse 1.0, les messages Synthetic d'un run Hybrid sont publiés sous `smart-hospital/v2/…`, comme en mode Synthetic (D130) ; leur envoi vers Kafka reste à décider avec l'Edge (P21, question 2).

**Manifeste** (D135). `mode = "hybrid"` ; `source` (SHA-256 du fichier complet), `replay_selection` et `synthetic` sont **tous** renseignés ; **aucune clé nouvelle**. Les compteurs par source se déduisent de `replay_selection.device_ids`, de `synthetic.patients[].device_id` et de `stats.messages_published_per_device`.

**Dimensionnement** (J2.4.4-C, [`reports/J2.4.4_C_VALIDATION.md`](../reports/J2.4.4_C_VALIDATION.md), § D).
- Environnement : Windows 11, Python 3.12.7, Docker 29.8.2, Mosquitto 2.0.23 ; simulateur, broker et abonné sur la **même machine**.
- Mesures avec les paramètres par défaut. Tous les runs à vitesse 10 ont été livrés intégralement, sans doublon ni erreur.

| Scénario, vitesse 10 | Messages | Débit moyen | Latence de réception p50 / max | Retard max des ticks | CPU simulateur (un cœur) | Statut |
|---|---:|---:|---|---:|---:|---|
| 53 + 7 | 28 860 | 601 msg/s | 5,4 / 34,9 ms | 25 ms | 28 % | `completed` |
| 53 + 25 | 37 518 | 781 msg/s | 6,5 / 35,8 ms | 16 ms | 39 % | `completed` |
| 53 + 50 | 49 543 | 1 031 msg/s | 7,7 / 37,8 ms | 16 ms | 49 % | `completed` |
| 53 + 100 | 73 593 | 1 532 msg/s | 14,2 / 230,9 ms | 175 ms | 73 % | `completed` |

- **À vitesse 100**, la production tient la cadence, mais le **débit de livraison** est inférieur au débit de production. Les messages s'accumulent dans la file de paho (16 600 à 50 100), au-delà de `MAX_INFLIGHT` (100), sans aucun refus. Le simulateur sature un cœur, et le débit de bout en bout observé varie entre environ 2 200 et 4 600 msg/s d'un run à l'autre.
  - 53 + 7 et 53 + 50 : `completed` ;
  - 53 + 25 : `incomplete` (`unacknowledged_messages`, code 1), le délai d'attente de 10 s ayant expiré. Il est `completed` avec `--flush-timeout 60` ;
  - 53 + 100 : arrêt protecteur `pending_limit_exceeded` à 50 000 messages en attente.
- Les manifestes signalent ces runs comme **incomplets** : aucun n'est présenté comme réussi. Le broker n'a jamais été le facteur limitant (au plus 38 % de CPU et 8 Mio de mémoire).
- **Règle pratique, propre à cette machine et non universelle** : pour une charge soutenue complète, garder (N + K) × vitesse vers 1 500 messages par seconde ou moins ; au-delà, prévoir un `--flush-timeout` plus long. Aucune limite (`MAX_INFLIGHT`, `--max-pending`, `--max-disconnected`) n'a été modifiée : ces mesures ne le justifient pas.

**Limites.**
- Dimensionnement mesuré sur une seule machine, sans réseau ;
- débit de rattrapage après une longue coupure non mesuré ;
- vrai Ctrl+C testé sous Windows seulement (§ 6) ;
- les limites des modes Replay (D112) et Synthetic (§ 6 octies) s'appliquent à chaque population.

## 6 decies. Scenario Engine : définition, injections techniques et anomalies de données (J2.5.2-A, B et D, D161 à D171, D174)

**Statut** :
- **J2.5.2-A** (0.8.0) : définition, racine de test, clé `scenario`, vérité terrain ;
- **J2.5.2-B** (0.9.0) : injections **techniques** `drop`, `duplicate`, `delay`, `reorder` et `alter`, en Replay, Synthetic et Hybrid ;
- **J2.5.2-D** (0.10.0) : anomalies **de données** `set_null`, `freeze` et `jump` (Q-01, Q-03, Q-04 ; SC-D01 à SC-D03), sur les **seuls** appareils Synthetic (D174) ;
- cadrage : [`reports/J2.5.2_CADRAGE_ANOMALIES.md`](../reports/J2.5.2_CADRAGE_ANOMALIES.md).

```bash
# Scénario sans injection (racine de test même à la vitesse 1.0)
.venv/Scripts/python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 42 --scenario scenarios/minimal.json
# Les six scénarios techniques du périmètre initial (SC-T01 à SC-T04, SC-S01, SC-S02), sur MON-501 à MON-503
.venv/Scripts/python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --max-ticks 40 --scenario scenarios/sc-technique.json
# Les trois scénarios de données du périmètre initial (SC-D01 à SC-D03), sur MON-501 à MON-503
.venv/Scripts/python -m simulator --mode synthetic --synthetic-patients 3 --synthetic-seed 42 --speed 1000 --scenario scenarios/sc-donnees.json
```

**Définition** (D161, D167) : fichier JSON au format `scenario_format: 1`, de `scenarios/` ou externe.

| Champ | Règle |
|---|---|
| `scenario_format` | `1`, sinon refus ; vérifié en premier |
| `id` | `[a-z0-9][a-z0-9._-]{0,63}` |
| `version` | `x.y.z` |
| `seed` | **obligatoire**, entier de 0 à 2^53 − 1 |
| `description` | facultative |
| `injections` | liste d'injections |

La lecture est stricte : UTF-8, aucune clé répétée, ni `NaN` ni `Infinity`, champs inconnus refusés, au plus 1 Mio.

**Injection technique** : `id`, `catalog_id`, `mechanism: "publisher"`, `action`, `target.device_ids`, `window` (`start_tick`, `duration_ticks`, en ticks globaux), `selection`, `params` (selon l'action), `expected` (facultatif) et `description`.

| `catalog_id` | `action` | `params` | Résultat attendu à l'Edge 0.3.0 |
|---|---|---|---|
| T-02, H-05 | `drop` | aucun | non reçu ; trou au message suivant de l'appareil |
| T-01 | `duplicate` | `copies` (1 à 10) | original accepté ; copies `duplicate` (`identical_bytes`) |
| T-03 | `delay` | `ticks` (1 à 3600) | accepté ; `out_of_order` s'il a été dépassé |
| T-04 | `reorder` | `after` (1 à 100) | accepté ; `out_of_order` et `recovered_gap` |
| S-01 à S-08 | `alter` | `variant`, et parfois `field` (voir ci-dessous) | rejeté, avec le motif de la variante ; trou au message suivant |

- Les autres identifiants techniques sont refusés (0.9.0 et 0.10.0).
- **Sélection** dans la fenêtre :
  - `{"mode": "all"}` ;
  - `{"mode": "every", "n": n}`, soit les ticks `start_tick + k·n`, avec n ≥ 2 ;
  - `{"mode": "probability", "p": p}`, avec p dans ]0, 1], tirée **par message** par la dérivation SHA-256 (D165).
- `expected`, s'il est donné, doit être égal au résultat attendu calculé : `edge_status`, `edge_reason` et `copies_status`.

**Mécanismes** (D168), appliqués par le décorateur `ScenarioPublisher` sur les octets **déjà sérialisés** (D145) :

| Action | Comportement |
|---|---|
| `drop` | le message n'est pas transmis ; aucune séquence n'est renumérotée |
| `duplicate` | l'original, puis `copies` copies identiques à l'octet, à la suite |
| `delay` | retenu, puis publié **au début du tick `tick + ticks`**, avant les messages de ce tick. Avec `ticks = 1`, l'ordre de l'appareil est conservé ; à partir de 2, le message est dépassé |
| `reorder` | retenu, puis publié **juste après le `after`-ième message suivant du même appareil**. Avec `selection.mode = all`, chaque message retenu libère le précédent : c'est un simple décalage. Le désordre se voit avec une sélection espacée (`every`, `probability`) |
| `alter` | une version altérée est publiée **à la place** de l'original, dont les octets restent dans la vérité terrain |

**Variantes d'altération** :

| Variante | Identifiant | Octets publiés | Motif attendu |
|---|---|---|---|
| `truncate` | S-01 | première moitié des octets | `invalid_json` |
| `invalid_utf8` | S-01 | octet 0xFF, puis les octets d'origine | `invalid_encoding` |
| `remove_field` + `field` (champ racine) | S-02 | message sans ce champ | `schema_validation_failed` ; `unsupported_schema_version` pour `schema_version` |
| `add_field` | S-03 | champ `unexpected_field: true` ajouté | `schema_validation_failed` |
| `wrong_type` + `field` (`sequence`, `vitals.*`, `simulation.tick`, `simulation.speed`) | S-04 | valeur remplacée par sa forme JSON en chaîne (66 devient "66") | `schema_validation_failed` |
| `malformed_field` + `field` (`message_id`, `run_id`, `device_id`, `patient_id`, `event_time`, `sent_time`) | S-05 | valeur `"malformed"` | `schema_validation_failed` |
| `device_mismatch` | **S-08** (D170 : incohérence entre le topic et le `device_id`, identifiants bien formés) | `device_id` = `MON-000`, topic inchangé | `topic_device_mismatch` |
| `unsupported_version` | S-06 | `schema_version` = `"1.0.0"` | `unsupported_schema_version` |
| `source_mismatch` | S-07 | champ de l'autre source ajouté à `source` | `schema_validation_failed` |

**Anomalie de données** (D174) : `id`, `catalog_id`, `mechanism: "data"`, `action`, `target.device_ids`, `target.signals` (parmi `hr`, `pulse`, `resp`, `spo2`, sans doublon), `window`, `params` (selon l'action), `expected` (facultatif) et `description`. **Aucune sélection** : l'injection s'applique à **chaque** tick de sa fenêtre, pour chaque appareil visé.

| `catalog_id` | `action` | `params` | Valeur injectée sur les signaux visés |
|---|---|---|---|
| Q-01 (SC-D01) | `set_null` | aucun | `null` (valeur absente) |
| Q-03 (SC-D02) | `freeze` | aucun ; fenêtre d'au moins 2 ticks | valeur du **premier** tick de la fenêtre, répétée sur les suivants. Ce premier message, inchangé, est consigné comme référence (`anchor`) |
| Q-04 (SC-D03) | `jump` | `delta`, entier non nul de −250 à 250 | valeur + `delta`, **bornée** au domaine du générateur : au moins 0, et SpO2 au plus 100. Le bornage est consigné (`clamped`, `unclamped`) |

- Les autres identifiants Q et P (Q-02, Q-05, Q-06, P-01 à P-04) sont refusés : ils sont hors du périmètre initial (D143).
- `expected`, s'il est donné, doit valoir `{"edge_status": "accepted", "edge_detection": "none", "qualified_in": "silver"}`. L'Edge accepte le message sans rien détecter (D149), et la qualification relève de Silver.
- La couture (`simulator/scenario_data.py`, `DataInjector`) modifie une **copie** des mesures des seuls flux Synthetic, entre `sample_at` et `build`. Le générateur n'est jamais touché : les autres patients, les autres signaux et les ticks suivants sont identiques à l'octet à ceux d'un run sans anomalie de données.
- Une anomalie de données sur un appareil Replay, en mode Replay ou en Hybrid, est refusée (code 2, aucun fichier). Les mesures BIDMC ne sont jamais modifiées (D144).
- Une anomalie de données et une anomalie technique peuvent viser un même message (D166). La donnée s'applique d'abord, puis l'action technique s'applique aux octets qui portent déjà les valeurs injectées.
- Aucun tirage aléatoire : à configuration et graine du générateur identiques, les mêmes valeurs et les mêmes événements, dans deux processus, en JSONL comme en MQTT.

**Messages retenus** :
- `flush()`, appelé aussi aux points de contrôle, ne relâche **rien**.
- `release_all()` les publie juste avant l'attente finale des accusés, dans leur ordre d'arrivée : aucune perte silencieuse.
- Seul un arrêt forcé (second signal) pendant cette étape peut en laisser. Ils sont alors consignés (`unreleased`).
- `pending()` ne compte **que** les messages publiés et non acquittés (D171) : les messages retenus ne déclenchent pas la protection `--max-pending`. Leur nombre est donné par `held`, et ils restent bornés par le scénario.
- Un message relâché n'est retiré des messages retenus qu'**après** sa publication (D171) : un arrêt forcé pendant `release_all()` le laisse consigné comme non relâché, sans le perdre.

**Règles de composition** (D166) :
- une seule action technique par message, contrôlée au chargement ;
- simultanéité permise sur des appareils ou des messages distincts ;
- les anomalies de données sont réservées au Synthetic ; deux anomalies de données ne visent jamais le même signal d'un même message ;
- une anomalie de données et une anomalie technique peuvent viser le même message.

**Ordre des contrôles** (D167). Aucun fichier n'est créé et rien n'est publié avant l'étape 5 ; une erreur aux étapes 1 à 4 donne le code 2.
1. Arguments et configuration : un scénario sur une boucle infinie est refusé.
2. Définition : format, champs, actions, composition.
3. Contrôles préalables existants : source, référentiels, sélection, Synthetic.
4. Ordonnanceur, construit sans entrée-sortie, puis compatibilité du scénario avec le run : appareils présents, données en Synthetic, fenêtres qui commencent avant la fin prévue du run.
5. Connexion du publieur, verrou, run.

**Run avec scénario** :
- il publie **toujours** sous `smart-hospital-test/` (D146, D162 ; § 5) et il est fini ;
- les messages non visés sont ceux d'un run sans scénario, octet pour octet ;
- le manifeste reçoit la clé `scenario` (D148, D164), dont les **compteurs sont à jour à chaque écriture** :
  - `dropped` et `altered` : messages ;
  - `duplicated` : **copies supplémentaires** ;
  - `delayed` et `reordered` : messages retenus ;
  - `data_injected` : messages dont au moins une mesure a été modifiée par une anomalie de données (D164, D174).
- La vérité terrain est décrite au § 7.3.

**Observabilité** :
- le rang `order` d'une publication dans la vérité terrain est le rang de la ligne du JSONL ;
- le format JSONL est inchangé. Une ligne dont la charge utile est altérée par S-01 n'est **plus un JSON valide**, mais ses octets se relisent par découpage entre `"payload":` et l'accolade finale ;
- les logs identifient le scénario et l'injection (niveau DEBUG par message, bilan INFO en fin de run), sans mesures des patients.

**Dérivation déterministe par message** (D165) : 8 premiers octets du SHA-256 de `smart-hospital-scenario/1/{scenario_id}/{injection_id}/{seed}/{device_id}/{sequence}`, d'où un réel de [0, 1). Elle n'utilise ni `run_id`, ni générateur global, ni `hash()`.

**Sans `--scenario`** : rien ne change. Topics, messages et manifestes sont identiques à l'octet à ceux des versions 0.8.0 et 0.7.0, hors `simulator_version`. C'est vérifié sur cinq runs déterministes (rapports J2.5.2-A et J2.5.2-B).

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
| `run_id`, `mode`, `status`, `incomplete_reasons` | identification et état du run ; `mode` vaut `replay`, `synthetic` (D123) ou `hybrid` (D135) |
| `schema_version`, `simulator_version` | `2.0.0`, `0.10.0` |
| `replay_start`, `speed` | origine de `event_time`, vitesse |
| `isolation` | `test_mode`, `topic_root` |
| `source` | modes Replay et Hybrid : `dataset`, `file`, `sha256`, `expected_sha256`, `sha256_matches_expected`, `sha256_mismatch_accepted` ; **`null`** en mode Synthetic (aucune source lue) |
| `expected_messages_total`, `expected_messages_per_device` | Replay : `len_d × N` par appareil (25 493 et 481 pour un passage) ; Synthetic : 481 × N par appareil ; Hybrid : chacun selon sa source, `L` étant celui du Replay ; boucle infinie : messages produits, `null` pendant le run (§ 6 quater) |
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
| `replay_selection` | modes Replay et Hybrid : `strategy` (`all`, `count` ou `ids`), `requested` (`null`, N, ou la liste dans l'ordre saisi), `patient_ids` et `device_ids` (ordre numérique), `count` (§ 6 septies) ; clé toujours présente, **`null`** en mode Synthetic (D123, qui amende D113) |
| `synthetic` | modes Synthetic et Hybrid (D123, D135) : `generator`, `generator_version`, `seed`, `seed_origin` (`user` ou `generated`), `seed_derivation` (formule de dérivation des graines), `patients_count`, `python_version`, `data_notice` (« données de simulation logicielle, non cliniques »), `population` (lois de tirage des profils de la version du générateur), `patients` (pour chaque patient : `k_s`, `patient_id`, `device_id`, `assignment_id`, `room_id`, `profile`, `profile_source` : `drawn` ou `imposed`) ; **`null`** en mode Replay, dernière clé du manifeste |

Le manifeste est écrit au démarrage (`running`) puis à la fin. Dans les runs à plusieurs passages ou infinis, il est aussi réécrit à chaque **point de contrôle** : au premier tick dont l'échéance planifiée atteint 60 s, 120 s, etc. (D104). Le nombre d'écritures est donc déterministe : 2 pour un passage, 26 pour 3 passages à vitesse 1.0. Toutes les clés des versions précédentes sont conservées, avec la même forme (D100). En mode Replay, le seul ajout de J2.4.3 est `synthetic: null` (D123).

Un run plafonné par `--max-ticks` se termine avec `status = incomplete` et la seule raison `max_ticks_limit`, mais avec le **code 0** : c'est une limite volontaire (§ 2). Les essais courts ci-dessus (`--max-ticks 5`) donnent donc ce statut.

Le manifeste est un **support provisoire** (D62) : son transport vers l'Edge reste à concevoir (D55).

**Clé `scenario`** (D148, D164, D169) : présente **seulement** pour un run avec scénario, en dernière position, avec des compteurs à jour à chaque écriture (§ 6 decies). Un run ordinaire n'a ni clé `scenario` ni `scenario: null`.

### 7.3 Vérité terrain d'un run avec scénario (`runs/<run_id>.scenario.json`, D163, D169)

Un seul fichier JSON par run avec scénario, **distinct** du manifeste et des messages. Il est écrit de façon atomique, à trois moments :
- `status: running` **avant** le premier manifeste ;
- `status: running` à chaque point de contrôle, avec les événements connus ;
- `status: final` à la fermeture contrôlée, **avant** le manifeste final.

| Champ | Contenu |
|---|---|
| `ground_truth_format`, `kind` | `1`, `scenario_ground_truth` |
| `status`, `run_status` | `running` ou `final` ; statut du run à la fin |
| `run_id`, `manifest` | run associé et nom de son manifeste |
| `simulator_version`, `schema_version`, `mode`, `speed`, `topic_root` | contexte du run |
| `started_at`, `ended_at` | bornes du run |
| `scenario` | `id`, `version`, `scenario_format`, `file`, `sha256`, `seed`, `description` |
| `derivation` | schéma de dérivation par message (D165) |
| `injections` | injections déclarées, normalisées |
| `events` | **un événement par message visé**, dans l'ordre de traitement (D169) |
| `counters` | les six compteurs, identiques à ceux du manifeste |
| `invariant` | `null` pendant le run. À la fin : `constructed`, `published`, `failed`, `dropped`, `duplicated`, `unreleased`, `satisfied`, pour l'invariant de D147 : `construits = publiés + échecs + perdus − copies + non relâchés` |
| `devices` | depuis 0.10.0 (D174, clé additive) : appareils `replay` et `synthetic` du run |

**Événement technique** :

| Champ | Contenu |
|---|---|
| `index` | rang de l'événement |
| `injection_id`, `catalog_id`, `mechanism`, `action`, `params` | injection appliquée |
| `device_id`, `topic`, `tick`, `sequence`, `message_id` | identité du message d'origine |
| `original` | `sha256`, `size`, `payload_b64` : octets d'origine exacts |
| `published` | une entrée par publication, vide pour une perte : `kind` (`original`, `copy`, `altered`, `delayed`, `reordered`), `order` (rang de la ligne JSONL), `sha256`, `size` ; `payload_b64` pour une altération ; `release` (`reason` : `tick`, `device_messages` ou `end_of_run` ; `tick`) pour un message retenu |
| `held_until_tick`, `held_for_device_messages`, `altered` | selon l'action |
| `unreleased` | seulement après un arrêt forcé |
| `expected` | résultat attendu à l'Edge 0.3.0 : `edge_status`, `edge_reason`, `copies_status` ; `edge_events` pour un message relâché ; `next_message_of_device` (`sequence_gap` ou `not_detectable`) pour une perte ou une altération |

**Événement de données** (D174) : un par message et par injection de données, dans la même liste et le même ordre de traitement que les événements techniques. Sur un même message, il précède l'événement technique.

| Champ | Contenu |
|---|---|
| `index`, `injection_id`, `catalog_id`, `mechanism` (`data`), `action`, `params` | injection appliquée |
| `device_id`, `patient_id`, `source_kind` (`synthetic`), `topic`, `tick`, `sequence`, `message_id` | identité du message |
| `signals` | signaux visés |
| `original` | les quatre mesures produites par le générateur (`hr`, `pulse`, `resp`, `spo2`) |
| `injected` | valeurs publiées pour les signaux visés |
| `changed_signals` | signaux dont la valeur a réellement changé (vide pour la référence d'un plateau) |
| `anchor` | `true` pour le premier message d'un plateau |
| `clamped`, `unclamped` | saut : signaux bornés, et valeurs avant bornage |
| `combined_with` | indices des événements techniques du même message |
| `expected` | `{"edge_status": "accepted", "edge_detection": "none", "qualified_in": "silver"}` |

**Selon la fin du run** :

| Situation | Comportement |
|---|---|
| Fin normale | `final` |
| Interruption contrôlée (Ctrl+C, SIGTERM) | `final`, avec `run_status: incomplete` |
| Publication refusée par le client MQTT | comptée (`failed`, `publish_failures`) |
| Exception du publieur ou échec de l'écriture finale de la vérité terrain | erreur interne (`internal_error`) |
| Invariant non vérifié | `incomplete` : le run n'est **jamais** déclaré complet |
| Arrêt brutal | dernier état écrit : `running` |

- La vérité terrain est produite par le simulateur au moment de l'injection, et **jamais** reconstruite à partir de l'Edge.
- Une fois `final`, elle n'est plus jamais modifiée : l'évaluateur la lit, sans l'écrire.
- **Évaluation** (J2.5.2-C, D172, D173) : l'instance de test de l'Edge (`python -m edge --instance test`, en MQTT ou hors ligne avec `--input-jsonl`) traite le run. Puis `python -m evaluator` confronte la vérité terrain à ses sorties : `observed`, `not_observed` ou `not_detectable` par événement, et verdict du run. Une vérité terrain `running` ou un run orphelin ne sont jamais évalués (`not_evaluable`), et un run interrompu ou limité par `--max-ticks` ne l'est jamais comme complet (`inconclusive`). Voir [`evaluator/README.md`](../evaluator/README.md).

## 8. Tests

```bash
.venv/Scripts/python -m unittest discover -s tests -v
```

Les tests unitaires s'exécutent sans réseau ni broker : le client MQTT est remplacé par un faux client, et l'horloge par une horloge simulée. `jsonschema` est **obligatoire** ; les tests qui lisent `data/raw/` sont ignorés si la source est absente ; les tests du générateur Synthetic n'en dépendent pas. Les **tests d'intégration** avec le broker réel (`tests/integration/`) sont **ignorés par défaut** et activés par `SMART_HOSPITAL_MQTT_IT=1` (D75, `docs/mosquitto.md`, § 7).

État au 2026-12-22, simulateur **0.10.0** (J2.5.2-D) : **497 tests** dans la suite par défaut, soit 480 et les 17 tests de `test_scenario_data.py` (anomalies de données). Quatre tests existants de `test_scenario.py`, qui affirmaient le refus des données jusqu'à J2.5.2-D, vérifient désormais le nouveau comportement (périmètre accepté, autres identifiants refusés, refus hors du Synthetic), et les 5 tests qui fixent la version passent à 0.10.0. Sous Windows : 478 réussis, 0 échec, 19 ignorés. État au 2026-12-22, après la validation MQTT réelle de J2.5.2-B : **480 tests** dans la suite par défaut, soit 472 et 8 nouveaux tests de `test_scenario_injections.py` (S-08, protection et arrêts). Sous Windows : 461 réussis, 0 échec, 19 ignorés. Sous Linux (WSL2, Python 3.12.7) : 462 réussis, 0 échec, 18 ignorés. Les injections ont aussi été vérifiées sur le broker Mosquitto réel, hors de la suite (rapport J2.5.2-B MQTT). État au 2026-12-22, simulateur **0.9.0** (J2.5.2-B) : **472 tests** dans la suite par défaut, soit 446 et les 26 tests de `test_scenario_injections.py`. Sous Windows : 453 réussis, 0 échec, 19 ignorés, les mêmes qu'avant. Ce sont des tests avec publieur simulé : aucun test MQTT réel n'a été exécuté pour les injections. État au 2026-12-21, simulateur **0.8.0** (J2.5.2-A) : **446 tests** dans la suite par défaut, soit 405 et les 41 tests de J2.5.2-A. Sous Windows : 427 réussis, 0 échec, 19 ignorés, les mêmes qu'avant (18 tests d'intégration désactivés par défaut et T-STOP-12, propre à POSIX). Les deux nouveaux fichiers passent aussi sous Linux (WSL2, Python 3.12.7). L'état antérieur, de J2.4.5, suit.

État au 2026-12-21, simulateur 0.7.0, à la fin de J2.4.5 (mesuré en J2.4.5-C) : **405 tests** dans la suite par défaut. Sous Windows : 386 réussis, 0 échec, 19 ignorés (les **18 tests d'intégration**, désactivés par défaut, et T-STOP-12, propre à POSIX). Sous Linux (WSL2, Python 3.12.7) : 387 réussis, 0 échec, 18 ignorés (les tests d'intégration). Les tests d'intégration sont exécutés à part, avec le broker réel et `SMART_HOSPITAL_MQTT_IT=1` ; ces exécutions ne forment pas une suite unique avec la suite par défaut. *Historique : 396 tests à la fin de J2.4.4 (380 réussis, 16 ignorés) ; 403 après J2.4.5-B2 ; 404 après J2.4.5-B3 (M-09).* Le catalogue des identifiants de test (NR, T-LOOP, T-STOP, T-SEL, T-SYN, T-HYB…) et leur correspondance avec les fichiers sont dans [`J2.4_PLAN_DE_TEST.md`](J2.4_PLAN_DE_TEST.md).

| Fichier (nombre de tests) | Ce qu'il vérifie |
|---|---|
| `test_source.py` (14) | format strict, conversion sans imputation, ordre, numéros de ligne, `null` attendus, SHA-256 et dérogation |
| `test_reference.py` (5) | correspondance un pour un patient → appareil ; refus des référentiels incohérents |
| `test_contract_builder.py` (11) | exemples du contrat reproduits **à l'octet près** ; **25 493 messages validés par `jsonschema`** avec le vrai schéma ; fidélité à la source par relecture indépendante ; violations refusées |
| `test_replay.py` (13) | run complet avec horloge simulée, échéances absolues, aucun échantillon sauté, isolation, Ctrl+C, manifeste ; écart `sent_time − event_time` avec une horloge système qui dérive : statistiques exactes, avertissement au-delà du seuil configurable, rejeu jamais interrompu, cadence et `event_time` inchangés |
| `test_publisher.py` (17) | enveloppe JSONL ; MQTT avec faux client : QoS 1, octets inchangés, accusés, échecs de connexion, fermeture du client après un échec, délai de reconnexion plafonné à 10 s, compteurs de connexion, renvoi après reconnexion ; ligne de commande en MQTT : déconnexion **après** l'attente des accusés, `--connect-timeout` |
| `test_cli.py` (6) | bout en bout en JSONL : 25 493 lignes, topics, codes de sortie, dérogation SHA-256, `stats.mqtt` nul |
| `test_replay_loop.py` (21) | Replay Loop : passage unique inchangé (empreintes V1 et 2.0.0), 3 passages (76 479 messages validés), tick, `sequence`, `sample_index` et `event_time`, longueurs inégales, `--max-ticks`, arrêts, points de contrôle, manifeste additif, vecteurs `message_id`, doublon QoS 1 contre répétition de boucle, dérive à vitesse 1.0 et 10, invariants des compteurs |
| `test_replay_stop.py` (16) | erreur interne et fermeture contrôlée, refus de paho, seuil de messages en attente, déconnexion continue, erreurs d'écriture du manifeste et de l'attente des accusés, protocole `pending()` / `is_connected()`, verrou et manifeste orphelin (sous-processus tué) |
| `test_selection.py` (19) | sélection : syntaxe de la liste (formes PowerShell et bash), ordre numérique et non lexical, erreurs sans correction, entrées jamais modifiées, contrôles de la configuration ; avec la source réelle : défaut inchangé (empreintes), identité à l'octet avec le run complet, liste explicite, manifeste, deux passages, déterminisme, 53 patients, longueurs inégales |
| `test_cli_selection.py` (7) | bout en bout : `--replay-patients 5` (2 405 lignes), entrées invalides (code 2, rien de publié), contrôles sur le jeu complet (format, SHA-256, affectations), syntaxes de la liste, sélection avec `--loops` et `--max-ticks`, MQTT avec faux client, aide |
| `test_cli_loop.py` (13) | bout en bout : 2 passages en JSONL, `--loops` et `--max-ticks`, refus de la boucle infinie en JSONL, validation des options, aide, boucle infinie en MQTT (faux client), arrêts protecteurs, **vrais signaux** SIGINT, SIGTERM et SIGBREAK, second signal, verrou pendant le run |
| `test_contract_v1.py` (16) | archive du contrat V1 : document, schéma, exemples ; continuité et unicité des identifiants du journal des décisions |
| `test_contract_v2.py` (39) | contrat 2.0.0 : schéma Draft 2020-12, validation et rejets, copie du schéma dans le document, exemples, règles `message_id` et `event_time`, constructeur, projection vers V1 |
| `test_regression_reference.py` (11) | références de non-régression du Replay (`tests/reference/`) : empreintes V1 par projection et empreintes 2.0.0, strictes et normalisées |
| `test_synthetic_reference.py` (18) | référentiels **fabriqués du Replay** (`data/reference/synthetic/`, malgré le nom) : 53 patients, appareils et chambres, unicité, clés étrangères, `is_synthetic`, règle `sequential_v1`, génération reproductible (`scripts/generate_synthetic_reference.py`), sources originales inchangées |
| `test_synthetic.py` (47) | générateur Synthetic seul : identités, graines dérivées, tirages portables, profils, bornes, valeurs de référence figées, reproductibilité, stabilité par préfixe, indépendance (patients, ordre, usages, état global de `random`), dynamique (AR(1), corrélations, régimes, dérive), aucun accès fichier |
| `test_synthetic_runner.py` (27) | mode Synthetic dans l'ordonnanceur : `build_synthetic_message` (exemple du contrat à l'octet près), flux, refus de construction, invariants des messages, passages, plafond, boucle infinie, arrêts et protection, manifeste Synthetic, manifeste Replay (`synthetic: null`) |
| `test_cli_synthetic.py` (33) | mode Synthetic en ligne de commande : bout en bout (C-03), modes invalides, aide, aucune lecture de `data/raw`, MQTT avec faux client, K, graines fournie et tirée, incompatibilités, collisions espace par espace et référentiels invalides (copies temporaires), intégrité des référentiels, non-régression de la CLI Replay à l'octet près |
| `test_hybrid_runner.py` (28) | mode Hybrid dans l'ordonnanceur (J2.4.4-A) : composition 1 + 1 et 53 + 7, ordre Replay puis Synthetic, sous-suites Replay et Synthetic identiques à l'octet aux modes seuls, entrelacement exact, deux passages, longueurs inégales, erreurs d'une source, arrêts, protections avec le faux client paho, manifeste sans clé nouvelle, contrat, refus |
| `test_cli_signals.py` (7) | J2.4.5-B : **vrais signaux envoyés par un autre processus** à la CLI lancée en sous-processus (mode Synthetic, sans `data/raw` ni broker réel) : SIGINT et SIGTERM (POSIX), `CTRL_BREAK_EVENT` (Windows) ; aucun tick partiel ; second signal pendant la production et pendant l'attente des accusés ; relance immédiate ; faux broker local sans PUBACK ; latence ≤ 0,5 s (T-STOP-11 à T-STOP-16) |
| `test_scenario.py` (34) | J2.5.2-A (adapté en J2.5.2-B) : définition (format, graine explicite, champs, JSON strict), règles de composition (D166), compatibilité avec le run, dérivation SHA-256 figée et identique entre processus, compteurs, vérité terrain et cycle de vie (interruption, erreur d'écriture), règle `test_mode`, messages identiques avec et sans scénario |
| `test_cli_scenario.py` (7) | J2.5.2-A : matrice CLI Replay, Synthetic et Hybrid × vitesse 1.0 et 10 × sans ou avec scénario (racine, clé `scenario`, vérité terrain) ; fichier externe ; scénario invalide et boucle infinie refusés (code 2, aucun fichier) |
| `test_scenario_data.py` (17) | J2.5.2-D (D174) : format (trois actions, actions imposées, paramètres, plateau d'au moins 2 ticks, aucune sélection, identifiants hors du périmètre refusés, composition) ; couture (seuls les signaux visés des messages visés changent, à l'octet près ailleurs) ; `set_null`, plateau et référence, saut borné ; champs de la vérité terrain, `devices`, `data_injected`, contrat ; fenêtre en fin de run ; aucun injecteur sans donnée ; donnée puis perte ou doublon sur un même message ; déterminisme entre deux processus ; CLI (Synthetic ; Hybrid, Replay inchangé ; refus en Replay et sur un appareil Replay en Hybrid, sans aucun fichier) |
| `test_scenario_injections.py` (34) | J2.5.2-B : S-08 (D170) ; messages retenus et `--max-pending`, arrêt contrôlé et forcé, invariant non vérifié (D171) ; format des actions (valides, invalides, composition, compatibilité), sélection, cinq mécanismes (perte, doublon, retard, désordre, neuf variantes d'altération), vérité terrain, compteurs et invariant de D147, points de contrôle, messages non relâchés, déterminisme dans deux processus indépendants, cohérence des résultats attendus avec l'Edge 0.3.0, scénario de référence, CLI (Synthetic, Replay et Hybrid) |
| `test_cli_hybrid.py` (19) | mode Hybrid en ligne de commande (J2.4.4-B) : 53 + 7 de bout en bout, égalité à l'octet avec l'ordonnanceur, matrice des options, collisions et `rooms.csv`, ordre des contrôles préalables, graine tirée et reproduite, MQTT avec faux client |
| `integration/test_mqtt_integration.py` (18) | avec Mosquitto réel (désactivés par défaut) : connexion, octets, QoS 1, `retain`, accusés, 25 493 messages sous la racine de test, aucun sous `smart-hospital/`, broker indisponible, redémarrage du broker pendant un rejeu ; J2.4.1-B : 2 passages, redémarrage au second passage, boucle infinie arrêtée par un vrai signal, arrêts protecteurs (broker arrêté) ; J2.4.4-C : M-03, run Hybrid 53 + 7, octets reçus identiques aux octets publiés ; J2.4.5-B3 : M-09, boucle infinie Synthetic arrêtée par un vrai SIGTERM externe (POSIX seulement) ; J2.4.5-C : M-08, mode Synthetic seul (7 patients, graine 42, vitesse 10), octets reçus identiques et comparaison à un run JSONL de référence |

## 9. Limites connues

- Après une coupure MQTT, un abonné peut recevoir des **doublons** (§ 6 ter) : leur suppression revient à l'Edge (D56). Depuis J2.5.1, l'Edge minimal (`docs/edge.md`) les classe en `duplicate` dans `duplicates.jsonl`. Son état étant en mémoire, une déduplication en aval sur `message_id` reste nécessaire après un redémarrage de l'Edge (D156).
- Depuis la version 0.4.0, l'avertissement D71 n'est émis qu'à vitesse 1.0 ; à une autre vitesse, la dérive d'horloge est surveillée à sa place (D105, § 6 bis).
- Après une mise en veille de la machine, les ticks en retard sont rattrapés **sans saut** (règle existante) : une rafale de messages, un retard maximal élevé et, si les accusés ne suivent pas, un arrêt protecteur possible (§ 6 quinquies).
- Le verrou de run est fiable sur la machine du run et sur un disque local ; un manifeste lu sur une autre machine est classé `indeterminate` (§ 6 sexies). Le verrou POSIX (`fcntl.flock`) est vérifié sous Linux (WSL2) en J2.4.5-A, sur tmpfs et sur `/mnt/d`. **Hypothèse non vérifiée** : un verrou pris sous WSL n'est probablement pas vu d'un processus Windows, et inversement ; deux runs lancés l'un sous Windows, l'autre sous WSL, dans le même répertoire `runs/` ne s'excluraient alors pas.
- La fermeture de la fenêtre de console sous Windows n'est pas interceptée : le run devient orphelin (§ 6 sexies). Sous POSIX, SIGHUP (fermeture du terminal, déconnexion SSH) ne l'est pas non plus : le run est classé `orphaned` (D140, P-3, observé en J2.4.5-B4).
- Signaux reçus hors de la fenêtre des gestionnaires (P-1, P-2, P-2b, § 6) : identifiés par lecture du code, **non reproduits**, documentés sans correction (D140).
- Lancé par `timeout -s TERM` **sans** `--preserve-status`, le simulateur s'arrête proprement, mais l'appelant reçoit le code 124 de `timeout` (INF-07b) : lire le manifeste, ou utiliser l'option.
- Portabilité : vérifiée sous Windows et sous Linux (WSL2 Ubuntu 26.04, Python 3.12.7) ; macOS **non vérifié** (D138).
- Les 5 tests d'intégration qui arrêtent ou redémarrent le broker par Docker ont été validés sous Windows en J2.4.4-D. Ils ne sont pas relancés pendant J2.4.5, et ne doivent jamais être lancés depuis WSL : un `docker compose up` lancé depuis WSL pourrait recréer le conteneur (D138).
- Sélection et longueurs inégales : avec une source dérogatoire, au moins deux passages et une sélection qui exclut le plus long enregistrement, les ticks des passages suivants diffèrent de ceux du run complet (D112, § 6 septies).
- Les messages en file pour un abonné à session persistante sont sauvegardés à l'arrêt **normal** du broker. Un arrêt brutal (`docker kill`, panne) peut perdre ceux reçus depuis la dernière sauvegarde automatique (1 800 s).
- Avec `jsonschema` seul, le format `date-time` n'est pas vérifié (il faudrait le paquet `rfc3339-validator`). Les **expressions régulières** du schéma le contrôlent à sa place (D52), et elles sont bien vérifiées.
- Le manifeste n'est pas encore transmis à l'Edge (D55).
- `sent_time` peut être légèrement antérieur à `event_time` (§ 6 bis, D71). Ce comportement est connu, accepté et surveillé.
- **Mode Synthetic** (§ 6 octies) :
  - ses séries sont des données de simulation logicielle, **non cliniques** ; les écarts résiduels de la calibration sont documentés dans [`generateur_synthetic.md`](generateur_synthetic.md) ;
  - la reproductibilité n'est garantie que pour une même version du générateur et une même version mineure de Python (D119) ; elle est vérifiée sous Windows et sous Linux (WSL2), avec Python 3.12.7 : les tests du générateur, valeurs de référence figées comprises, réussissent sur les deux systèmes (J2.4.5-A, J2.4.5-B2) ;
  - à K = 499, un tick coûte environ 26 ms : au-delà d'une vitesse d'environ ×39, les ticks prennent du retard (mesuré en J2.4.3-C, non corrigé) ;
  - la graine tirée n'est journalisée qu'au niveau INFO : avec `--log-level WARNING` ou `ERROR`, elle reste dans le manifeste seulement ;
  - les messages d'erreur de l'analyseur d'arguments (par exemple pour `--mode hybrid`) sont en anglais ;
  - le mode Synthetic **seul** est couvert sur le broker réel par M-08 (J2.4.5-C, scénario nominal, Windows et Linux) et par M-09 (arrêt par SIGTERM, POSIX seulement). M-08 s'exécute dans le processus de test ; sa reproductibilité est comparée à un run JSONL sur le même système, et la concordance entre systèmes repose sur les valeurs de référence figées du générateur. Il avait auparavant été vérifié par un contrôle ponctuel distinct (2026-12-21, vitesse 100, sans redémarrage du broker) et, dans la suite automatisée, avec un faux client paho (T-SYN-24). Les flux Synthetic sont aussi publiés sur le broker réel par le test automatisé M-03 du mode Hybrid ;
  - l'envoi des messages Synthetic vers Kafka reste à décider avec l'Edge (P21, question 2, D130) ;
  - le nom du répertoire `data/reference/synthetic/` prête à confusion : il contient les référentiels du **Replay** (§ 6 octies) ;
- **Mode Hybrid** (§ 6 nonies) :
  - à forte cadence, le débit de livraison est inférieur au débit de production : au-delà d'environ 1 500 messages par seconde soutenus **sur la machine de mesure**, les accusés ne suivent plus, et le run peut devenir `incomplete` (délai `--flush-timeout` atteint, ou arrêt protecteur). Ce n'est pas une limite universelle ;
  - le simulateur fonctionne sur un seul cœur : à saturation, production et envoi réseau se le partagent ;
  - le débit de rattrapage après une longue coupure du broker n'a pas été mesuré ;
  - les limites du Replay (§ 6 septies, D112) et du Synthetic ci-dessus s'appliquent à chaque population.
