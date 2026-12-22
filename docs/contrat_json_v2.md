# Contrat JSON 2.0.0 : messages IoT de signes vitaux

| | |
|---|---|
| **Version du contrat** | `2.0.0` |
| **Statut** | **validé** le 2026-12-20 (décisions D89 à D96 de [DECISION_LOG.md](DECISION_LOG.md)) |
| **Date** | 2026-12-20 |
| **Périmètre** | messages publiés par le simulateur IoT sur Mosquitto et consommés par l'Edge, pour les trois modes : **Replay**, **Synthetic** et **Hybrid** |
| **Schéma de référence** | [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json) (JSON Schema Draft 2020-12, `$id` `urn:smart-hospital:schema:vital-signs:2.0.0`) |
| **Remplace** | le contrat V1 [`docs/contrat_json_v1.md`](contrat_json_v1.md), **archivé** : conservé comme référence historique et de non-régression, il n'est plus émis (D89) |
| **Mise en œuvre** | variante Replay émise par le simulateur depuis J2.4.1-A (version 0.3.0), en passage unique ; boucle Replay : J2.4.1-B (0.4.0) ; variante Synthetic émise depuis J2.4.3 (`--mode synthetic`, simulateur 0.6.0, générateur `smart-hospital-synthetic` 1.0.0) ; les deux variantes émises dans un même run depuis J2.4.4 (`--mode hybrid`, simulateur 0.7.0, D132 à D136). Simulateur actuel : **0.7.0**, modes Replay, Synthetic et Hybrid ; contrat inchangé |

Le fichier `schemas/vital_signs_v2.schema.json` **fait foi**. La copie du schéma reproduite en section 10 lui est identique, ce que vérifie un test automatisé (`tests/test_contract_v2.py`).

### Historique des révisions

| Version | Date | Changements | Décisions |
|---|---|---|---|
| 2.0.0 | 2026-12-20 | Création à partir du V1 (annexe A) : `source` discriminé par `source.kind` (Replay ou Synthetic) ; `replay {speed}` remplacé par `simulation {tick, speed}` ; `event_time` calculé à partir du tick ; topics `…/v2/…`. Tous les autres champs, formats et motifs sont repris du V1 | D89 à D96 |
| 1.0.0 | 2026-12-17 | Contrat V1, Replay BIDMC seulement (`docs/contrat_json_v1.md`, archivé) | D41 à D58 |

---

## 1. Principes

1. **Fidélité à la source (Replay).** Les mesures d'un message Replay sont transmises telles qu'elles figurent dans `Numerics.csv`. Le simulateur ne fait ni correction, ni imputation, ni interpolation, ni normalisation, ni filtrage (D07, D10 à D13).
2. **Provenance explicite.** Chaque message déclare sa source dans `source.kind`. Une donnée synthétique n'est **jamais** présentée comme une ligne BIDMC : sa variante de `source` ne contient aucun champ BIDMC (D82, D90).
3. **Données synthétiques.** Elles sont générées pour la simulation logicielle, de façon déterministe pour une graine donnée. Elles n'ont **aucune valeur clinique** (D86).
4. **Au plus un message par appareil et par tick**, avec les 4 mesures (D28). Une mesure absente vaut `null`, et le message est émis quand même (D10).
5. **Pas de données démographiques** dans les messages : ni âge, ni sexe (D15).
6. **Le schéma vérifie la structure, pas la clinique.** Il ne fixe aucune borne physiologique : RESP = 0, une discordance HR/PULSE ou `time_s = -1` sont des messages valides. Qualifier ces valeurs est le rôle de l'Edge (D39, D50).
7. **Déterminisme.** Pour un même run, `message_id`, `sequence`, `simulation.tick` et `event_time` sont entièrement reproductibles, ainsi que les mesures synthétiques pour une même graine. Seul `sent_time` dépend de l'horloge réelle.

## 2. Transport

| Élément | Règle | Décision |
|---|---|---|
| Topic MQTT, vitesse 1.0, sans scénario | `smart-hospital/v2/devices/{device_id}/vitals` | D92 |
| Topic MQTT, toute autre vitesse (tests isolés) | `smart-hospital-test/v2/devices/{device_id}/vitals` | D69, D72, D92 |
| Topic MQTT, run avec scénario, à **toute** vitesse, 1.0 comprise (tests isolés) | `smart-hospital-test/v2/devices/{device_id}/vitals` | D146, D162 |
| Abonnement de l'Edge de production | **exclusivement** `smart-hospital/v2/devices/+/vitals` | D92 |
| Segment de version du topic | égal à la **version majeure** du contrat (`v2`) | D92 |
| Topic selon la provenance | aucun : Replay et Synthetic partagent la même structure de topic | D92 |
| QoS / retain | QoS 1, `retain = false` | D31 |
| Charge utile | un objet JSON par message MQTT, encodé en UTF-8 sans BOM | n/a |
| Cohérence | le segment `{device_id}` du topic est égal au champ `device_id` du message | D30 |
| Clé Kafka (en aval de l'Edge) | `patient_id` | D32 |

---

## 3. Dictionnaire des champs

12 champs à la racine, tous obligatoires. Aucune autre clé n'est admise (`additionalProperties: false`), ni à la racine ni dans les sous-objets. L'ordre d'émission est celui du tableau (D90) ; dans `source`, `kind` vient en tête.

| Champ | Type JSON | Provenance | Définition et règle | Décision |
|---|---|---|---|---|
| `schema_version` | string, valeur fixe `"2.0.0"` | TECHNIQUE | version du contrat utilisée pour produire le message | D53, D89 |
| `message_type` | string, valeur fixe `"vital_signs"` | TECHNIQUE | type du message | D57 |
| `message_id` | string, UUID v5 | TECHNIQUE | identifiant déterministe du message logique (§ 4.2) | D42 |
| `run_id` | string, UUID v4 | TECHNIQUE | identifiant unique d'une exécution du simulateur (§ 4.1) | D43 |
| `device_id` | string `MON-nnn` | SYNTHÉTIQUE | moniteur émetteur (§ 4.3) | D21, D94 |
| `patient_id` | string `Patient_n` | ORIGINAL (Replay) ; SYNTHÉTIQUE (Synthetic) | Replay : `Patient_id` de `Numerics.csv`, sans modification ; Synthetic : identifiant généré (§ 4.3) | D41, D94 |
| `sequence` | integer ≥ 0 | TECHNIQUE | rang du message pour cet appareil dans ce run (§ 6) | D48, D91 |
| `event_time` | string, horodatage UTC (§ 5.1) | SYNTHÉTIQUE | instant **simulé** de la mesure : `replay_start + simulation.tick × 1 s` (§ 5.3) | D77, D91 |
| `sent_time` | string, horodatage UTC (§ 5.1) | TECHNIQUE | instant **réel** de la sérialisation, avant le premier envoi | D47 |
| `vitals` | object | ORIGINAL (Replay) ; SYNTHÉTIQUE (Synthetic) | les 4 mesures (§ 7) | D50 |
| `vitals.hr_bpm` | integer \| null | idem | `HR`, fréquence cardiaque (bpm) | D08, D50 |
| `vitals.pulse_bpm` | integer \| null | idem | `PULSE`, pouls (bpm) | D08, D50 |
| `vitals.resp_rpm` | integer \| null | idem | `RESP`, fréquence respiratoire (/min) | D08, D50 |
| `vitals.spo2_pct` | integer \| null | idem | `SpO2`, saturation (%) | D08, D50 |
| `source` | object, **union discriminée** par `kind` | n/a | provenance du message (§ 8) | D82, D90 |
| `source.kind` | string, `"replay"` ou `"synthetic"` | TECHNIQUE | choisit la variante de `source` | D90 |
| `source.dataset` | string, valeur fixe `"BIDMC"` | TECHNIQUE | **Replay seulement** : jeu de données d'origine | D57, D90 |
| `source.file` | string, valeur fixe `"Numerics.csv"` | TECHNIQUE | **Replay seulement** : fichier d'origine | D57, D90 |
| `source.line` | integer ≥ 2 | DÉRIVÉ | **Replay seulement** : ligne physique dans le fichier (l'en-tête est la ligne 1) | D51 |
| `source.time_s` | integer, sans borne | ORIGINAL | **Replay seulement** : `Time[s]` brut, **y compris −1** | D13 |
| `source.sample_index` | integer ≥ 0 | DÉRIVÉ | **Replay seulement** : rang de l'échantillon dans l'enregistrement du patient (de 0 à 480 pour BIDMC) | D14, D77 |
| `source.generator` | string, valeur fixe `"smart-hospital-synthetic"` | TECHNIQUE | **Synthetic seulement** : générateur | D90 |
| `source.generator_version` | string `x.y.z` | TECHNIQUE | **Synthetic seulement** : version du générateur (SemVer, sans préfixe) | D90 |
| `simulation` | object | n/a | paramètres du temps simulé | D90 |
| `simulation.tick` | integer ≥ 0 | TECHNIQUE | compteur global du run (`global_tick` de D77), commun à tous les flux (§ 5.3) | D77, D91 |
| `simulation.speed` | number > 0 | TECHNIQUE | facteur de vitesse ; 1.0 = temps réel | D45, D90 |

---

## 4. Identifiants

### 4.1 `run_id`

- Il s'agit d'un **UUID v4** généré **une seule fois** au démarrage d'une exécution, et partagé par tous les messages de tous les flux du run, Replay et Synthetic.
- Il est écrit en forme canonique : minuscules et tirets, par exemple `3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d`.
- Il délimite la portée de `sequence`, de `simulation.tick` et de `message_id`. Une nouvelle exécution reçoit **un nouveau `run_id`**.

### 4.2 `message_id`

```
message_id = UUIDv5( NAMESPACE_MESSAGE_ID , "{run_id}:{device_id}:{sequence}" )
```

| Élément | Valeur |
|---|---|
| `NAMESPACE_MESSAGE_ID` | **`ec3d2514-05b8-5d48-a09c-852cf02c9cf1`** (constante fixe, inchangée depuis le V1) |
| Origine de la constante | `uuid5(NAMESPACE_URL, "urn:smart-hospital:message-id")`, où `NAMESPACE_URL` = `6ba7b811-9dad-11d1-80b4-00c04fd430c8` (RFC 4122) |
| Nom haché | chaîne UTF-8 `"{run_id}:{device_id}:{sequence}"` : `run_id` en forme canonique minuscule, `device_id` tel quel, `sequence` en décimal sans zéros de tête |
| Forme | UUID canonique en minuscules |

La formule est **identique à celle du V1** : un même triplet (`run_id`, `device_id`, `sequence`) donne le même `message_id` dans les deux versions. Elle ne dépend ni de `simulation.tick`, ni de `source.kind`, ni de `sample_index`. **La constante ne doit jamais être régénérée** (§ 14).

Conséquences :
- Un même message logique a **toujours** le même `message_id`, même si le message est reconstruit ou retransmis.
- Deux runs différents ne produisent **jamais** le même `message_id`.
- Dans un run, `message_id` est unique **si `device_id` est unique dans le run, toutes sources confondues** (§ 4.3) : c'est la condition de l'unicité entre Replay et Synthetic.
- En boucle, `sequence` continue d'un passage à l'autre : la répétition d'une ligne source au passage suivant reçoit un **nouveau** `message_id`, et ne peut donc pas être confondue avec une retransmission (§ 12).

Vecteurs de test (avec `run_id = 3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d`) :

| `device_id` | `sequence` | `message_id` attendu | Situation |
|---|---|---|---|
| MON-023 | 0 | `86e55fe4-073c-5543-a424-66080b0c1c06` | Replay, premier message (vecteur V1) |
| MON-023 | 1 | `505dc73a-2a70-5c5d-8f5f-a84a895afbff` | Replay (vecteur V1) |
| MON-019 | 0 | `01972203-cd6e-5ab1-98ab-a9c4cc736da1` | Replay (vecteur V1) |
| MON-013 | 63 | `a76cc708-8588-524f-b876-4e1238fcc701` | Replay (vecteur V1) |
| MON-001 | 480 | `67d8f557-fd7b-5341-93f6-a99110d4a204` | Replay, dernier échantillon du passage 0 (vecteur V1) |
| MON-001 | 481 | `fff798d4-3bac-5b37-9d3a-9ffc3550235b` | Replay, passage 1, `sample_index` 0 (J2.4.1-B) |
| MON-023 | 481 | `2de1f338-37e5-543c-ba31-e134d2c506de` | Replay, passage 1, `sample_index` 0 (J2.4.1-B) |
| MON-001 | 961 | `eca99bf2-00ef-564b-a661-2328c594b30f` | Replay, passage 1, `sample_index` 480 (J2.4.1-B) |
| MON-001 | 962 | `7891d7fc-800f-5a83-ae0d-cff43af0f5d4` | Replay, passage 2, `sample_index` 0 (J2.4.1-B) |
| MON-501 | 0 | `3272e60f-4797-5ee5-b24b-6e2f4ebe5cb2` | Synthetic, premier message |
| MON-501 | 1 | `d21c668f-749f-54ac-bc88-da05b97e3dd3` | Synthetic |
| MON-501 | 120 | `c2483572-5ff3-592e-a3e8-b49c8f08f62c` | Synthetic (exemple Hybrid, § 9.6) |
| MON-001 | 120 | `c6285053-3a54-59a6-81c2-40daf00b540c` | Replay (exemple Hybrid, § 9.6) |

### 4.3 `device_id` et `patient_id`

- **Replay** : `patient_id` est la valeur `Patient_id` d'origine, sans recodage (D41). `device_id` est le moniteur affecté à ce patient selon `assignments.csv` (règle `sequential_v1`, D21) : MON-001 à MON-053.
- **Synthetic** (D94) : le patient synthétique `k_s` (1 ≤ `k_s` ≤ K) reçoit `device_id = MON-{500 + k_s}` (MON-501, MON-502…) et `patient_id = Patient_{1000 + k_s}` (Patient_1001, Patient_1002…). Le motif `MON-nnn` limite donc K à 499.
- `device_id` est **unique dans un run, toutes sources confondues**, et un appareil n'est associé qu'à un patient.
- Les motifs sont ceux du V1 : `^MON-[0-9]{3}$` et `^Patient_[1-9][0-9]*$`.
- Le schéma ne peut vérifier ni la cohérence entre `device_id` et `patient_id`, ni l'unicité dans un run : ce sont des règles du simulateur (tests) et de l'Edge (§ 11.3).

---

## 5. Temps

### 5.1 Format commun

Tous les horodatages suivent **RFC 3339 en UTC, avec le suffixe `Z` et exactement 3 décimales** : `YYYY-MM-DDThh:mm:ss.sssZ`. Un décalage horaire comme `+00:00`, l'absence de millisecondes ou une autre précision sont **refusés** par le motif du schéma (D52).

### 5.2 Les trois notions de temps (D77)

| Notion | Champs | Horloge | Règle |
|---|---|---|---|
| Temps **source** | `source.time_s`, `source.sample_index` (Replay seulement) | aucune : ce sont des valeurs de la source | `time_s` est copié tel quel ; `sample_index` est la position de l'échantillon dans l'enregistrement, qui revient à 0 à chaque passage |
| Temps **simulé** | `simulation.tick`, `event_time` | horloge simulée du run | `event_time = replay_start + tick × 1 s` |
| Temps **réel** | `sent_time` | horloge système du simulateur | lu à la sérialisation, avant le premier envoi |

L'horloge **monotone** du simulateur cadence les ticks. C'est un mécanisme interne, qui n'apparaît dans aucun message (D71, D80).

### 5.3 `simulation.tick` et `event_time` (D77, D91)

```
event_time = replay_start + simulation.tick secondes
```

- `simulation.tick` est le **compteur global du run**, commun à tous les flux, Replay et Synthetic. Il vaut 0 au premier tick, augmente de 1 à chaque tick pendant toute l'exécution, y compris d'un passage à l'autre, et n'est jamais remis à zéro.
- `replay_start` est **un seul instant UTC**, à la milliseconde, pris **une fois** au démarrage du run et commun à tous les flux (D36, D46).
- Le calcul **ne dépend ni de `time_s` ni de `speed`** :
  - Ne pas dépendre de `time_s` aligne Patient_23 sur les autres patients : son échantillon `time_s = -1` est émis au tick 0, donc `event_time = replay_start`.
  - Ne pas dépendre de `speed` garde **une seconde simulée par tick à toute vitesse** (D09, D91). La vitesse ne change que le rythme réel de publication.
- `event_time` n'est **jamais** lu sur l'horloge au moment de l'envoi. Il ne subit donc pas les variations de cadence, et il est reproductible.
- `replay_start` se retrouve à partir de **n'importe quel message** : `event_time − simulation.tick s`. Cette différence est **constante** pour un `run_id`. Il figure aussi dans le manifeste de run (§ 13).
- Au même tick, tous les messages d'un run ont le même `event_time`.
- `simulation.tick` est une information de **diagnostic et de traçabilité** : la chronologie repose sur `event_time`, l'ordre et les pertes sur `sequence` (§ 6). Aucune règle métier de l'Edge ne s'appuie sur `tick` (D93).

### 5.4 `sent_time` (D47)

- C'est l'heure système UTC lue **au moment de la sérialisation du message, juste avant le premier envoi**. L'envoi effectif peut être plus tardif (file du client MQTT, coupure, retransmission).
- Lors d'une retransmission QoS 1, le contenu n'est pas reconstruit : `sent_time` **reste identique** et désigne toujours la première tentative.
- À vitesse 1.0, `sent_time` peut précéder légèrement `event_time`, à cause de la dérive entre l'horloge système et l'horloge monotone (D71, D80). Le contrat n'impose pas `sent_time ≥ event_time`.
- L'Edge peut calculer un retard en soustrayant `sent_time` de son heure de réception, à condition que les horloges soient synchronisées.

### 5.5 Vitesse (`simulation.speed`, D45)

- `simulation.speed = 1.0` est la **vitesse normale**, dans tous les modes : `event_time` et `sent_time` restent alors proches.
- Une vitesse différente de 1.0 est réservée à des **tests isolés**, publiés sous `smart-hospital-test/` (D69, D72). Un run avec scénario est lui aussi un test isolé, publié sous `smart-hospital-test/` quelle que soit sa vitesse (D146, D162). Cette précision documentaire ne change ni le schéma ni la version 2.0.0. Comme l'intervalle de 1 s entre deux ticks est conservé, `event_time` prend de l'avance sur l'heure réelle : à ×10, après 48 s réelles, il est environ 432 s dans le futur.
- **Ces flux ne doivent jamais être envoyés vers Kafka.**

---

## 6. Séquencement (D48, D91)

- `sequence` est tenu **pour chaque couple (`run_id`, `device_id`)**. Il **commence à 0** et **augmente de 1** pour chaque message produit. Il n'est jamais remis à zéro au cours d'un run, et le simulateur ne saute jamais un numéro volontairement.
- Si un message produit n'est pas reçu, son numéro **manque** dans la séquence : ce **trou** permet à l'Edge de détecter la perte.
- Un appareil qui n'émet rien à un tick (**silence**, par exemple un enregistrement Replay plus court que les autres en fin de passage) ne consomme **aucun** numéro. Un écart d'`event_time` de plus d'une seconde **sans trou de `sequence`** est donc un silence, pas une perte.
- `sequence`, `simulation.tick` et `source.sample_index` sont **trois grandeurs distinctes** :

| Grandeur | Portée | Remise à zéro | Signification |
|---|---|---|---|
| `simulation.tick` | run (tous les flux) | jamais | temps simulé ; donne `event_time` |
| `sequence` | appareil | jamais | rang du message ; donne `message_id` et révèle les pertes |
| `source.sample_index` | enregistrement source (Replay) | à chaque passage | position dans la source ; donne `source.line` |

- Invariants : `sequence ≤ simulation.tick` pour tout message.
  - **Replay en passage unique** (le seul mode émis en J2.4.1-A) : `tick = sequence = sample_index`.
  - **Replay en boucle** (J2.4.1-B) : `sample_index = tick mod L` et `sequence = ℓ × len_d + sample_index`, où `L` est la longueur du plus long enregistrement du run, `len_d` celle de l'enregistrement de l'appareil et `ℓ = ⌊tick / L⌋` le numéro du passage.
  - **Synthetic** : un message à chaque tick, d'où `sequence = tick`.
- L'invariant V1 `sequence == source.sample_index` n'est vrai qu'en passage unique.
- Volumes d'un passage complet Replay de la source auditée : 481 messages par appareil, 25 493 au total.

---

## 7. Mesures (`vitals`) (D50)

- Les **4 clés sont toujours présentes**, dans cet ordre : `hr_bpm`, `pulse_bpm`, `resp_rpm`, `spo2_pct`.
- Chaque valeur est un **entier ou `null`**. Le schéma n'a **aucune borne numérique** : RESP = 0 (Patient_13), un PULSE de 37 (Patient_39) ou une SpO2 de 83 (Patient_32) sont des valeurs valides.
- **Replay** :
  - une cellule vide dans la source donne `null`, **jamais 0**, et jamais de valeur imputée ;
  - une valeur présente est transmise comme **l'entier d'origine**, sans correction.
  - Volumes attendus de `null` sur un passage complet, d'après l'audit : HR 4, PULSE 128, RESP 153, SpO2 128.
- **Synthetic** :
  - les valeurs sont des entiers de simulation, sans valeur clinique ;
  - le générateur n'émet pas de `null` par défaut, car les absences relèveront du Scenario Engine (D88) ;
  - le schéma admet `null` pour les deux provenances.
- Une valeur est sérialisée **comme un entier JSON** (`94`, et non `94.0`). Le schéma ne peut pas le garantir (§ 11.2) : c'est une règle du simulateur, vérifiée par ses tests.

## 8. Provenance (`source`)

`source` est une **union discriminée** par `source.kind`. Chaque variante n'admet que ses propres champs : une source Synthetic refuse tout champ BIDMC, et une source Replay refuse les champs du générateur (D90).

### 8.1 Replay (`kind = "replay"`)

- `source.line` désigne la ligne physique dans `Numerics.csv`, l'en-tête étant la ligne 1. Pour le fichier audité, `line = 2 + (n − 1) × 481 + sample_index`, où *n* est le numéro du patient. Cette relation a été vérifiée sur les 25 493 lignes.
- `source.line` n'a de sens que pour **la version exacte** du fichier, identifiée par son SHA-256 dans le manifeste de run (§ 13). En effet, `data/raw/` n'est pas versionné dans git.
- `source.time_s` est copié **strictement** : c'est un entier, −1 compris, jamais décalé.
- En boucle (J2.4.1-B), `source.line`, `source.time_s` et `source.sample_index` décrivent la ligne rejouée : ils sont **identiques d'un passage à l'autre**. La clé (`patient_id`, `source.time_s`) n'est donc plus unique dans un run ; la déduplication repose sur `message_id` seul (§ 12).

### 8.2 Synthetic (`kind = "synthetic"`)

- `source.generator` vaut toujours `"smart-hospital-synthetic"`. Un autre générateur exigerait une nouvelle version du contrat (§ 14).
- `source.generator_version` est la version du générateur au format SemVer `x.y.z` (par exemple `1.0.0`). Elle peut évoluer sans changement du contrat.
- La graine, les profils des patients et leur indice `k_s` figurent dans le **manifeste** de run (§ 13), pas dans les messages.
- Aucune ligne, aucun fichier et aucune métadonnée BIDMC ne sont jamais inventés pour une donnée synthétique (D82).

### 8.3 Début de passage (Replay en boucle)

Au début de chaque passage, `source.sample_index` revient à 0 alors que `sequence` et `tick` continuent. La paire `sample_index = 0` et `sequence > 0` marque ce début. Le saut de mesures entre la fin d'un passage et le début du suivant est un **artefact de simulation connu**, qui n'a aucune signification clinique (D35, P10).

---

## 9. Exemples

Valeurs communes aux exemples : `run_id = 3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d` et `replay_start = 2026-12-17T10:00:00.000Z`. Ces deux valeurs sont **illustratives**.
- **Exemples Replay** : les mesures, `source.*`, `message_id`, `event_time` et `simulation.tick` sont **exacts**, calculés à partir de la source et des règles des § 4.2 et 5.3.
- **Exemples Synthetic** : les **mesures sont illustratives** et sans valeur clinique ; les identifiants et les temps suivent les règles du contrat.
- Les `sent_time` sont illustratifs.

### 9.1 Replay, message complet : Patient_23, `time_s = -1` (ligne 10584 : `Patient_23,-1,63,63,18,97`)

Même message logique que l'exemple 9.1 du V1, avec le même `message_id`.

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "86e55fe4-073c-5543-a424-66080b0c1c06",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-023",
  "patient_id": "Patient_23",
  "sequence": 0,
  "event_time": "2026-12-17T10:00:00.000Z",
  "sent_time": "2026-12-17T10:00:00.004Z",
  "vitals": { "hr_bpm": 63, "pulse_bpm": 63, "resp_rpm": 18, "spo2_pct": 97 },
  "source": { "kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 10584, "time_s": -1, "sample_index": 0 },
  "simulation": { "tick": 0, "speed": 1.0 }
}
```

### 9.2 Replay, message partiel : Patient_19, PULSE et SpO2 absents (ligne 8660 : `Patient_19,0,74,,15.0,`)

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "01972203-cd6e-5ab1-98ab-a9c4cc736da1",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-019",
  "patient_id": "Patient_19",
  "sequence": 0,
  "event_time": "2026-12-17T10:00:00.000Z",
  "sent_time": "2026-12-17T10:00:00.003Z",
  "vitals": { "hr_bpm": 74, "pulse_bpm": null, "resp_rpm": 15, "spo2_pct": null },
  "source": { "kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 8660, "time_s": 0, "sample_index": 0 },
  "simulation": { "tick": 0, "speed": 1.0 }
}
```

### 9.3 Replay, anomalie conservée : Patient_13, RESP = 0 (ligne 5837 : `Patient_13,63,66,66,0.0,100`)

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "a76cc708-8588-524f-b876-4e1238fcc701",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-013",
  "patient_id": "Patient_13",
  "sequence": 63,
  "event_time": "2026-12-17T10:01:03.000Z",
  "sent_time": "2026-12-17T10:01:03.002Z",
  "vitals": { "hr_bpm": 66, "pulse_bpm": 66, "resp_rpm": 0, "spo2_pct": 100 },
  "source": { "kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 5837, "time_s": 63, "sample_index": 63 },
  "simulation": { "tick": 63, "speed": 1.0 }
}
```

### 9.4 Replay en boucle, début du passage 1 : Patient_23, tick 481

Ce message illustre la sémantique de la boucle (J2.4.1-B). `sample_index` revient à 0 et la ligne rejouée est la même qu'en 9.1, mais `sequence` et `tick` continuent : le `message_id` est nouveau, et `event_time` vaut `replay_start + 481 s`.

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "2de1f338-37e5-543c-ba31-e134d2c506de",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-023",
  "patient_id": "Patient_23",
  "sequence": 481,
  "event_time": "2026-12-17T10:08:01.000Z",
  "sent_time": "2026-12-17T10:08:01.004Z",
  "vitals": { "hr_bpm": 63, "pulse_bpm": 63, "resp_rpm": 18, "spo2_pct": 97 },
  "source": { "kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 10584, "time_s": -1, "sample_index": 0 },
  "simulation": { "tick": 481, "speed": 1.0 }
}
```

### 9.5 Synthetic : premier message du patient synthétique 1 (MON-501)

La source ne contient aucun champ BIDMC. Les mesures sont illustratives.

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "3272e60f-4797-5ee5-b24b-6e2f4ebe5cb2",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-501",
  "patient_id": "Patient_1001",
  "sequence": 0,
  "event_time": "2026-12-17T10:00:00.000Z",
  "sent_time": "2026-12-17T10:00:00.005Z",
  "vitals": { "hr_bpm": 78, "pulse_bpm": 77, "resp_rpm": 16, "spo2_pct": 98 },
  "source": { "kind": "synthetic", "generator": "smart-hospital-synthetic", "generator_version": "1.0.0" },
  "simulation": { "tick": 0, "speed": 1.0 }
}
```

### 9.6 Hybrid : deux messages du même tick (tick 120)

Dans un run Hybrid, les messages Replay et Synthetic suivent le **même** contrat (D89, D87). Ils partagent le même `run_id`, le même tick et le même `event_time`, sur des appareils distincts, et seul `source.kind` les distingue. Dans un tick, les flux Replay sont émis avant les flux Synthetic (D134). Le premier message est exact (ligne 122 : `Patient_1,120,92,,22,`) ; les mesures du second sont illustratives.

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "c6285053-3a54-59a6-81c2-40daf00b540c",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-001",
  "patient_id": "Patient_1",
  "sequence": 120,
  "event_time": "2026-12-17T10:02:00.000Z",
  "sent_time": "2026-12-17T10:02:00.001Z",
  "vitals": { "hr_bpm": 92, "pulse_bpm": null, "resp_rpm": 22, "spo2_pct": null },
  "source": { "kind": "replay", "dataset": "BIDMC", "file": "Numerics.csv", "line": 122, "time_s": 120, "sample_index": 120 },
  "simulation": { "tick": 120, "speed": 1.0 }
}
```

```json
{
  "schema_version": "2.0.0",
  "message_type": "vital_signs",
  "message_id": "c2483572-5ff3-592e-a3e8-b49c8f08f62c",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-501",
  "patient_id": "Patient_1001",
  "sequence": 120,
  "event_time": "2026-12-17T10:02:00.000Z",
  "sent_time": "2026-12-17T10:02:00.003Z",
  "vitals": { "hr_bpm": 81, "pulse_bpm": 80, "resp_rpm": 17, "spo2_pct": 97 },
  "source": { "kind": "synthetic", "generator": "smart-hospital-synthetic", "generator_version": "1.0.0" },
  "simulation": { "tick": 120, "speed": 1.0 }
}
```

---

## 10. JSON Schema (Draft 2020-12)

Ceci est une copie de [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json), qui fait foi.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "urn:smart-hospital:schema:vital-signs:2.0.0",
  "title": "VitalSignsMessage",
  "description": "Contrat JSON 2.0.0 des messages IoT de signes vitaux, Replay et Synthetic (Simulateur -> MQTT -> Edge). Voir docs/contrat_json_v2.md.",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "schema_version", "message_type", "message_id", "run_id", "device_id", "patient_id",
    "sequence", "event_time", "sent_time", "vitals", "source", "simulation"
  ],
  "properties": {
    "schema_version": { "const": "2.0.0" },
    "message_type": { "const": "vital_signs" },
    "message_id": {
      "type": "string",
      "format": "uuid",
      "pattern": "^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
    },
    "run_id": {
      "type": "string",
      "format": "uuid",
      "pattern": "^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
    },
    "device_id": { "type": "string", "pattern": "^MON-[0-9]{3}$" },
    "patient_id": { "type": "string", "pattern": "^Patient_[1-9][0-9]*$" },
    "sequence": { "type": "integer", "minimum": 0 },
    "event_time": {
      "type": "string",
      "format": "date-time",
      "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}Z$"
    },
    "sent_time": {
      "type": "string",
      "format": "date-time",
      "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\\.[0-9]{3}Z$"
    },
    "vitals": {
      "type": "object",
      "additionalProperties": false,
      "required": ["hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct"],
      "properties": {
        "hr_bpm": { "type": ["integer", "null"] },
        "pulse_bpm": { "type": ["integer", "null"] },
        "resp_rpm": { "type": ["integer", "null"] },
        "spo2_pct": { "type": ["integer", "null"] }
      }
    },
    "source": {
      "oneOf": [
        { "$ref": "#/$defs/replay_source" },
        { "$ref": "#/$defs/synthetic_source" }
      ]
    },
    "simulation": {
      "type": "object",
      "additionalProperties": false,
      "required": ["tick", "speed"],
      "properties": {
        "tick": { "type": "integer", "minimum": 0 },
        "speed": { "type": "number", "exclusiveMinimum": 0 }
      }
    }
  },
  "$defs": {
    "replay_source": {
      "type": "object",
      "additionalProperties": false,
      "required": ["kind", "dataset", "file", "line", "time_s", "sample_index"],
      "properties": {
        "kind": { "const": "replay" },
        "dataset": { "const": "BIDMC" },
        "file": { "const": "Numerics.csv" },
        "line": { "type": "integer", "minimum": 2 },
        "time_s": { "type": "integer" },
        "sample_index": { "type": "integer", "minimum": 0 }
      }
    },
    "synthetic_source": {
      "type": "object",
      "additionalProperties": false,
      "required": ["kind", "generator", "generator_version"],
      "properties": {
        "kind": { "const": "synthetic" },
        "generator": { "const": "smart-hospital-synthetic" },
        "generator_version": {
          "type": "string",
          "pattern": "^(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)$"
        }
      }
    }
  }
}
```

---

## 11. Règles de validation

### 11.1 Ce que vérifie le schéma

- La présence des 12 champs racine, des 4 clés de `vitals` et des 2 clés de `simulation`. Toute clé supplémentaire est refusée, à tous les niveaux.
- La variante de `source`, choisie par `source.kind` :
  - **Replay** : `kind`, `dataset`, `file`, `line`, `time_s`, `sample_index`, sans aucune autre clé ;
  - **Synthetic** : `kind`, `generator`, `generator_version`, sans aucune autre clé.

  Une source qui mélange les deux, ou dont `kind` est absent ou inconnu, est refusée.
- Les types et les valeurs fixes : `schema_version = "2.0.0"`, `message_type = "vital_signs"`, `source.dataset = "BIDMC"`, `source.file = "Numerics.csv"`, `source.generator = "smart-hospital-synthetic"`.
- Les **motifs** (D52) :
  - UUID v5 en minuscules pour `message_id` ;
  - UUID v4 en minuscules pour `run_id` ;
  - `MON-nnn` pour `device_id` ;
  - `Patient_n` pour `patient_id`, sans zéro de tête ;
  - horodatage UTC à la milliseconde pour `event_time` et `sent_time` ;
  - `x.y.z` pour `generator_version`.
- Les bornes **structurelles** uniquement : `sequence ≥ 0`, `simulation.tick ≥ 0`, `simulation.speed > 0`, `source.line ≥ 2`, `source.sample_index ≥ 0`.

### 11.2 Ce qu'il faut savoir sur le Draft 2020-12

- **`format` est une simple annotation par défaut.** Un validateur standard ne vérifie pas `uuid` ni `date-time` sans configuration explicite. C'est pourquoi chaque `format` est accompagné d'un `pattern`, qui lui est toujours vérifié (D52).
- **`integer` accepte un nombre dont la partie décimale est nulle.** Le schéma accepte donc `94.0` ou `481.0`. La forme lexicale entière (`94`, `481`) relève de la sérialisation du simulateur, qui la garantit, et de ses tests, qui la vérifient : le schéma seul ne la garantit pas.
- L'union de `source` utilise `oneOf`, `$ref` et `$defs`. Un message dont la source est invalide est signalé comme « non valide pour aucune des variantes », ce qui est peu explicite. L'Edge peut lire `source.kind` avant de valider, pour produire un diagnostic plus clair.
- Les motifs utilisent `[0-9]` et non `\d`, pour éviter qu'un moteur d'expressions régulières Unicode n'accepte des chiffres non ASCII.
- **Saut de ligne final.** JSON Schema prévoit la sémantique ECMA-262, où `$` ne correspond qu'à la fin de la chaîne : `"MON-001\n"` ou un horodatage suivi de `\n` sont refusés. La bibliothèque Python `jsonschema` applique le moteur `re`, où `$` accepte aussi un saut de ligne final : elle accepte donc ces valeurs, pour ce schéma comme pour le schéma V1, qui a les mêmes motifs. Le simulateur n'émet jamais de tels caractères, et ses tests vérifient la sémantique ECMA-262 (`tests/test_contract_v2.py`). L'Edge devra utiliser un validateur conforme ou une vérification équivalente.

### 11.3 Ce que le schéma ne peut pas vérifier

| Règle | Responsable |
|---|---|
| `message_id` est égal à `UUIDv5(NS, "{run_id}:{device_id}:{sequence}")` | tests du simulateur ; contrôle facultatif par l'Edge |
| `event_time` est égal à `replay_start + simulation.tick s` ; `event_time − tick` est constant pour un `run_id` | tests du simulateur ; contrôle facultatif par l'Edge |
| `sequence ≤ simulation.tick` ; en passage unique, `tick = sequence = sample_index` (§ 6) | tests du simulateur |
| `device_id` unique dans un run, toutes sources confondues ; un patient par appareil | tests du simulateur ; Edge |
| aucune valeur `null` changée en 0 ; mesures Replay identiques à la source | tests du simulateur (comparaison avec `Numerics.csv`) |
| entiers sérialisés sans `.0` (`sequence`, `tick`, mesures) | tests du simulateur |
| ordre d'émission des clés (§ 3) | sérialisation du simulateur et tests ; sans effet sur la validité |
| `device_id` du message identique à celui du topic ; segment de version du topic égal à la version majeure | Edge |
| `device_id` et `patient_id` cohérents avec `assignments.csv` (Replay) ou avec le manifeste (Synthetic) | Edge |
| trous, retards, désordre, doublons, silences | Edge (§ 12) |

---

## 12. Doublons, absences et limites de détection

### 12.1 Responsabilités (D56)

- **Kafka ne déduplique pas les messages à partir de `message_id`.** L'idempotence du producteur Kafka ne protège que contre ses propres réessais. **La déduplication des messages IoT revient à l'Edge.**
- La clé de déduplication est `message_id`, ce qui revient au même que le triplet (`run_id`, `device_id`, `sequence`). La déduplication se fait **à l'intérieur d'un run**, et **jamais** sur la clé source (`patient_id`, `time_s`), qui se répète légitimement d'un run à l'autre et d'un passage à l'autre.
- `message_id` est conservé en aval, ce qui permet un contrôle d'unicité dans Databricks si besoin.

### 12.2 Cas traités

| Cas | Comment le contrat le rend identifiable |
|---|---|
| Retransmission QoS 1 | même `message_id` et mêmes octets : l'Edge ignore le doublon |
| Répétition d'une ligne source au passage suivant (boucle) | même `source.line`, mais `sequence`, `tick` et `message_id` **différents** : ce n'est pas un doublon |
| Nouvelle exécution | nouveau `run_id`, donc nouveaux `message_id`, et `sequence` et `tick` qui repartent à 0. L'Edge tient un état distinct pour chaque run |
| Valeur absente | message présent, clé présente avec `null` (différent de 0) |
| Message entier absent | trou dans `sequence` pour (`run_id`, `device_id`) ; absence déclarée après un **délai de tolérance** |
| Silence d'un appareil (aucun message à un tick) | écart d'`event_time` sans trou de `sequence` : pas une perte |
| Début d'un passage (boucle) | `source.sample_index = 0` avec `sequence > 0` : artefact de simulation (§ 8.3) |
| Message en retard | `sequence` inférieure à la prochaine attendue et jamais vue ; retard mesuré à partir de `sent_time` |
| Message hors ordre | l'ordre se reconstitue avec `sequence` (et `event_time`) |
| Message Synthetic | `source.kind = "synthetic"` ; il n'est jamais confondu avec une mesure BIDMC |

Le **délai de tolérance** avant de déclarer un message manquant, le **traitement d'un message arrivé après avoir été déclaré manquant** et la **durée de mémoire de déduplication** sont des **paramètres de l'Edge, non fixés** par ce contrat (D39).

### 12.3 Limites de détection

- **Perte du premier message** : détectable, puisque `sequence` commence à 0.
- **Perte des derniers messages d'un appareil, ou arrêt du simulateur en cours de run** : **pas détectable à partir des seuls messages de mesure**. L'Edge doit connaître le nombre de messages attendu, que fournit le manifeste de run (§ 13).
- Un trou n'est connu qu'à l'arrivée d'un message de séquence supérieure. Sans message suivant, l'absence ne peut être établie que par le manifeste et un délai.

---

## 13. Manifeste de run (D54, D55)

Un manifeste accompagne chaque exécution. Il doit être **accessible à l'Edge**. Son format définitif et son **mécanisme de transmission** n'ont **pas encore été conçus**. Une piste envisagée est d'utiliser des messages de contrôle MQTT de début et de fin de run. Le manifeste local actuel (`runs/<run_id>.json`, D62) déclare `schema_version = "2.0.0"`.

Contenu minimal exigé :

| Information | Exemple | Utilité |
|---|---|---|
| `run_id` | UUID v4 | rattache le manifeste aux messages |
| Version du contrat et du simulateur | `2.0.0`, `0.3.0` | interprétation des messages ; reproductibilité |
| SHA-256 de la source Replay | `0f68a409…c0fd968` (`Numerics.csv`) | identifie la version exacte du fichier rejoué ; donne son sens à `source.line` |
| `replay_start` | `2026-12-17T10:00:00.000Z` | origine de `event_time` (aussi égale à `event_time − tick` de chaque message) |
| Nombre de messages attendus, par appareil | 481 par appareil pour un passage complet | permet de détecter la perte des derniers messages |
| `speed` | 1.0 | interprétation de l'écart entre `event_time` et `sent_time` ; identification des runs de test |
| Plan de run (J2.4.1-B) | longueur `L` d'un passage, nombre de passages, cause de fin | interprétation des boucles et de l'arrêt |
| Sélection Replay (J2.4.2) | patients et appareils retenus | messages attendus |
| Synthetic (J2.4.3) | graine et son origine, version du générateur, patients et profils | reproductibilité des séries synthétiques |

Ce sont des informations exigées et non des noms de champs. Le schéma du manifeste sera défini avec son mécanisme de transmission.

---

## 14. Politique de versionnement (D53, D89, D92)

- Ce schéma accepte **uniquement** `schema_version = "2.0.0"`. L'Edge valide chaque message avec le schéma de sa version et **n'accepte que la version 2.0.0** : tout autre `schema_version`, `1.0.0` comprise, est rejeté (D93).
- `additionalProperties: false` est appliqué à tous les niveaux. **Toute modification**, y compris l'ajout d'un champ facultatif (par exemple un futur marqueur de scénario, D88), crée une nouvelle version du contrat, avec son propre fichier de schéma et son propre `$id` (`urn:smart-hospital:schema:vital-signs:<version>`). Elle doit être documentée et consignée dans le journal des décisions **avant** d'être produite.
- Une évolution **incompatible** fait passer à une version majeure (`3.0.0`) **et** change le segment de version du topic. Exemples : supprimer ou renommer un champ, changer un type, changer `NAMESPACE_MESSAGE_ID`, changer la règle de `event_time`.
- Le contrat V1 (`1.0.0`) est **archivé** : son document et son schéma sont conservés sans modification de fond, et ne sont plus émis. Ils restent la référence des empreintes de non-régression (D83, D95).

## 15. Points ouverts (hors contrat 2.0.0)

| Point | Où il sera traité |
|---|---|
| Format et transport du manifeste de run, messages de contrôle de début et de fin | conception du simulateur et de l'Edge (D55) |
| Délai de tolérance, traitement des messages arrivés trop tard, mémoire de déduplication | conception de l'Edge (D39) |
| Mécanisme qui garantit qu'un run à `speed ≠ 1.0` n'atteint pas Kafka (barrière sur `simulation.speed`) | conception de l'Edge et du déploiement (D45, D70) |
| Envoi, ou non, des données synthétiques vers Kafka | conception de l'Edge (P21, question 2) |
| Marqueur de provenance « scénario » pour les données modifiées par le Scenario Engine | jalon ultérieur, version mineure du contrat (D88, P30) |
| Noms des topics Kafka | D33 |

---

## Annexe A. Correspondance avec le contrat V1

| V1 (`1.0.0`) | 2.0.0 | Nature |
|---|---|---|
| `schema_version = "1.0.0"` | `schema_version = "2.0.0"` | modifié |
| `message_type`, `message_id`, `run_id`, `device_id`, `patient_id`, `sequence`, `sent_time`, `vitals` | identiques (types, motifs, formule de `message_id`) | inchangé |
| `event_time = replay_start + sample_index s` | `event_time = replay_start + simulation.tick s` | règle généralisée (identique en passage unique) |
| `source {dataset, file, line, time_s, sample_index}` | `source {kind: "replay", dataset, file, line, time_s, sample_index}` | `kind` ajouté |
| — | `source {kind: "synthetic", generator, generator_version}` | variante nouvelle |
| `replay {speed}` | `simulation {tick, speed}` | renommé ; `tick` ajouté |
| `smart-hospital/v1/devices/{device_id}/vitals` | `smart-hospital/v2/devices/{device_id}/vitals` | segment de version |

**Projection V2 → V1** (`tests/support.project_v1`, D95) : un message Replay 2.0.0 d'un passage unique se convertit en son équivalent V1, octet pour octet. On pose `schema_version = "1.0.0"`, on retire `source.kind`, on remplace `simulation` par `replay {speed}` et on reprend le topic en `v1`. La sortie du simulateur projetée ainsi reproduit exactement les empreintes de référence du commit `bb769f8` (`tests/reference/replay_v1_fingerprints.json`). La projection est un outil de test, jamais un format de production. Elle n'existe pas pour un message Synthetic ni pour un message de boucle (`tick ≠ sample_index`).
