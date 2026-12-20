# Contrat JSON V1 : messages IoT de signes vitaux

> **Contrat archivé (2026-12-20, D89).** Le simulateur n'émet plus ce contrat V1 (`1.0.0`) : il produit le contrat **2.0.0** ([`contrat_json_v2.md`](contrat_json_v2.md), [`schemas/vital_signs_v2.schema.json`](../schemas/vital_signs_v2.schema.json)). Ce document et son schéma sont conservés sans autre modification, comme référence historique et comme base des empreintes de non-régression (D83, D95). Les mentions « contrat de référence » ou « fait foi » ci-dessous ne valent que pour la version 1.0.0.

| | |
|---|---|
| **Version du contrat** | `1.0.0` |
| **Statut** | **validé** le 2026-12-17 (décisions D41 à D58 de [DECISION_LOG.md](DECISION_LOG.md)) |
| **Date** | 2026-12-17 |
| **Périmètre** | messages publiés par le simulateur IoT (mode Replay) sur Mosquitto, et consommés par l'Edge |
| **Schéma de référence** | [`schemas/vital_signs_v1.schema.json`](../schemas/vital_signs_v1.schema.json) (JSON Schema Draft 2020-12) |
| **Remplace** | la section 2 de [`reports/proposition_schema_donnees.md`](../reports/proposition_schema_donnees.md) |
| **Audit associé** | [`reports/audit_contrat_json_v1.md`](../reports/audit_contrat_json_v1.md) |

Le fichier `schemas/vital_signs_v1.schema.json` **fait foi**. La copie du schéma reproduite en section 10 lui est identique, ce que vérifie un test automatisé.

---

## 1. Principes

1. **Fidélité à la source.** Les mesures sont transmises telles qu'elles figurent dans `Numerics.csv`. Le simulateur ne fait ni correction, ni imputation, ni suppression, ni filtrage (D07, D10 à D13).
2. **Un message par patient et par seconde** contient les 4 mesures (D28). Une mesure absente vaut `null` et le message est émis quand même (D10).
3. **Provenance déclarée.** Chaque champ appartient à l'une des classes ORIGINAL, DÉRIVÉ, SYNTHÉTIQUE ou TECHNIQUE (D23).
4. **Pas de données démographiques** dans les messages : ni âge, ni sexe (D15).
5. **Le schéma vérifie la structure, pas la clinique.** Il ne fixe aucune borne physiologique. RESP = 0, une discordance HR/PULSE ou `time_s = -1` sont des messages valides. Qualifier ces valeurs est le rôle de l'Edge (D39, D50).
6. **Déterminisme.** Pour un même run, `message_id`, `sequence` et `event_time` sont entièrement reproductibles. Seul `sent_time` dépend de l'horloge réelle.

## 2. Transport

| Élément | Règle | Décision |
|---|---|---|
| Topic MQTT | `smart-hospital/v1/devices/{device_id}/vitals` | D30 |
| QoS / retain | QoS 1, `retain = false` | D31 |
| Charge utile | un objet JSON par message MQTT, encodé en UTF-8 sans BOM | n/a |
| Cohérence | le segment `{device_id}` du topic est égal au champ `device_id` du message | D30 |
| Clé Kafka (en aval de l'Edge) | `patient_id` | D32 |

---

## 3. Dictionnaire des champs

12 champs à la racine, tous obligatoires. Aucune autre clé n'est admise (`additionalProperties: false`), ni à la racine ni dans les sous-objets.

| Champ | Type JSON | Provenance | Définition et règle | Décision |
|---|---|---|---|---|
| `schema_version` | string, valeur fixe `"1.0.0"` | TECHNIQUE | version du contrat utilisée pour produire le message | D53 |
| `message_type` | string, valeur fixe `"vital_signs"` | TECHNIQUE | type du message | D57 |
| `message_id` | string, UUID v5 | TECHNIQUE | identifiant déterministe du message logique (§ 4.2) | D42 |
| `run_id` | string, UUID v4 | TECHNIQUE | identifiant unique d'une exécution du simulateur (§ 4.1) | D43 |
| `device_id` | string `MON-nnn` | SYNTHÉTIQUE | moniteur émetteur, issu de `data/reference/synthetic/devices.csv` | D19, D21 |
| `patient_id` | string `Patient_n` | ORIGINAL | `Patient_id` de `Numerics.csv`, sans modification | D41 |
| `sequence` | integer ≥ 0 | TECHNIQUE | rang du message pour cet appareil dans ce run (§ 6) | D48, D49 |
| `event_time` | string, horodatage UTC (§ 5.1) | SYNTHÉTIQUE | instant **simulé** de la mesure | D46 |
| `sent_time` | string, horodatage UTC (§ 5.1) | TECHNIQUE | instant **réel** de la sérialisation avant le premier envoi | D47 |
| `vitals` | object | ORIGINAL | les 4 mesures (§ 7) | D50 |
| `vitals.hr_bpm` | integer \| null | ORIGINAL | `HR`, fréquence cardiaque (bpm) | D08, D50 |
| `vitals.pulse_bpm` | integer \| null | ORIGINAL | `PULSE`, pouls (bpm) | D08, D50 |
| `vitals.resp_rpm` | integer \| null | ORIGINAL | `RESP`, fréquence respiratoire (/min) | D08, D50 |
| `vitals.spo2_pct` | integer \| null | ORIGINAL | `SpO2`, saturation (%) | D08, D50 |
| `source` | object | n/a | traçabilité vers la ligne source (§ 8) | D23 |
| `source.dataset` | string, valeur fixe `"BIDMC"` | TECHNIQUE | jeu de données d'origine | D57 |
| `source.file` | string, valeur fixe `"Numerics.csv"` | TECHNIQUE | fichier d'origine | D57 |
| `source.line` | integer ≥ 2 | DÉRIVÉ | numéro de ligne physique dans le fichier (l'en-tête est la ligne 1) | D51 |
| `source.time_s` | integer, sans borne | ORIGINAL | `Time[s]` brut, **y compris −1** | D13 |
| `source.sample_index` | integer ≥ 0 | DÉRIVÉ | rang de l'échantillon dans l'enregistrement du patient (de 0 à 480 pour BIDMC) | D14 |
| `replay` | object | n/a | paramètres du rejeu | D44, D45 |
| `replay.speed` | number > 0 | TECHNIQUE | facteur de vitesse ; 1.0 = temps réel | D45 |

Champs **supprimés** par rapport à la proposition du 2026-12-16 : `replay.loop` (D44). Champs **déplacés** : `replay.run_id` devient `run_id` (D43).

---

## 4. Identifiants

### 4.1 `run_id`

- Il s'agit d'un **UUID v4** généré **une seule fois** au démarrage d'une exécution. Il est partagé par tous les messages des 53 appareils de ce run.
- Il est écrit en forme canonique : minuscules et tirets, par exemple `3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d`.
- Il délimite la portée de `sequence` et de `message_id`. Un nouveau rejeu du même dataset reçoit **un nouveau `run_id`**.

### 4.2 `message_id`

```
message_id = UUIDv5( NAMESPACE_MESSAGE_ID , "{run_id}:{device_id}:{sequence}" )
```

| Élément | Valeur |
|---|---|
| `NAMESPACE_MESSAGE_ID` | **`ec3d2514-05b8-5d48-a09c-852cf02c9cf1`** (constante fixe) |
| Origine de la constante | `uuid5(NAMESPACE_URL, "urn:smart-hospital:message-id")`, où `NAMESPACE_URL` = `6ba7b811-9dad-11d1-80b4-00c04fd430c8` (RFC 4122) |
| Nom haché | chaîne UTF-8 `"{run_id}:{device_id}:{sequence}"` : `run_id` en forme canonique minuscule, `device_id` tel quel, `sequence` en décimal sans zéros de tête |
| Forme | UUID canonique en minuscules |

**La constante ne doit jamais être régénérée.** En changer reviendrait à changer tous les identifiants et constituerait une évolution incompatible du contrat (§ 14).

Conséquences :
- Un même message logique (même run, même appareil, même séquence) a **toujours** le même `message_id`. C'est vrai même si l'application reconstruit le message.
- Deux runs différents ne produisent **jamais** le même `message_id`, puisque les `run_id` sont différents.

Vecteurs de test (avec `run_id = 3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d`) :

| `device_id` | `sequence` | `message_id` attendu |
|---|---|---|
| MON-023 | 0 | `86e55fe4-073c-5543-a424-66080b0c1c06` |
| MON-023 | 1 | `505dc73a-2a70-5c5d-8f5f-a84a895afbff` |
| MON-019 | 0 | `01972203-cd6e-5ab1-98ab-a9c4cc736da1` |
| MON-013 | 63 | `a76cc708-8588-524f-b876-4e1238fcc701` |
| MON-001 | 480 | `67d8f557-fd7b-5341-93f6-a99110d4a204` |

### 4.3 `device_id` et `patient_id`

- `patient_id` est la valeur `Patient_id` d'origine, sans recodage (D41).
- `device_id` est le moniteur affecté à ce patient selon `assignments.csv` (règle `sequential_v1`, D21).
- Le schéma ne peut pas vérifier la cohérence entre `device_id` et `patient_id` : c'est une règle de l'Edge (§ 11.3).

---

## 5. Temps

### 5.1 Format commun

Tous les horodatages suivent **RFC 3339 en UTC, avec le suffixe `Z` et exactement 3 décimales** : `YYYY-MM-DDThh:mm:ss.sssZ`. Un décalage horaire comme `+00:00`, l'absence de millisecondes ou une autre précision sont **refusés** par le motif du schéma (D52).

### 5.2 Les trois notions de temps

| Champ | Nature | Horloge | Calcul |
|---|---|---|---|
| `source.time_s` | seconde relative dans l'enregistrement BIDMC | aucune (valeur de la source) | copie de `Time[s]` |
| `event_time` | instant **simulé** de la mesure | horloge simulée du run | `replay_start + sample_index × 1 s` |
| `sent_time` | instant **réel** d'émission | horloge système du simulateur | lue à la sérialisation |

### 5.3 `event_time` (D46)

```
event_time = replay_start + sample_index secondes
```

- `replay_start` est **un seul instant UTC**, à la milliseconde, pris **une fois** au démarrage du run et commun aux 53 appareils (D36).
- Le calcul **ne dépend ni de `time_s` ni de `speed`** :
  - Ne pas dépendre de `time_s` aligne Patient_23 sur les autres patients : son échantillon `time_s = -1` a `sample_index = 0`, donc `event_time = replay_start`.
  - Ne pas dépendre de `speed` garde un intervalle **toujours égal à 1 s** entre deux mesures, conformément à la fréquence réelle de 1 Hz (D09).
- `event_time` n'est **jamais** lu sur l'horloge au moment de l'envoi. Il ne subit donc pas les variations de cadence, et il est reproductible.
- `replay_start` peut se retrouver à partir de n'importe quel message : `event_time − sample_index s`. Il figure aussi dans le manifeste de run (§ 13).

### 5.4 `sent_time` (D47)

- C'est l'heure système UTC lue **au moment de la sérialisation du message, juste avant le premier envoi**.
- Lors d'une retransmission QoS 1, le contenu n'est pas reconstruit : `sent_time` **reste identique** et désigne donc toujours la première tentative.
- L'Edge peut calculer un retard en soustrayant `sent_time` de son heure de réception. Ce calcul suppose des horloges synchronisées, par NTP ou en exécutant les deux sur la même machine.

### 5.5 Vitesse de rejeu (D45)

- `replay.speed = 1.0` est la **vitesse normale** : `event_time` et `sent_time` restent alors proches.
- Une vitesse différente de 1.0 est réservée à des **tests isolés**. Comme l'intervalle de 1 s entre deux `event_time` est conservé, `event_time` prend de l'avance sur l'heure réelle. Exemple : à ×10, après 48 s réelles, il est environ 432 s dans le futur.
- **Ces flux ne doivent jamais être envoyés vers Kafka.**

---

## 6. Séquencement (D48, D49)

- `sequence` est tenu **pour chaque couple (`run_id`, `device_id`)**. Il **commence à 0** et **augmente de 1** pour chaque message produit. Il n'est jamais remis à zéro au cours d'un run, et le simulateur ne saute jamais un numéro volontairement.
- Si un message produit n'est pas reçu, son numéro **manque** dans la séquence. Ce trou permet à l'Edge de détecter la perte.
- **Invariant V1 : `sequence == source.sample_index`.** Il découle d'un seul passage (D35), d'un démarrage simultané (D36) et d'un message par échantillon (D28). Il est vrai pour V1 seulement. Dans un futur mode Synthetic, `sequence` existera encore mais `sample_index` n'existera plus.
- En V1, chaque appareil émet donc les séquences 0 à 480, soit 481 messages, et le run en émet 25 493 au total.

---

## 7. Mesures (`vitals`) (D50)

- Les **4 clés sont toujours présentes**, dans cet ordre recommandé : `hr_bpm`, `pulse_bpm`, `resp_rpm`, `spo2_pct`.
- Une cellule vide dans la source donne `null`. **Jamais 0**, et jamais de valeur imputée.
- Une valeur présente est transmise comme **l'entier d'origine**, sans correction.
- Elle est sérialisée **comme un entier JSON** (`94`, et non `94.0`). En effet, la source écrit parfois `94.0` à cause de son format d'export ; toutes les valeurs y sont pourtant entières (audit, § 2.1).
- Le schéma n'a **aucune borne numérique**. RESP = 0 (Patient_13), un PULSE de 37 (Patient_39) ou une SpO2 de 83 (Patient_32) sont des valeurs valides.
- Volumes attendus de `null` sur un run complet, d'après l'audit : HR 4, PULSE 128, RESP 153, SpO2 128.

## 8. Traçabilité (`source`)

- `source.line` désigne la ligne physique dans `Numerics.csv`, l'en-tête étant la ligne 1. Pour le fichier audité, `line = 2 + (n − 1) × 481 + sample_index`, où *n* est le numéro du patient. Cette relation a été vérifiée sur les 25 493 lignes.
- `source.line` n'a de sens que pour **la version exacte** du fichier, identifiée par son SHA-256 dans le manifeste de run (§ 13). En effet, `data/raw/` n'est pas versionné dans git.
- La clé logique stable d'une mesure source est le couple (`patient_id`, `source.time_s`), unique sur les 25 493 lignes.
- `source.time_s` est copié **strictement** : c'est un entier, −1 compris, jamais décalé.

---

## 9. Exemples

Valeurs communes aux exemples : `run_id = 3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d` et `replay_start = 2026-12-17T10:00:00.000Z`. Ces deux valeurs sont **illustratives**. Les mesures, `source.*` et `message_id` sont **exacts** : ils sont calculés à partir de la source et de la règle du § 4.2. Les `sent_time` sont illustratifs.

### 9.1 Message complet : Patient_23, `time_s = -1` (ligne 10584 : `Patient_23,-1,63,63,18,97`)

```json
{
  "schema_version": "1.0.0",
  "message_type": "vital_signs",
  "message_id": "86e55fe4-073c-5543-a424-66080b0c1c06",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-023",
  "patient_id": "Patient_23",
  "sequence": 0,
  "event_time": "2026-12-17T10:00:00.000Z",
  "sent_time": "2026-12-17T10:00:00.004Z",
  "vitals": { "hr_bpm": 63, "pulse_bpm": 63, "resp_rpm": 18, "spo2_pct": 97 },
  "source": { "dataset": "BIDMC", "file": "Numerics.csv", "line": 10584, "time_s": -1, "sample_index": 0 },
  "replay": { "speed": 1.0 }
}
```

### 9.2 Message partiel : Patient_19, PULSE et SpO2 absents (ligne 8660 : `Patient_19,0,74,,15.0,`)

```json
{
  "schema_version": "1.0.0",
  "message_type": "vital_signs",
  "message_id": "01972203-cd6e-5ab1-98ab-a9c4cc736da1",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-019",
  "patient_id": "Patient_19",
  "sequence": 0,
  "event_time": "2026-12-17T10:00:00.000Z",
  "sent_time": "2026-12-17T10:00:00.003Z",
  "vitals": { "hr_bpm": 74, "pulse_bpm": null, "resp_rpm": 15, "spo2_pct": null },
  "source": { "dataset": "BIDMC", "file": "Numerics.csv", "line": 8660, "time_s": 0, "sample_index": 0 },
  "replay": { "speed": 1.0 }
}
```

### 9.3 Anomalie conservée : Patient_13, RESP = 0 (ligne 5837 : `Patient_13,63,66,66,0.0,100`)

```json
{
  "schema_version": "1.0.0",
  "message_type": "vital_signs",
  "message_id": "a76cc708-8588-524f-b876-4e1238fcc701",
  "run_id": "3f2b8c1a-6d4e-4b7a-9c2d-1e5f7a9b0c3d",
  "device_id": "MON-013",
  "patient_id": "Patient_13",
  "sequence": 63,
  "event_time": "2026-12-17T10:01:03.000Z",
  "sent_time": "2026-12-17T10:01:03.002Z",
  "vitals": { "hr_bpm": 66, "pulse_bpm": 66, "resp_rpm": 0, "spo2_pct": 100 },
  "source": { "dataset": "BIDMC", "file": "Numerics.csv", "line": 5837, "time_s": 63, "sample_index": 63 },
  "replay": { "speed": 1.0 }
}
```

---

## 10. JSON Schema (Draft 2020-12)

Ceci est une copie de [`schemas/vital_signs_v1.schema.json`](../schemas/vital_signs_v1.schema.json), qui fait foi.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "urn:smart-hospital:schema:vital-signs:1.0.0",
  "title": "VitalSignsMessage",
  "description": "Contrat JSON V1 des messages IoT de signes vitaux (Simulateur -> MQTT -> Edge). Voir docs/contrat_json_v1.md.",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "schema_version", "message_type", "message_id", "run_id", "device_id", "patient_id",
    "sequence", "event_time", "sent_time", "vitals", "source", "replay"
  ],
  "properties": {
    "schema_version": { "const": "1.0.0" },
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
      "type": "object",
      "additionalProperties": false,
      "required": ["dataset", "file", "line", "time_s", "sample_index"],
      "properties": {
        "dataset": { "const": "BIDMC" },
        "file": { "const": "Numerics.csv" },
        "line": { "type": "integer", "minimum": 2 },
        "time_s": { "type": "integer" },
        "sample_index": { "type": "integer", "minimum": 0 }
      }
    },
    "replay": {
      "type": "object",
      "additionalProperties": false,
      "required": ["speed"],
      "properties": {
        "speed": { "type": "number", "exclusiveMinimum": 0 }
      }
    }
  }
}
```

---

## 11. Règles de validation

### 11.1 Ce que vérifie le schéma

- La présence des 12 champs racine, des 4 clés de `vitals`, des 5 clés de `source` et de `replay.speed`. Toute clé supplémentaire est refusée.
- Les types et les valeurs fixes : `schema_version = "1.0.0"`, `message_type = "vital_signs"`, `source.dataset = "BIDMC"`, `source.file = "Numerics.csv"`.
- Les **motifs** (D52) :
  - UUID v5 en minuscules pour `message_id` ;
  - UUID v4 en minuscules pour `run_id` ;
  - `MON-nnn` pour `device_id` ;
  - `Patient_n` pour `patient_id`, sans zéro de tête ;
  - horodatage UTC à la milliseconde pour `event_time` et `sent_time`.
- Les bornes **structurelles** uniquement : `sequence ≥ 0`, `source.line ≥ 2`, `source.sample_index ≥ 0`, `replay.speed > 0`.

### 11.2 Ce qu'il faut savoir sur le Draft 2020-12

- **`format` est une simple annotation par défaut.** Un validateur standard ne vérifie pas `uuid` ni `date-time` sans configuration explicite. C'est pourquoi chaque `format` est accompagné d'un `pattern`, qui lui est toujours vérifié (D52).
- **`integer` accepte un nombre dont la partie décimale est nulle.** Le schéma accepte donc `94.0`. La règle du § 7, qui impose d'émettre `94`, relève des tests du simulateur.
- Les motifs utilisent `[0-9]` et non `\d`, pour éviter qu'un moteur d'expressions régulières Unicode n'accepte des chiffres non ASCII.

### 11.3 Ce que le schéma ne peut pas vérifier

| Règle | Responsable |
|---|---|
| `message_id` est égal à `UUIDv5(NS, "{run_id}:{device_id}:{sequence}")` | tests du simulateur ; contrôle optionnel par l'Edge |
| `event_time` est égal à `replay_start + sample_index s` | tests du simulateur |
| `sequence == source.sample_index` (V1) | tests du simulateur |
| aucune valeur `null` changée en 0 ; mesures identiques à la source | tests du simulateur (comparaison avec `Numerics.csv`) |
| entier sérialisé sans `.0` | tests du simulateur |
| `device_id` du message identique à celui du topic | Edge |
| `device_id` et `patient_id` cohérents avec `assignments.csv` | Edge |
| trous, retards, désordre, doublons | Edge (§ 12) |

---

## 12. Doublons, absences et limites de détection

### 12.1 Responsabilités (D56)

- **Kafka ne déduplique pas les messages à partir de `message_id`.** L'idempotence du producteur Kafka ne protège que contre ses propres réessais. **La déduplication des messages IoT revient à l'Edge.**
- La clé de déduplication est `message_id`, ce qui revient au même que le triplet (`run_id`, `device_id`, `sequence`). La déduplication se fait **à l'intérieur d'un run**, et **jamais** sur la clé source (`patient_id`, `time_s`) : deux runs différents rejouent légitimement les mêmes mesures.
- `message_id` est conservé en aval, ce qui permet un contrôle d'unicité dans Databricks si besoin.

### 12.2 Cas traités

| Cas | Comment le contrat le rend identifiable |
|---|---|
| Retransmission QoS 1 | même `message_id` et même triplet : l'Edge ignore le doublon |
| Second rejeu du dataset | nouveau `run_id`, donc nouveaux `message_id`, et `sequence` qui repart à 0. L'Edge tient un état distinct pour chaque run |
| Valeur absente | message présent, clé présente avec `null` (différent de 0) |
| Message entier absent | trou dans `sequence` pour (`run_id`, `device_id`) ; absence déclarée après un **délai de tolérance** |
| Message en retard | `sequence` inférieure à la prochaine attendue et jamais vue ; retard mesuré à partir de `sent_time` |
| Message hors ordre | l'ordre se reconstitue avec `sequence` (et `event_time`) |

Le **délai de tolérance** avant de déclarer un message manquant, le **traitement d'un message arrivé après avoir été déclaré manquant** et la **durée de mémoire de déduplication** sont des **paramètres de l'Edge, non fixés** par ce contrat (D39).

### 12.3 Limites de détection

- **Perte du premier message** : détectable, puisque `sequence` commence à 0.
- **Perte des derniers messages d'un appareil, ou arrêt du simulateur en cours de run** : **pas détectable à partir des seuls messages de mesure**. L'Edge doit connaître le nombre de messages attendu, que fournit le manifeste de run (§ 13).
- Un trou n'est connu qu'à l'arrivée d'un message de séquence supérieure. Sans message suivant, l'absence ne peut être établie que par le manifeste et un délai.

---

## 13. Manifeste de run (D54, D55)

Un manifeste minimal accompagne chaque exécution. Il doit être **accessible à l'Edge**. Son format et son **mécanisme de transmission** n'ont **pas encore été conçus**. Une piste envisagée est d'utiliser des messages de contrôle MQTT de début et de fin de run.

Contenu minimal exigé :

| Information | Exemple (V1) | Utilité |
|---|---|---|
| `run_id` | UUID v4 | rattache le manifeste aux messages |
| SHA-256 de la source | `0f68a409…c0fd968` (`Numerics.csv`) | identifie la version exacte du fichier rejoué ; donne son sens à `source.line` |
| `replay_start` | `2026-12-17T10:00:00.000Z` | origine de `event_time` |
| Nombre de messages attendus | 481 par appareil, 25 493 au total | permet de détecter la perte des derniers messages |
| Version du simulateur | à définir | reproductibilité |
| `speed` | 1.0 | interprétation de l'écart entre `event_time` et `sent_time` ; identification des runs de test |

Ce sont des informations exigées et non des noms de champs. Le schéma du manifeste sera défini avec son mécanisme de transmission.

---

## 14. Politique de versionnement (D53)

- Ce schéma accepte **uniquement** `schema_version = "1.0.0"`.
- `additionalProperties: false` est appliqué à tous les niveaux. **Toute modification**, y compris l'ajout d'un champ facultatif, crée donc une nouvelle version du contrat, avec son propre fichier de schéma et son propre `$id` (`urn:smart-hospital:schema:vital-signs:<version>`). Elle doit être documentée et consignée dans le journal des décisions **avant** d'être produite.
- Une évolution **incompatible** fait passer à une version majeure (`2.0.0`). Exemples : supprimer ou renommer un champ, changer un type, changer `NAMESPACE_MESSAGE_ID`, changer la règle de `event_time`.
- L'Edge valide chaque message avec le schéma qui correspond à sa `schema_version`.
- Évolution déjà identifiée : les modes Synthetic et Hybrid (D37, D38) ne sont pas compatibles avec un bloc `source` obligatoire fixé à `BIDMC`. Ils exigeront une nouvelle version du contrat.

## 15. Points ouverts (hors contrat V1)

| Point | Où il sera traité |
|---|---|
| Format et transport du manifeste de run, messages de contrôle de début et de fin | conception du simulateur et de l'Edge (D55) |
| Délai de tolérance, traitement des messages arrivés trop tard, mémoire de déduplication | conception de l'Edge (D39) |
| Mécanisme qui garantit qu'un run à `speed ≠ 1.0` n'atteint pas Kafka | conception de l'Edge et du déploiement (D45) |
| Validateur JSON Schema à utiliser dans le simulateur et l'Edge | implémentation (aucune bibliothèque installée à ce jour) |
| Noms des topics Kafka | D33 |
