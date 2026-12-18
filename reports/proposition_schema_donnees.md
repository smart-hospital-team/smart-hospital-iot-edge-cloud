# Proposition de schéma de données : messages du simulateur et référentiels

**Projet** : Plateforme intelligente de surveillance des patients
**Périmètre** : acquisition IoT et Edge Computing
**Date** : 2026-12-16 (proposition initiale) ; **mis à jour le 2026-12-17** (statut et avertissements uniquement)
**Statut** : **document historique**. Les propositions ont été tranchées dans [`docs/DECISION_LOG.md`](../docs/DECISION_LOG.md), qui fait foi
**Document lié** : [audit_sources.md](audit_sources.md)

> ⚠️ **Avertissement (2026-12-17).** Ce document est conservé **tel qu'il a été rédigé le 2026-12-16**, pour l'historique. Plusieurs de ses propositions ne sont **plus valables** :
> - **La section 2** (message canonique, dictionnaire, JSON Schema, transport) est **remplacée** par [`docs/contrat_json_v1.md`](../docs/contrat_json_v1.md) et [`schemas/vital_signs_v1.schema.json`](../schemas/vital_signs_v1.schema.json) (D41 à D58, audit [`audit_contrat_json_v1.md`](audit_contrat_json_v1.md)).
> - **Les sections 3 et 6** (référentiel patients préparé, `data/prepared/`) ne sont **pas retenues** à ce stade (journal, F1 et F2).
> - **La section 5.3** (dates `valid_from` et `valid_to` dans les affectations) n'est **pas retenue** (journal, F4). Les référentiels réellement produits sont décrits dans [`data/reference/synthetic/README.md`](../data/reference/synthetic/README.md).
> - **La section 7** (décisions D-S1 à D-S9) est tranchée dans le journal. **D-S4** (rejeu en boucle) est **remplacée** par D35 (un seul passage) et D44 (`replay.loop` supprimé).

---

## 1. Principes

1. **Les sources sont immuables.** `data/raw/` n'est jamais modifié. Tout produit dérivé est écrit ailleurs et reste traçable jusqu'à la ligne source.
2. **Rien n'est inventé.** Une mesure absente reste `null`, `90+` reste censuré et `?` devient explicitement « inconnu ».
3. **Chaque champ a une provenance déclarée**, selon quatre classes :

| Classe | Définition | Exemples |
|---|---|---|
| **ORIGINAL** | valeur copiée telle quelle depuis la source, éventuellement retypée sans perte | `hr_bpm`, `patient_id`, `time_s`, `age_raw` |
| **DÉRIVÉ** | calculé de façon déterministe et réversible à partir de l'original | `sample_index`, `age_censored`, `gender` |
| **SYNTHÉTIQUE** | absent des sources, fabriqué pour la simulation | `event_time`, `device_id`, `room_id`, affectations |
| **TECHNIQUE** | métadonnée de transport ou d'exécution | `message_id`, `sent_time`, `sequence`, `run_id` |

4. **Séparation des responsabilités.** Le simulateur rejoue fidèlement un appareil : il ne corrige rien et n'interprète rien. Les indicateurs de qualité et les alertes sont produits par l'Edge, dans un schéma distinct qui sera défini plus tard.
5. **Pas de données démographiques sur le bus IoT.** Age et Gender restent dans le référentiel patients et seront joints en aval.

---

## 2. Message canonique de télémétrie (Simulateur → MQTT)

> ⛔ **SECTION REMPLACÉE le 2026-12-17 par [`docs/contrat_json_v1.md`](../docs/contrat_json_v1.md).** Le contenu ci-dessous n'est conservé que pour l'historique et **ne doit pas servir à l'implémentation**. Principaux écarts :
> - `replay.loop` est supprimé ;
> - `run_id` passe à la racine, en UUID v4 ;
> - `message_id` devient un UUID v5 déterministe ;
> - `event_time = replay_start + sample_index s` ;
> - les mesures n'ont plus de bornes ;
> - des expressions régulières sont ajoutées ;
> - `$id` devient absolu ;
> - `schema_version` est fixé à `1.0.0`.

**Granularité retenue** : **un message par patient et par seconde**, contenant les 4 paramètres. C'est la structure même de `Numerics.csv`. Le débit total est de 53 msg/s, d'environ 500 octets chacun, soit environ 26 Ko/s.

### 2.1 Exemple : mesure complète (Patient_23, premier échantillon, `time_s = -1`)

```json
{
  "schema_version": "1.0.0",
  "message_type": "vital_signs",
  "message_id": "0b8f6c1e-6d1a-4f3e-9a51-2f0f5b7c9e10",
  "device_id": "MON-023",
  "patient_id": "Patient_23",
  "event_time": "2026-12-16T10:00:00.000Z",
  "sent_time": "2026-12-16T10:00:00.004Z",
  "sequence": 0,
  "vitals": {
    "hr_bpm": 63,
    "pulse_bpm": 63,
    "resp_rpm": 18,
    "spo2_pct": 97
  },
  "source": {
    "dataset": "BIDMC",
    "file": "Numerics.csv",
    "line": 10584,
    "time_s": -1,
    "sample_index": 0
  },
  "replay": {
    "run_id": "run-20261216-100000",
    "loop": 0,
    "speed": 1.0
  }
}
```

### 2.2 Exemple : mesure partielle (Patient_19, PULSE et SpO2 absents dans la source)

```json
{
  "schema_version": "1.0.0",
  "message_type": "vital_signs",
  "message_id": "5d2b7a44-91c3-4d0e-8f6b-0c7e3a1b2d55",
  "device_id": "MON-019",
  "patient_id": "Patient_19",
  "event_time": "2026-12-16T10:00:00.000Z",
  "sent_time": "2026-12-16T10:00:00.003Z",
  "sequence": 0,
  "vitals": {
    "hr_bpm": 74,
    "pulse_bpm": null,
    "resp_rpm": 15,
    "spo2_pct": null
  },
  "source": { "dataset": "BIDMC", "file": "Numerics.csv", "line": 8660, "time_s": 0, "sample_index": 0 },
  "replay": { "run_id": "run-20261216-100000", "loop": 0, "speed": 1.0 }
}
```

> Les 4 clés de `vitals` sont **toujours présentes** : `null` signifie « absent dans la source ». L'Edge distingue ainsi une mesure manquante d'un champ oublié. Les vitaux et numéros de ligne des deux exemples sont les vrais (lignes 10584 et 8660 : `Patient_19,0,74,,15.0,`). Les identifiants, horodatages et `device_id` sont synthétiques et illustratifs.

### 2.3 Dictionnaire des champs

| Champ | Type JSON | Obl. | Provenance | Description / règle |
|---|---|---|---|---|
| `schema_version` | string (semver) | oui | TECHNIQUE | version du contrat, `1.0.0` |
| `message_type` | string (enum) | oui | TECHNIQUE | `vital_signs` (d'autres types possibles plus tard, par exemple `device_status`) |
| `message_id` | string (UUID v4) | oui | TECHNIQUE | identifiant unique, sert à la déduplication côté Edge et Kafka |
| `device_id` | string | oui | **SYNTHÉTIQUE** | moniteur émetteur, issu du référentiel `devices` (§ 5) |
| `patient_id` | string | oui | **ORIGINAL** | `Patient_id` de la source, **non renommé et non recodé** |
| `event_time` | string (ISO 8601 UTC, ms) | oui | **SYNTHÉTIQUE** | `replay_start + (loop × 481 + sample_index) × 1 s / speed` (voir D-S4) |
| `sent_time` | string (ISO 8601 UTC, ms) | oui | TECHNIQUE | heure réelle de publication MQTT |
| `sequence` | integer ≥ 0 | oui | TECHNIQUE | compteur monotone par `device_id` sur tout le run, pour détecter pertes et désordre |
| `vitals.hr_bpm` | integer \| null | oui | **ORIGINAL** | `HR`, fréquence cardiaque (bpm) |
| `vitals.pulse_bpm` | integer \| null | oui | **ORIGINAL** | `PULSE`, pouls de l'oxymètre (bpm) |
| `vitals.resp_rpm` | integer \| null | oui | **ORIGINAL** | `RESP`, fréquence respiratoire (cycles/min) |
| `vitals.spo2_pct` | integer \| null | oui | **ORIGINAL** | `SpO2`, saturation (%) |
| `source.dataset` | string | oui | TECHNIQUE | `BIDMC` |
| `source.file` | string | oui | TECHNIQUE | `Numerics.csv` |
| `source.line` | integer | oui | DÉRIVÉ | n° de ligne physique dans le fichier (en-tête = 1) |
| `source.time_s` | integer | oui | **ORIGINAL** | `Time[s]` brut, **y compris −1** pour Patient_23 |
| `source.sample_index` | integer 0..480 | oui | DÉRIVÉ | rang de l'échantillon dans l'enregistrement du patient |
| `replay.run_id` | string | oui | TECHNIQUE | identifiant d'exécution du simulateur |
| `replay.loop` | integer ≥ 0 | oui | TECHNIQUE | numéro de boucle de rejeu, 0 pour la première passe |
| `replay.speed` | number > 0 | oui | TECHNIQUE | facteur d'accélération, 1.0 = temps réel |

**Choix de nommage.** Les unités sont portées par le nom du champ (`_bpm`, `_rpm`, `_pct`). Le message est ainsi auto-descriptif sans bloc `units` répété.

**Pourquoi garder `patient_id` dans le message ?** Un moniteur de chevet réel est « admis » sur un patient et transmet son identifiant. C'est la seule clé d'origine des données. L'inclure évite toute correspondance artificielle device → patient côté Edge. Le référentiel `assignments` sert seulement à l'enrichissement (chambre) et au contrôle de cohérence.

### 2.4 JSON Schema (draft 2020-12)

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "smart-hospital/vital_signs/1.0.0",
  "title": "VitalSignsMessage",
  "type": "object",
  "additionalProperties": false,
  "required": ["schema_version", "message_type", "message_id", "device_id", "patient_id",
               "event_time", "sent_time", "sequence", "vitals", "source", "replay"],
  "properties": {
    "schema_version": { "type": "string", "pattern": "^1\\.\\d+\\.\\d+$" },
    "message_type":   { "const": "vital_signs" },
    "message_id":     { "type": "string", "format": "uuid" },
    "device_id":      { "type": "string", "pattern": "^MON-\\d{3}$" },
    "patient_id":     { "type": "string", "pattern": "^Patient_\\d+$" },
    "event_time":     { "type": "string", "format": "date-time" },
    "sent_time":      { "type": "string", "format": "date-time" },
    "sequence":       { "type": "integer", "minimum": 0 },
    "vitals": {
      "type": "object",
      "additionalProperties": false,
      "required": ["hr_bpm", "pulse_bpm", "resp_rpm", "spo2_pct"],
      "properties": {
        "hr_bpm":    { "type": ["integer", "null"], "minimum": 0 },
        "pulse_bpm": { "type": ["integer", "null"], "minimum": 0 },
        "resp_rpm":  { "type": ["integer", "null"], "minimum": 0 },
        "spo2_pct":  { "type": ["integer", "null"], "minimum": 0, "maximum": 100 }
      }
    },
    "source": {
      "type": "object",
      "additionalProperties": false,
      "required": ["dataset", "file", "line", "time_s", "sample_index"],
      "properties": {
        "dataset":      { "const": "BIDMC" },
        "file":         { "const": "Numerics.csv" },
        "line":         { "type": "integer", "minimum": 2 },
        "time_s":       { "type": "integer" },
        "sample_index": { "type": "integer", "minimum": 0, "maximum": 480 }
      }
    },
    "replay": {
      "type": "object",
      "additionalProperties": false,
      "required": ["run_id", "loop", "speed"],
      "properties": {
        "run_id": { "type": "string", "minLength": 1 },
        "loop":   { "type": "integer", "minimum": 0 },
        "speed":  { "type": "number", "exclusiveMinimum": 0 }
      }
    }
  }
}
```

Les bornes du schéma sont **structurelles** : un entier non négatif, une SpO2 au plus égale à 100. Elles **ne filtrent pas** les valeurs cliniquement anormales. RESP = 0 est un message valide, et c'est à l'Edge de le qualifier. `time_s` n'a pas de minimum, pour accepter −1.

### 2.5 Transport (indicatif, à confirmer à la phase d'implémentation)

| Élément | Proposition | Raison |
|---|---|---|
| Topic MQTT | `smart-hospital/v1/devices/{device_id}/vitals` | un appareil publie sur son propre topic, sans dépendre de sa localisation |
| QoS MQTT | 1 (au moins une fois) | la perte est inacceptable ; les doublons sont gérés via `message_id` |
| Retain | `false` | une mesure n'est pas un état |
| Encodage | JSON UTF-8, une mesure par message | lisible et validable avec le schéma ci-dessus |
| Topic Kafka (sortie Edge) | par exemple `vitals.raw` / `vitals.validated` | à définir avec l'Edge |
| Clé Kafka | `patient_id` | garantit l'ordre par patient dans une partition |

---

## 3. Référentiel patients (préparé à partir de `patients.csv`)

Fichier proposé : `data/prepared/patients.csv` (ou Parquet), écrit **à côté** de la source et jamais par-dessus.

| Champ | Type | Provenance | Règle |
|---|---|---|---|
| `patient_id` | string | ORIGINAL | `Patient_id` inchangé |
| `age_raw` | string | ORIGINAL | texte brut : `"88"`, `"90+"`, `"NaN"` |
| `age_years` | integer \| null | DÉRIVÉ | entier si numérique, sinon `null` (`90+` et `NaN`) |
| `age_censored` | boolean | DÉRIVÉ | `true` si `90+` |
| `age_min_years` | integer \| null | DÉRIVÉ | 90 si `90+`, `age_years` sinon, `null` si inconnu |
| `gender_raw` | string | ORIGINAL | `F`, `M`, `?` |
| `gender` | enum `F`/`M`/`UNKNOWN` | DÉRIVÉ | `?` → `UNKNOWN` |

Cas concrets : Patient_28 → `age_raw="90+"`, `age_years=null`, `age_censored=true`, `age_min_years=90`. Patient_18 → `age_raw="NaN"`, `age_years=null`, `age_censored=false`, `age_min_years=null`, `gender_raw="?"`, `gender="UNKNOWN"`.

---

## 4. Modélisation des appareils : ce que disent les données

- Les 4 paramètres sont échantillonnés **ensemble**, à 1 Hz, sur une même ligne. Cela correspond à un **moniteur multiparamétrique de chevet**.
- PULSE et SpO2 sont **manquants exactement ensemble** (128/128 lignes). Ils proviennent donc d'un même capteur, l'oxymètre de pouls. HR (ECG) et RESP ont des absences indépendantes.

**Recommandation** : **1 moniteur = 1 `device_id` = 1 patient** (option A). Une décomposition en 3 capteurs (ECG, oxymètre, respiration), l'option B, serait plus « IoT » mais ajouterait une structure qui n'existe pas dans la source. On peut la garder pour plus tard, via un champ `channels` dans le référentiel `devices`.

---

## 5. Données métier complémentaires (toutes **SYNTHÉTIQUES**)

> **Aucune source ne contient de chambre, d'appareil ni d'affectation.** Tout ce qui suit est **fabriqué** pour les besoins de la simulation. Chaque ligne porte `is_synthetic = true`. Les fichiers sont rangés dans un répertoire distinct, `data/reference/synthetic/`, et sont générés par une **règle déterministe, documentée et versionnée**, jamais au hasard ni à la main.

### 5.1 `rooms.csv`

| Champ | Type | Exemple | Remarque |
|---|---|---|---|
| `room_id` | string | `ROOM-A101` | identifiant stable |
| `unit_code` | string | `ICU-A` | unité de soins |
| `unit_name` | string | `Soins intensifs A` | libellé |
| `floor` | integer | 1 | |
| `bed_capacity` | integer | 1 | chambre individuelle par défaut |
| `is_synthetic` | boolean | `true` | toujours vrai |

Proposition par défaut : 2 unités de soins intensifs, en chambres individuelles. `ICU-A` contient ROOM-A101 à A127 (27 chambres), `ICU-B` contient ROOM-B201 à B226 (26 chambres), soit 53 chambres pour 53 patients. La chambre individuelle évite d'introduire une table `beds` ; elle pourra être ajoutée si des chambres multiples sont souhaitées.

### 5.2 `devices.csv`

| Champ | Type | Exemple | Remarque |
|---|---|---|---|
| `device_id` | string | `MON-001` | `MON-` + 3 chiffres |
| `device_type` | enum | `BEDSIDE_MONITOR` | |
| `model` | string | `SIM-MONITOR-1` | **modèle générique fictif**, pas de marque réelle |
| `channels` | string (liste) | `hr,pulse,resp,spo2` | paramètres émis |
| `sampling_hz` | number | 1 | constaté dans la source |
| `status` | enum | `ACTIVE` | `ACTIVE` / `INACTIVE` / `MAINTENANCE` |
| `is_synthetic` | boolean | `true` | |

### 5.3 `assignments.csv`

| Champ | Type | Exemple | Remarque |
|---|---|---|---|
| `assignment_id` | string | `ASG-001` | |
| `patient_id` | string | `Patient_1` | ORIGINAL (clé de la source) |
| `device_id` | string | `MON-001` | → `devices` |
| `room_id` | string | `ROOM-A101` | → `rooms` |
| `valid_from` | timestamp UTC | début du run | SYNTHÉTIQUE |
| `valid_to` | timestamp UTC \| null | `null` | `null` tant que l'affectation est active |
| `assignment_rule` | string | `sequential_v1` | règle qui a produit la ligne |
| `is_synthetic` | boolean | `true` | |

**Règle proposée `sequential_v1`.** Les patients sont triés par numéro (1 → 53). Le patient *n* reçoit `MON-nnn`, puis la *n*-ième chambre dans l'ordre (A101…A127, B201…B226).

- La règle repose **uniquement sur l'ordre de l'identifiant**. Elle n'utilise ni l'âge, ni le sexe, ni l'état clinique, afin de ne **suggérer aucune relation qui n'existe pas**.
- Elle est **reproductible** : la même entrée donne toujours la même sortie.
- Contraintes vérifiées à la génération : un patient a un seul device actif ; un device a un seul patient actif ; une chambre individuelle a au plus un patient ; les 53 patients sont couverts.

Cas qui en découlent : Patient_23 → MON-023 → ROOM-A123 ; Patient_53 → MON-053 → ROOM-B226.

### 5.4 Ce qui n'est **pas** proposé, volontairement

- **Pas de nom, de date de naissance, d'IPP ni d'adresse** fictifs pour les patients : inutiles et sources de confusion.
- **Pas de seuils d'alerte** dans ces référentiels. Ils relèvent de la configuration de l'Edge (phase suivante) et devront être validés cliniquement.
- **Pas de rattachement à `Signals.parquet`** (hors périmètre).

---

## 6. Organisation proposée des données

```
data/
├── raw/bidmc/                  # ORIGINAL : immuable (Numerics.csv, patients.csv)
├── prepared/                   # DÉRIVÉ : à créer après validation
│   ├── numerics_prepared.*     # T1 à T5 de l'audit, + source_line, sample_index
│   └── patients.*              # § 3
└── reference/synthetic/        # SYNTHÉTIQUE : à créer après validation
    ├── rooms.csv
    ├── devices.csv
    ├── assignments.csv
    └── README.md               # règle de génération, version, date, mention « synthétique »
```

---

## 7. Décisions à valider

| ID | Question | Proposition |
|---|---|---|
| **D-S1** | Granularité des messages | 1 message par patient et par seconde, avec les 4 vitaux |
| **D-S2** | Mesure absente | clé présente avec `null`, et message émis quand même |
| **D-S3** | `patient_id` dans le message | oui, valeur d'origine non recodée |
| **D-S4** | Rejeu après 481 échantillons | **boucle** : `replay.loop` est incrémenté, `sequence` et `event_time` continuent. L'Edge doit savoir qu'une rupture de continuité physiologique existe à chaque frontière de boucle. Alternative : un seul passage de 8 min |
| **D-S5** | Démarrage des patients | les 53 démarrent simultanément à `replay_start`. Alternative : décalages déterministes pour étaler les flux |
| **D-S6** | Modèle d'appareil | option A : 1 moniteur multiparamétrique par patient |
| **D-S7** | Référentiels synthétiques | `rooms` (2 unités ICU, 53 chambres individuelles), `devices` (53 moniteurs), `assignments` (règle `sequential_v1`), tous marqués `is_synthetic = true` |
| **D-S8** | Topic MQTT et clé Kafka | `smart-hospital/v1/devices/{device_id}/vitals`, QoS 1 ; clé Kafka `patient_id` |
| **D-S9** | Démographie | hors messages IoT, dans le référentiel patients seulement (§ 3) |

S'y ajoutent les décisions D1 à D9 de [audit_sources.md](audit_sources.md#10-décisions-à-valider-avant-toute-création-de-données-préparées).
