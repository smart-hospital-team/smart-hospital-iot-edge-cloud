# Audit des sources : BIDMC `Numerics.csv` et `patients.csv`

**Projet** : Plateforme intelligente de surveillance des patients
**Périmètre** : acquisition IoT et Edge Computing (Simulateur → Mosquitto → Edge → Kafka)
**Date de l'audit** : 2026-12-16
**Statut** : constats établis ; les décisions de la section 10 sont **tranchées** dans [`docs/DECISION_LOG.md`](../docs/DECISION_LOG.md) (mise à jour du statut : 2026-12-17)

> ℹ️ **Mise à jour (2026-12-17).** Les constats de cet audit restent valables. Les décisions D1 à D9 de la section 10 sont reprises dans le journal (D10 à D21, D40), La décision D6 (profils démographiques identiques, aucune fusion) y est reprise sous **D59**, validée le 2026-12-17. La préparation proposée en section 9 (T1 à T5 : `data/prepared/`) n'est **pas retenue** : le simulateur lit directement `Numerics.csv` (D05, D06). Le format des messages est fixé par [`docs/contrat_json_v1.md`](../docs/contrat_json_v1.md).

> Cet audit est en **lecture seule**. Aucun fichier source n'a été modifié, déplacé ou supprimé, et aucune donnée préparée n'a été créée.
> `Signals.parquet` est présent dans `data/raw/bidmc/` mais **hors périmètre** : il n'a pas été ouvert.

---

## 0. Synthèse

| Point | Constat |
|---|---|
| Volumétrie | `Numerics.csv` : 25 493 lignes × 6 colonnes. `patients.csv` : 53 lignes × 3 colonnes |
| Patients | 53 identifiants distincts, **correspondance parfaite 53/53** entre les deux fichiers |
| Mesures par patient | **481 pour chaque patient** (8 min à 1 Hz) |
| Fréquence | **1 Hz strict** : 25 440 pas de temps sur 25 440 valent exactement 1 s |
| Doublons | Aucun, ni ligne complète, ni couple (`Patient_id`, `Time[s]`) |
| Valeurs manquantes | 413 cellules vides (1,6 ‰), réparties sur 285 lignes et **8 patients**. `Patient_id` et `Time[s]` sont toujours renseignés |
| Anomalie temporelle | **1 seule** : Patient_23 commence à `Time[s] = -1` (de −1 à 479 au lieu de 0 à 480) |
| Anomalie de valeur majeure | Patient_13 : RESP = 0 sur 220 s et vide sur 146 s. Seules 115/481 valeurs (24 %) sont > 0 |
| Discordances HR/PULSE | 158 lignes avec \|HR − PULSE\| > 20 bpm, surtout Patient_41 et Patient_39 (artefacts probables de PULSE) |
| Age | 49 âges numériques (19 à 88), **3 × `90+`**, **1 × `NaN`** (Patient_18) |
| Gender | F = 32, M = 20, **`?` = 1** (Patient_18, le même patient que l'âge manquant) |
| Horodatage absolu | **Inexistant** : `Time[s]` est relatif au début de chaque enregistrement |

Les sources sont **propres et très régulières**. Les quelques anomalies sont circonscrites et identifiées individuellement. Aucune ne bloque la suite, mais chacune demande une décision explicite.

---

## 1. Identification des fichiers

| Fichier | Taille | Encodage / fin de ligne | Séparateur | SHA-256 |
|---|---|---|---|---|
| `data/raw/bidmc/Numerics.csv` | 704 428 o | ASCII, LF, sans BOM | `,` sans guillemets | `0f68a409b9ed01ab9f606a8382d631f7737be9fecfd4366f6f2df40b9c0fd968` |
| `data/raw/bidmc/patients.csv` | 865 o | ASCII, LF, sans BOM | `,` sans guillemets | `ed7cbc0f1776970551243d69220629ec1bcd5cf528210e78d5bd8596d003de03` |

Les empreintes servent de référence d'intégrité : toute préparation future devra les vérifier avant de lire les sources.

**Contexte, à confirmer** : la structure (53 enregistrements de 8 min, HR/PULSE/RESP/SpO2 à 1 Hz, âges plafonnés à `90+`) correspond au jeu public *BIDMC PPG and Respiration Dataset* (PhysioNet, extrait de MIMIC-II). Cette origine n'est pas documentée dans le dossier et doit être confirmée, avec sa licence.

---

## 2. Structure et types

### 2.1 `Numerics.csv`

| Colonne | Type brut observé | Type pandas par défaut | Type cible recommandé | Unité (présumée) |
|---|---|---|---|---|
| `Patient_id` | texte `Patient_<n>` | `str` | `string` | n/a |
| `Time[s]` | entier | `int64` | entier signé | seconde relative |
| `HR` | entier, parfois `xx.0`, parfois vide | `float64` | entier nullable | bpm (fréquence cardiaque, ECG) |
| `PULSE` | idem | `float64` | entier nullable | bpm (pouls, oxymètre/PPG) |
| `RESP` | idem | `float64` | entier nullable | cycles/min |
| `SpO2` | idem | `float64` | entier nullable | % |

- Toutes les lignes ont exactement 6 champs. Il n'y a ni ligne vide ni valeur non numérique.
- **Toutes les valeurs vitales renseignées sont entières.** Aucune n'a de partie décimale non nulle.
- **Format `xx.0` : artefact d'export.** Le suffixe `.0` apparaît **exactement** chez les patients dont la colonne contient au moins une valeur vide : HR pour Patient_27 ; PULSE/SpO2 pour Patient_1, 5, 19, 25, 44 ; RESP pour Patient_13, 15, 19. L'export a manifestement été fait patient par patient et a converti la colonne en flottant à cause des NaN. Ce format ne porte **aucune information** ; pandas lit ces colonnes en `float64` pour la même raison.

Premières et dernières lignes :

```
Patient_id,Time[s],HR,PULSE,RESP,SpO2
Patient_1,0,94,93.0,25,97.0
Patient_1,1,94,93.0,25,97.0
Patient_1,2,94,93.0,25,97.0
...
Patient_53,478,97,95,19,100
Patient_53,479,99,95,19,100
Patient_53,480,94,95,19,100
```

### 2.2 `patients.csv`

| Colonne | Type brut | Type pandas par défaut | Remarque |
|---|---|---|---|
| `Patient_id` | texte | `str` | unique, 53 valeurs |
| `Age` | texte | `str` | mélange d'entiers, de `90+` et de `NaN`. pandas ne peut pas le lire en numérique |
| `Gender` | texte | `str` | `F`, `M`, `?` |

```
Patient_id,Age,Gender
Patient_1,88,M
Patient_2,65,M
...
Patient_52,29,F
Patient_53,81,M
```

---

## 3. Identifiants et correspondance entre fichiers

| Contrôle | Résultat |
|---|---|
| Identifiants distincts dans `Numerics.csv` | 53 |
| Identifiants distincts dans `patients.csv` | 53 |
| Présents dans Numerics mais absents de patients | **aucun** |
| Présents dans patients mais absents de Numerics | **aucun** |
| Format `^Patient_\d+$` | conforme partout, sans espace superflu |
| Ordre dans Numerics | Patient_1 → Patient_53 en ordre numérique, **53 blocs contigus** (un bloc par patient) |
| Unicité de `Patient_id` dans patients.csv | oui |

La jointure `Patient_id` ↔ `Patient_id` est **1:1 et exacte**. Elle ne demande aucune règle de rapprochement.

**Point d'attention : profils démographiques identiques.** Plusieurs patients consécutifs partagent exactement le même couple (Age, Gender) :

| Profil | Patients |
|---|---|
| 64, F | Patient_6, 7, 8, 9 |
| 44, F | Patient_20, 21, 22, 23 |
| 77, M | Patient_24, 29, 49 |
| 88, F | Patient_38, 39 |
| 90+, F | Patient_32, 44 |
| 70, F / 73, F / 85, F | (14, 37) / (5, 41) / (19, 42) |

Les deux séries consécutives (6 à 9 et 20 à 23) laissent penser qu'**un même individu pourrait avoir plusieurs enregistrements**. Rien dans les données ne permet de le confirmer. Les séries vitales de ces patients sont toutes différentes, et aucune n'est strictement identique à une autre. **Décision proposée** : traiter chaque `Patient_id` comme une entité distincte, ne rien fusionner, et documenter l'hypothèse.

---

## 4. Volumétrie, chronologie et fréquence d'acquisition

| Contrôle | Résultat |
|---|---|
| Mesures par patient | **481 pour les 53 patients** (min = max = 481) |
| Plage de `Time[s]` | 0 → 480 pour 52 patients ; **−1 → 479 pour Patient_23** |
| Monotonie | strictement croissante chez tous les patients |
| Pas de temps | **25 440/25 440 = 1 s**, sans trou, doublon ni retour arrière |
| `Time[s]` entier | oui, partout |
| Durée par patient | 480 s (8 min) |
| Durée cumulée | 25 493 s ≈ 7,08 h de monitoring |
| Débit à rejouer en temps réel | 53 patients × 1 msg/s = **53 messages/s** au total |

### Anomalie `Time[s]` : Patient_23

```
ligne 10584 : Patient_23,-1,63,63,18,97   <- premier échantillon
ligne 10585 : Patient_23,0,63,63,19,97
...
             Patient_23,479,62,62,18,97   <- dernier échantillon
```

- C'est la seule valeur négative de `Time[s]`. L'enregistrement est simplement **décalé de −1 s**. Il compte bien 481 échantillons contigus au pas de 1 s.
- Les valeurs vitales de cette ligne sont parfaitement cohérentes avec les suivantes. Ce n'est donc pas une ligne parasite.
- Rien ne justifie de la supprimer. Les transformations possibles sont en section 9, et la décision en section 10 (D1).

### Absence d'horodatage absolu

`Time[s]` est **relatif** au début de chaque enregistrement. Les sources ne contiennent ni date, ni heure, ni fuseau horaire. **Tout horodatage absolu dans les messages sera donc synthétique** et devra être déclaré comme tel.

---

## 5. Valeurs manquantes

### 5.1 `Numerics.csv`

| Colonne | Vides | % | Patients concernés |
|---|---|---|---|
| `Patient_id` | 0 | 0 | n/a |
| `Time[s]` | 0 | 0 | n/a |
| `HR` | 4 | 0,02 % | Patient_27 (t = 207 → 210) |
| `PULSE` | 128 | 0,50 % | Patient_1 (13), 5 (6), 19 (102), 25 (1), 44 (6) |
| `RESP` | 153 | 0,60 % | Patient_13 (146), 15 (3), 19 (4) |
| `SpO2` | 128 | 0,50 % | **mêmes lignes que PULSE** |
| **Lignes avec ≥ 1 vide** | **285** | 1,1 % | 8 patients |

Observations :

- **PULSE et SpO2 sont manquants exactement ensemble**, sur les 128 lignes. C'est cohérent avec un même capteur source (l'oxymètre de pouls) qui décroche. Ce constat est utile pour la modélisation des devices (voir le document de schéma).
- Aucune ligne n'a ses 4 vitaux vides. Il manque au plus 2 valeurs par ligne.
- Les vides forment des **blocs contigus**, pas des valeurs isolées. Ils ressemblent à des décrochages de capteur :
  - Patient_19 : 8 blocs PULSE/SpO2 de 7 à 25 s (102 s au total, **21 %** de l'enregistrement) ;
  - Patient_13 : 13 blocs RESP de 4 à 26 s (146 s, 30 %) ;
  - Patient_1 : 13 s (t = 111 → 123) ; Patient_5 : 6 s ; Patient_44 : 6 s ; Patient_25 : 1 s (t = 0) ; Patient_15 : 3 s ; Patient_27 : 4 s.
- **Aucune imputation ne sera faite.** Un vide reste `null` (voir section 10, D2).

### 5.2 `patients.csv`

| Patient | Age | Gender | Observation |
|---|---|---|---|
| Patient_18 | `NaN` | `?` | Âge **et** sexe inconnus. Ses 481 mesures vitales sont complètes |
| Patient_28 | `90+` | M | âge plafonné |
| Patient_32 | `90+` | F | âge plafonné |
| Patient_44 | `90+` | F | âge plafonné |

`NaN` est une chaîne littérale dans le fichier, que pandas interprète comme manquante par défaut. `?` n'est pas reconnu comme manquant par défaut et doit être traité explicitement.

---

## 6. Doublons et intégrité

| Contrôle | Résultat |
|---|---|
| Lignes entièrement dupliquées (Numerics) | 0 |
| Doublons (`Patient_id`, `Time[s]`) | 0 |
| Lignes dupliquées (patients) | 0 |
| Doublons de `Patient_id` (patients) | 0 |
| Séries vitales strictement identiques entre deux patients | aucune |

---

## 7. Distribution des variables vitales

### 7.1 Vue globale (valeurs non vides)

| Variable | n | Moyenne | Écart-type | Min | P1 | P5 | Médiane | P95 | P99 | Max | Valeurs distinctes |
|---|---|---|---|---|---|---|---|---|---|---|---|
| HR (bpm) | 25 489 | 89,2 | 13,3 | 44 | 60 | 67 | 89 | 115 | 126 | 139 | 87 |
| PULSE (bpm) | 25 365 | 88,5 | 13,8 | 37 | 57 | 66 | 88 | 115 | 125 | 129 | 88 |
| RESP (/min) | 25 340 | 17,5 | 3,4 | **0** | 8 | 12 | 18 | 22 | 25 | 34 | 34 |
| SpO2 (%) | 25 365 | 96,7 | 3,3 | 83 | 85 | 92 | 98 | 100 | 100 | 100 | 17 |

- Aucune valeur négative. Aucun zéro dans HR, PULSE ou SpO2. SpO2 ne dépasse jamais 100.
- Tout reste dans des bornes physiologiquement possibles, **sauf RESP = 0** (220 lignes, uniquement chez Patient_13).

### 7.2 HR et PULSE

- Les deux mesures sont fortement concordantes au global : corrélation = 0,966 ; \|HR − PULSE\| médian = 1 bpm, P95 = 6, P99 = 15, max = 42.
- **158 lignes ont \|HR − PULSE\| > 20 bpm** :

| Patient | Lignes | Nature |
|---|---|---|
| Patient_41 | 81 (t = 6 → 189) | PULSE chute jusqu'à 49 alors que HR reste à 76-82. PULSE < 50 sur 29 s |
| Patient_39 | 55 (t = 0 → 57) | PULSE = 37-41 alors que HR = 80. PULSE < 50 sur 53 s. C'est la seule corrélation par patient négative (−0,35) |
| Patient_28 | 10 | HR ≈ 99-104, PULSE ≈ 76-77 |
| Patient_45 | 10 | HR = 55, PULSE = 78-83 |
| Patient_34, 48 | 1 chacun | ponctuel |

Le profil (PULSE très bas pendant que HR reste stable) évoque un **artefact de l'oxymètre** plutôt qu'une bradycardie réelle. Ce constat est **descriptif**. Aucune valeur ne doit être corrigée : la discordance HR/PULSE est précisément un signal que l'Edge devra savoir qualifier.

### 7.3 RESP

- **Patient_13** : sur 481 s, 146 vides + 220 zéros + 115 valeurs > 0, dont 12 valeurs entre 1 et 7. RESP est **quasi inexploitable** pour ce patient. Les zéros encadrent les blocs vides, ce qui suggère un capteur de respiration défaillant plutôt qu'une apnée de plusieurs minutes. Ce n'est qu'une hypothèse : la valeur 0 est conservée telle quelle.
- RESP < 8 hors Patient_13 : Patient_5 (5 s, min = 3), Patient_27 (5 s, min = 6), Patient_19 (3 s), Patient_15 (2 s, min = 7).
- RESP > 30 : Patient_14 (9 s, max = 34), Patient_33 (2 s).
- RESP est constant à 20 sur tout l'enregistrement de Patient_9.

### 7.4 SpO2

- La résolution est entière, avec peu de valeurs distinctes (17).
- SpO2 est **constant sur tout l'enregistrement** pour 9 patients (6, 8, 9, 19, 21, 31, 41, 45, 53), souvent à 100 %. C'est normal avec une résolution de 1 %.
- **Hypoxémie persistante** : Patient_32 (83-87 %, 481/481 s < 90 %) et Patient_49 (84-88 %, 481/481 s < 90 %). Patient_22 descend 2 s sous 90 %.

### 7.5 Situations cliniques remarquables (comptage indicatif, sans correction)

| Situation | Lignes | Patients |
|---|---|---|
| HR > 120 bpm (tachycardie) | 903 | Patient_25 (455 s), Patient_21 (446 s), Patient_48 (2 s) |
| HR < 50 bpm | 7 | Patient_45 (min = 44) |
| SpO2 < 90 % | 964 | Patient_32 (481), Patient_49 (481), Patient_22 (2) |
| SpO2 < 85 % | 246 | Patient_32, Patient_49 |
| RESP < 8 /min | 247 | Patient_13 (232), 5, 27, 19, 15 |
| RESP > 30 /min | 11 | Patient_14, Patient_33 |

Ces cas sont des **scénarios de test naturels** pour l'Edge. Ils couvrent à la fois des alertes durables (tachycardie, hypoxémie) et des artefacts transitoires (RESP = 0, chute de PULSE).

### 7.6 Statistiques par patient (min / médiane / max)

<details>
<summary>Tableau complet, 53 patients</summary>

| Patient | HR | PULSE | RESP | SpO2 |
|---|---|---|---|---|
| Patient_1 | 88 / 91 / 95 | 89 / 91 / 94 | 20 / 21 / 26 | 96 / 97 / 98 |
| Patient_2 | 87 / 91 / 95 | 87 / 90 / 95 | 14 / 15 / 19 | 99 / 100 / 100 |
| Patient_3 | 73 / 76 / 92 | 75 / 76 / 78 | 16 / 18 / 19 | 95 / 96 / 97 |
| Patient_4 | 83 / 93 / 98 | 83 / 94 / 96 | 15 / 17 / 19 | 92 / 93 / 94 |
| Patient_5 | 96 / 98 / 101 | 96 / 98 / 101 | 3 / 11 / 15 | 96 / 99 / 100 |
| Patient_6 | 81 / 82 / 91 | 80 / 81 / 83 | 18 / 20 / 21 | 99 / 99 / 99 |
| Patient_7 | 89 / 90 / 91 | 89 / 90 / 91 | 18 / 20 / 21 | 94 / 95 / 95 |
| Patient_8 | 98 / 100 / 103 | 98 / 100 / 102 | 20 / 21 / 23 | 93 / 93 / 93 |
| Patient_9 | 75 / 77 / 81 | 75 / 77 / 79 | 20 / 20 / 20 | 93 / 93 / 93 |
| Patient_10 | 79 / 82 / 92 | 79 / 81 / 86 | 16 / 18 / 22 | 97 / 98 / 100 |
| Patient_11 | 88 / 92 / 103 | 89 / 92 / 102 | 13 / 15 / 25 | 96 / 97 / 100 |
| Patient_12 | 89 / 92 / 99 | 88 / 92 / 99 | 17 / 19 / 21 | 92 / 96 / 99 |
| Patient_13 | 66 / 67 / 68 | 64 / 66 / 67 | **0 / 0 / 19** | 99 / 100 / 100 |
| Patient_14 | 93 / 95 / 97 | 92 / 95 / 97 | 12 / 19 / 34 | 98 / 99 / 100 |
| Patient_15 | 105 / 107 / 110 | 105 / 107 / 109 | 7 / 15 / 18 | 98 / 98 / 99 |
| Patient_16 | 102 / 110 / 113 | 108 / 110 / 111 | 18 / 19 / 21 | 96 / 99 / 100 |
| Patient_17 | 74 / 80 / 94 | 68 / 77 / 87 | 15 / 17 / 19 | 92 / 93 / 96 |
| Patient_18 | 89 / 90 / 91 | 88 / 90 / 91 | 16 / 18 / 18 | 97 / 98 / 99 |
| Patient_19 | 71 / 73 / 78 | 70 / 73 / 78 | 7 / 13 / 18 | 100 / 100 / 100 |
| Patient_20 | 86 / 88 / 90 | 85 / 87 / 89 | 14 / 15 / 17 | 99 / 100 / 100 |
| Patient_21 | 116 / 124 / 129 | 116 / 124 / 129 | 14 / 18 / 22 | 100 / 100 / 100 |
| Patient_22 | 77 / 81 / 93 | 77 / 81 / 89 | 18 / 19 / 20 | 88 / 92 / 94 |
| Patient_23 | 61 / 63 / 78 | 60 / 63 / 67 | 16 / 18 / 21 | 97 / 98 / 100 |
| Patient_24 | 85 / 97 / 110 | 79 / 95 / 105 | 21 / 23 / 24 | 98 / 98 / 99 |
| Patient_25 | 105 / 124 / 139 | 122 / 125 / 127 | 15 / 16 / 20 | 97 / 98 / 99 |
| Patient_26 | 84 / 90 / 98 | 84 / 88 / 95 | 13 / 17 / 20 | 94 / 95 / 99 |
| Patient_27 | 85 / 88 / 101 | 85 / 88 / 90 | 6 / 11 / 20 | 96 / 96 / 97 |
| Patient_28 | 74 / 82 / 108 | 69 / 80 / 102 | 16 / 18 / 21 | 98 / 100 / 100 |
| Patient_29 | 87 / 90 / 95 | 88 / 90 / 93 | 16 / 18 / 24 | 92 / 93 / 95 |
| Patient_30 | 84 / 88 / 93 | 84 / 88 / 92 | 17 / 19 / 22 | 94 / 96 / 98 |
| Patient_31 | 81 / 83 / 89 | 80 / 83 / 88 | 16 / 18 / 21 | 100 / 100 / 100 |
| Patient_32 | 80 / 81 / 83 | 79 / 80 / 81 | 23 / 25 / 26 | **83 / 85 / 87** |
| Patient_33 | 73 / 83 / 89 | 67 / 84 / 89 | 12 / 20 / 31 | 92 / 94 / 95 |
| Patient_34 | 77 / 81 / 103 | 76 / 81 / 89 | 16 / 17 / 25 | 99 / 100 / 100 |
| Patient_35 | 94 / 101 / 112 | 94 / 101 / 111 | 14 / 17 / 19 | 96 / 97 / 99 |
| Patient_36 | 69 / 73 / 76 | 67 / 73 / 76 | 17 / 18 / 20 | 98 / 98 / 99 |
| Patient_37 | 89 / 90 / 92 | 88 / 89 / 92 | 16 / 19 / 21 | 98 / 100 / 100 |
| Patient_38 | 78 / 84 / 93 | 78 / 83 / 91 | 9 / 16 / 24 | 93 / 95 / 98 |
| Patient_39 | 71 / 75 / 83 | **37** / 74 / 79 | 12 / 14 / 16 | 96 / 97 / 98 |
| Patient_40 | 109 / 110 / 112 | 108 / 110 / 115 | 13 / 16 / 24 | 95 / 97 / 100 |
| Patient_41 | 50 / 80 / 99 | 49 / 79 / 97 | 12 / 14 / 16 | 100 / 100 / 100 |
| Patient_42 | 82 / 84 / 85 | 82 / 84 / 84 | 16 / 17 / 18 | 95 / 95 / 96 |
| Patient_43 | 79 / 90 / 99 | 77 / 89 / 99 | 16 / 17 / 20 | 96 / 97 / 97 |
| Patient_44 | 87 / 90 / 92 | 86 / 89 / 92 | 16 / 17 / 18 | 96 / 97 / 100 |
| Patient_45 | **44** / 61 / 72 | 51 / 62 / 83 | 15 / 16 / 17 | 100 / 100 / 100 |
| Patient_46 | 103 / 107 / 112 | 103 / 107 / 110 | 13 / 17 / 29 | 91 / 96 / 98 |
| Patient_47 | 82 / 83 / 90 | 81 / 83 / 88 | 21 / 22 / 24 | 96 / 98 / 100 |
| Patient_48 | 96 / 101 / 124 | 94 / 101 / 118 | 16 / 18 / 24 | 96 / 98 / 100 |
| Patient_49 | 82 / 85 / 87 | 82 / 84 / 87 | 15 / 17 / 21 | **84 / 86 / 88** |
| Patient_50 | 75 / 76 / 79 | 74 / 76 / 80 | 13 / 15 / 16 | 98 / 98 / 100 |
| Patient_51 | 87 / 90 / 93 | 87 / 90 / 93 | 17 / 18 / 20 | 98 / 98 / 99 |
| Patient_52 | 113 / 115 / 117 | 113 / 116 / 117 | 18 / 18 / 20 | 91 / 93 / 96 |
| Patient_53 | 81 / 93 / 106 | 77 / 92 / 108 | 17 / 19 / 30 | 100 / 100 / 100 |

</details>

---

## 8. Données démographiques : Age et Gender

### 8.1 Age

| Catégorie | Effectif | Patients |
|---|---|---|
| Âge numérique | 49 | min = 19, médiane = 67, moyenne = 63,2, max = **88** |
| `90+` | 3 | Patient_28 (M), Patient_32 (F), Patient_44 (F) |
| `NaN` | 1 | Patient_18 |

Tranches : < 40 ans : 4 ; 40-59 : 14 ; 60-79 : 24 ; 80-89 : 7 ; 90+ : 3 ; inconnu : 1.

- Le maximum numérique (88) et la catégorie `90+` sont cohérents avec une **règle de dé-identification** de type HIPAA Safe Harbor, qui agrège les âges supérieurs à 89 ans. `90+` est une **valeur censurée** : l'âge réel est ≥ 90 mais inconnu.
- **Interdit** : remplacer `90+` par 90, 95 ou une moyenne, ce qui reviendrait à inventer une valeur. **Requis** : conserver la valeur brute et l'information de censure.
- `NaN` (Patient_18) reste inconnu et n'est pas imputé.

### 8.2 Gender

| Valeur | Effectif |
|---|---|
| `F` | 32 |
| `M` | 20 |
| `?` | 1 (Patient_18) |

- `?` signifie « non renseigné / inconnu ». Ce n'est pas une troisième catégorie de sexe. Il faut le normaliser en valeur explicite « inconnu », **sans l'imputer**.
- Patient_18 cumule âge et sexe inconnus, mais ses données vitales sont complètes et normales. **Il reste dans le périmètre.**

---

## 9. Transformations nécessaires (sans modification des originaux)

Principe : `data/raw/` est **immuable**. Toute préparation écrit dans un autre répertoire (par exemple `data/prepared/`), vérifie au préalable les empreintes SHA-256 de la section 1 et conserve la traçabilité vers la ligne source.

| # | Transformation | Portée | Justification |
|---|---|---|---|
| T1 | Renommer les colonnes en snake_case : `patient_id`, `time_s`, `hr`, `pulse`, `resp`, `spo2` | Numerics | `Time[s]` est peu pratique (crochets) en JSON, Spark et SQL |
| T2 | Typer les vitaux en **entier nullable**. Le format `xx.0` est absorbé sans perte, puisque toutes les valeurs sont entières | Numerics | supprimer l'artefact d'export |
| T3 | Vide → `null`, **sans imputation** | Numerics | contrainte « ne pas inventer » |
| T4 | Conserver `time_s` brut **et** dériver `sample_index` = rang 0..480 dans le patient | Numerics | traiter Patient_23 sans altérer l'original |
| T5 | Ajouter la traçabilité : `source_file`, `source_line` (n° de ligne physique), empreinte du fichier | Numerics | lignage jusqu'à la donnée brute |
| T6 | Age → `age_raw` (texte d'origine), `age_years` (entier ou `null`), `age_censored` (vrai pour `90+`), `age_min_years` (90 pour `90+`) | patients | représenter `90+` sans inventer |
| T7 | Gender → `gender_raw` (texte d'origine), `gender` ∈ {`F`, `M`, `UNKNOWN`} | patients | rendre `?` explicite |
| T8 | Horodatage absolu **synthétique** au moment du rejeu : `event_time = replay_start + sample_index s` | Simulateur | la source n'en contient pas |
| T9 | Aucun filtrage ni correction des valeurs extrêmes, des zéros ou des discordances. Les **indicateurs de qualité** seront calculés par l'Edge, pas injectés dans la donnée source | Edge | séparer le fait mesuré de son interprétation |

Contrôles à automatiser à chaque préparation :
- 53 patients ; 481 lignes par patient ; 25 493 lignes au total ;
- unicité de (`patient_id`, `time_s`) ;
- pas de 1 s ;
- jointure 53/53 ;
- comptes de vides identiques à la section 5 ;
- empreintes des sources inchangées.

---

## 10. Décisions à valider avant toute création de données préparées

| ID | Question | Proposition |
|---|---|---|
| **D1** | Traitement de `Time[s] = -1` (Patient_23) | Conserver `time_s = -1` tel quel et utiliser `sample_index` (0..480) pour le rejeu et le séquencement. **Pas de décalage de +1 réécrit dans la donnée** |
| **D2** | Mesure vide | Émettre le message avec `null` pour la mesure concernée, plutôt que de ne pas l'émettre. Cela conserve le rythme de 1 Hz et permet à l'Edge de détecter un décrochage de capteur |
| **D3** | RESP = 0 (Patient_13) et chutes de PULSE (Patient_39, 41) | Transmettre la valeur d'origine sans correction ; l'Edge produira les indicateurs de qualité |
| **D4** | `90+` | `age_years = null`, `age_censored = true`, `age_min_years = 90`, `age_raw = "90+"` |
| **D5** | `?` et `NaN` (Patient_18) | `gender = UNKNOWN`, `age_years = null` ; patient conservé |
| **D6** | Profils démographiques identiques (6 à 9, 20 à 23) | Patients distincts, aucune fusion, hypothèse documentée |
| **D7** | Données démographiques dans les messages IoT | **Non** : elles restent en donnée de référence et seront jointes en aval (Kafka/Databricks), pour limiter les données personnelles sur le bus IoT |
| **D8** | Origine du jeu de données | Confirmer l'origine BIDMC/PhysioNet et sa licence, puis la consigner |
| **D9** | Référentiels synthétiques (rooms, devices, assignments) | Voir `proposition_schema_donnees.md`, section 5 |

---

*Méthode : lecture brute en texte (sans inférence de types) pour les contrôles lexicaux, puis lecture pandas pour les statistiques. Outils : Python 3.12.7, pandas 3.0.5, numpy 2.5.1, déjà installés. Aucune dépendance ajoutée.*
