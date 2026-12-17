# Référentiels métier synthétiques

> ⚠️ **Toutes les données de ce répertoire sont SYNTHÉTIQUES.**
> Aucune source (BIDMC ou autre) ne contient de chambre, d'appareil ni d'affectation. Ces fichiers ont été **fabriqués** pour les besoins de la simulation IoT. Ils ne décrivent aucun hôpital, aucun équipement ni aucun séjour réels. Chaque ligne porte `is_synthetic = true`.

Le seul élément d'origine réelle est `patient_id` dans `assignments.csv`. Il reprend tels quels les identifiants `Patient_1` à `Patient_53` de `data/raw/bidmc/patients.csv`.

## Fichiers

| Fichier | Lignes | Clé | Contenu |
|---|---|---|---|
| `rooms.csv` | 53 | `room_id` | chambres individuelles réparties en 2 unités de soins intensifs |
| `devices.csv` | 53 | `device_id` | moniteurs multiparamétriques de chevet |
| `assignments.csv` | 53 | `assignment_id` | affectation patient → moniteur → chambre |

Format : CSV, séparateur `,`, UTF-8 sans BOM, fins de ligne LF, une ligne d'en-tête. Dans `devices.csv`, la valeur `channels` contient des virgules et est donc entourée de guillemets (`"hr,pulse,resp,spo2"`), conformément à la RFC 4180.

### `rooms.csv`

| Champ | Valeur |
|---|---|
| `room_id` | `ROOM-A101` à `ROOM-A127`, `ROOM-B201` à `ROOM-B226` |
| `unit_code` | `ICU-A` ou `ICU-B` |
| `unit_name` | `Soins intensifs A` ou `Soins intensifs B` |
| `floor` | 1 pour ICU-A, 2 pour ICU-B (déduit du premier chiffre du numéro de chambre) |
| `bed_capacity` | 1 (chambre individuelle) |
| `is_synthetic` | `true` |

### `devices.csv`

| Champ | Valeur |
|---|---|
| `device_id` | `MON-001` à `MON-053` |
| `device_type` | `BEDSIDE_MONITOR` |
| `model` | `SIM-MONITOR-1`, un modèle **fictif et générique** qui ne correspond à aucune marque réelle |
| `channels` | `hr,pulse,resp,spo2`, les 4 paramètres de `Numerics.csv` |
| `sampling_hz` | 1, la fréquence constatée dans `Numerics.csv` |
| `status` | `ACTIVE` |
| `is_synthetic` | `true` |

### `assignments.csv`

| Champ | Valeur |
|---|---|
| `assignment_id` | `ASG-001` à `ASG-053` |
| `patient_id` | `Patient_1` à `Patient_53` (**identifiant d'origine**) |
| `device_id` | référence vers `devices.csv` |
| `room_id` | référence vers `rooms.csv` |
| `assignment_rule` | `sequential_v1` |
| `is_synthetic` | `true` |

Toutes les affectations de ce référentiel initial sont **actives**. Le fichier ne porte **aucune date** : les horodatages liés à une exécution seront gérés par le simulateur.

## Répartition des chambres

| Unité | Libellé | Étage | Chambres | Nombre |
|---|---|---|---|---|
| ICU-A | Soins intensifs A | 1 | ROOM-A101 → ROOM-A127 | 27 |
| ICU-B | Soins intensifs B | 2 | ROOM-B201 → ROOM-B226 | 26 |
| **Total** | | | | **53** |

## Modélisation des appareils

**Un patient = un moniteur multiparamétrique = une chambre individuelle.**

Ce choix vient de la structure de `Numerics.csv`, qui contient les 4 paramètres échantillonnés ensemble à 1 Hz sur une même ligne. L'audit a aussi constaté que PULSE et SpO2 sont toujours manquants ensemble, ce qui indique un même oxymètre. Il n'a pas paru utile de décomposer le moniteur en capteurs séparés (ECG, oxymètre, respiration) : ce serait ajouter une structure absente de la source.

## Relations

```
patients.csv (ORIGINAL)          assignments.csv (SYNTHÉTIQUE)          devices.csv (SYNTHÉTIQUE)
Patient_id  ───────── 1:1 ─────▶ patient_id
                                 device_id   ───────── 1:1 ─────────▶ device_id
                                 room_id     ───────── 1:1 ──┐
                                                             └──────▶ rooms.csv (SYNTHÉTIQUE)
                                                                      room_id
```

- Un patient a exactement une affectation, donc un moniteur et une chambre.
- Un moniteur est affecté à un seul patient.
- Une chambre reçoit au plus un patient (`bed_capacity = 1`). Avec 53 chambres pour 53 patients, toutes sont occupées.

## Règle `sequential_v1`

1. Lire **uniquement** la colonne `Patient_id` de `data/raw/bidmc/patients.csv`.
2. Trier les identifiants selon leur **numéro**, c'est-à-dire en tri numérique et non alphabétique : `Patient_2` passe avant `Patient_10`.
3. Le patient de rang *n* (de 1 à 53) reçoit :
   - le moniteur `MON-nnn` ;
   - la *n*-ième chambre de la liste ordonnée `A101…A127, B201…B226` ;
   - l'affectation `ASG-nnn`.

| Patient | Moniteur | Chambre |
|---|---|---|
| Patient_1 | MON-001 | ROOM-A101 |
| Patient_2 | MON-002 | ROOM-A102 |
| … | … | … |
| Patient_27 | MON-027 | ROOM-A127 |
| Patient_28 | MON-028 | ROOM-B201 |
| … | … | … |
| Patient_53 | MON-053 | ROOM-B226 |

La règle n'utilise **ni l'âge, ni le sexe, ni aucune mesure physiologique**. Un test le vérifie : en remplaçant l'âge et le sexe et en inversant l'ordre des lignes de `patients.csv`, on obtient exactement le même `assignments.csv`. Le rattachement à ICU-A ou ICU-B ne dépend que du numéro du patient. Il ne signifie rien sur le plan clinique.

## Reproductibilité

- La génération ne fait intervenir ni aléa ni horodatage. Elle dépend uniquement de la liste des `Patient_id` et de constantes du script.
- La sortie est identique octet pour octet d'une exécution à l'autre et d'un système à l'autre, grâce aux fins de ligne LF forcées.
- Aucune dépendance externe n'est nécessaire : Python ≥ 3.9 et sa bibliothèque standard suffisent.

Régénérer, depuis la racine du projet :

```bash
python scripts/generate_synthetic_reference.py
```

Empreintes SHA-256 de la version actuelle :

| Fichier | SHA-256 |
|---|---|
| `rooms.csv` | `6ae9c9c1073a9a8514402f1871ec1fa0b3a0ff5d87ef4191b40bdeb78838ffac` |
| `devices.csv` | `b2846ba139738284d285c2e353f1655e47023a44dbd086df5542143dd9897dc4` |
| `assignments.csv` | `fb249aceea32cfd692adc8f706b0994303cb792aebd32a0dfdd029005e008bd1` |

## Contrôles effectués

Les contrôles sont automatisés dans `tests/test_synthetic_reference.py` :

```bash
python -m unittest discover -s tests -v
```

| # | Contrôle | Test |
|---|---|---|
| 1 | Exactement 53 patients couverts, ceux de `patients.csv` | `test_01` |
| 2 | Exactement 53 appareils | `test_02` |
| 3 | Exactement 53 chambres (27 en ICU-A, 26 en ICU-B) | `test_03` |
| 4 | Aucun identifiant patient dupliqué | `test_04` |
| 5 | Aucun identifiant appareil dupliqué | `test_05` |
| 6 | Aucun identifiant chambre dupliqué | `test_06` |
| 7 | Chaque patient a un appareil | `test_07` |
| 8 | Chaque patient a une chambre | `test_08` |
| 9 | Chaque appareil est associé à un seul patient | `test_09` |
| 10 | Chaque chambre a au plus un patient | `test_10` |
| 11 | Clés étrangères valides | `test_11` |
| 12 | `is_synthetic = true` sur toutes les lignes | `test_12` |
| 13 | Génération reproductible : deux générations identiques entre elles et aux fichiers versionnés | `test_13` |
| 14 | Sources originales intactes, par comparaison des empreintes SHA-256 avec l'audit, avant et après génération | `test_14` |
| + | En-têtes conformes, correspondance de rang `sequential_v1`, attributs des appareils, indépendance vis-à-vis de l'âge et du sexe | tests complémentaires |

Résultat au 2026-12-16 : **18 tests, 18 réussis**.
