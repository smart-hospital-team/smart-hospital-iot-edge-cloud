# Journal des décisions

**Projet** : Plateforme intelligente de surveillance des patients
**Dernière mise à jour** : 2026-12-16 (Jalon 1 : référentiel métier synthétique)

Ce journal centralise les décisions architecturales et techniques. Il **fait foi** en cas d'écart avec les rapports d'analyse (`reports/`), qui restent des documents de proposition datés (voir la section F).

## Légende

| Statut | Signification |
|---|---|
| **validée** | décision actée par le porteur du projet ; s'applique aux développements |
| **proposée** | orientation retenue, mais contenu non arrêté ou conditionnel ; ne doit pas être traitée comme définitive |
| **à vérifier** | dépend d'une information externe qui n'est pas encore confirmée |

| Source | Signification |
|---|---|
| **Mission** | cadrage initial du projet (2026-12-16) |
| **Audit** | `reports/audit_sources.md`, `reports/proposition_schema_donnees.md` (2026-12-16) |
| **J1** | brief du Jalon 1 (2026-12-16) |

La colonne « Réf. rapports » renvoie aux identifiants des rapports (D1 à D9 et T1 à T9 de l'audit, D-S1 à D-S9 de la proposition de schéma). **Ces identifiants sont différents de la numérotation D01 à D40 ci-dessous.**

---

## A. Sources de données

| ID | Description | Statut | Justification | Date | Source | Réf. rapports |
|---|---|---|---|---|---|---|
| D01 | `Numerics.csv` est la source des mesures physiologiques | validée | seule source tabulaire de HR, PULSE, RESP et SpO2 dans le périmètre | 2026-12-16 | Mission, J1 | audit § 0 |
| D02 | `Signals.parquet` est exclu du périmètre | validée | les signaux haute fréquence sont hors du périmètre IoT et Edge actuel ; le fichier n'a jamais été ouvert | 2026-12-16 | Mission, J1 | audit en-tête |
| D03 | `patients.csv` est le référentiel patient | validée | jointure 1:1 exacte avec `Numerics.csv` (53/53) | 2026-12-16 | Mission, J1 | audit § 3 |
| D04 | Les sources originales (`data/raw/`) sont immuables | validée | traçabilité ; contrôle par empreintes SHA-256 (audit § 1), automatisé dans `tests/` | 2026-12-16 | Mission, J1 | audit § 9 |
| D05 | Le simulateur lit `Numerics.csv` directement, sans fichier `numerics_prepared` | validée | la source est propre et régulière ; un dataset intermédiaire dupliquerait la donnée sans valeur ajoutée | 2026-12-16 | J1 | **remplace** audit T1 à T5 et schéma § 6 (voir F1) |
| D06 | Les adaptations techniques (typage, renommage pour le JSON, `null`, `sample_index`) sont faites **uniquement en mémoire, dans le simulateur** | validée | conséquence de D05 ; aucune donnée transformée n'est persistée | 2026-12-16 | J1 | audit T1 à T4 |
| D07 | Aucune correction ni imputation des mesures | validée | ne pas inventer de données ; l'interprétation revient à l'Edge | 2026-12-16 | Mission, J1 | audit T3, T9, D2, D3 |

## B. Données physiologiques

| ID | Description | Statut | Justification | Date | Source | Réf. rapports |
|---|---|---|---|---|---|---|
| D08 | Conserver les 4 paramètres HR, PULSE, RESP et SpO2 | validée | ce sont les seules colonnes vitales de la source, toutes exploitables | 2026-12-16 | Mission, J1 | audit § 2, § 7 |
| D09 | Fréquence d'acquisition de 1 Hz | validée | constat : 25 440 pas sur 25 440 valent exactement 1 s | 2026-12-16 | Audit, J1 | audit § 4 |
| D10 | Une mesure absente est transmise comme `null`, et le message est émis quand même | validée | préserve le rythme de 1 Hz et permet à l'Edge de détecter un décrochage de capteur | 2026-12-16 | Audit, J1 | audit D2 ; schéma D-S2 |
| D11 | RESP = 0 est conservé tel quel | validée | 220 lignes chez Patient_13 ; artefact probable, mais seule l'Edge qualifie | 2026-12-16 | Audit, J1 | audit D3, § 7.3 |
| D12 | Les discordances HR/PULSE sont conservées | validée | 158 lignes, surtout Patient_39 et Patient_41 ; elles servent de signal de test à l'Edge | 2026-12-16 | Audit, J1 | audit D3, § 7.2 |
| D13 | `time_s = -1` (Patient_23) est conservé | validée | le décalage d'une seconde est cohérent et réécrire la valeur altérerait l'original | 2026-12-16 | Audit, J1 | audit D1 |
| D14 | `sample_index` (de 0 à 480, rang dans le patient) fixe l'ordre des échantillons | validée | ordre homogène pour les 53 patients, Patient_23 compris | 2026-12-16 | Audit, J1 | audit D1, T4 |

## C. Référentiel et données synthétiques

| ID | Description | Statut | Justification | Date | Source | Réf. rapports |
|---|---|---|---|---|---|---|
| D15 | L'âge et le sexe ne figurent pas dans les messages IoT ; ils restent dans le référentiel patient | validée | minimise les données personnelles sur le bus IoT ; jointure en aval | 2026-12-16 | Audit, J1 | audit D7 ; schéma D-S9 |
| D16 | `90+` est préservé, sans âge exact inventé | validée | valeur censurée par la dé-identification ; l'imputer serait inventer | 2026-12-16 | Mission, Audit | audit D4, § 8.1 |
| D17 | Le sexe inconnu (`?`) est représenté par `UNKNOWN` dans le référentiel préparé, **si** cette normalisation est faite plus tard | **proposée** | conditionnelle : aucun référentiel patient préparé n'est créé à ce stade (voir F2) | 2026-12-16 | Audit, J1 | audit D5 ; schéma § 3 |
| D18 | 53 chambres individuelles : ICU-A (ROOM-A101 à A127, 27 chambres) et ICU-B (ROOM-B201 à B226, 26 chambres) | validée | 1 patient par chambre ; générées dans `data/reference/synthetic/rooms.csv` | 2026-12-16 | J1 | schéma D-S7, § 5.1 |
| D19 | 53 moniteurs multiparamétriques MON-001 à MON-053 (`BEDSIDE_MONITOR`, `SIM-MONITOR-1`) | validée | `Numerics.csv` = 4 paramètres sur une ligne ; PULSE et SpO2 viennent d'un même oxymètre | 2026-12-16 | J1 | schéma D-S6, § 4, § 5.2 |
| D20 | 53 affectations, une seule active par patient | validée | couverture complète, cardinalités 1:1 testées | 2026-12-16 | J1 | schéma § 5.3 |
| D21 | Règle d'affectation `sequential_v1` : tri numérique des `Patient_id`, puis attribution du rang *n* → MON-nnn → *n*-ième chambre | validée | déterministe et reproductible ; n'utilise ni l'âge, ni le sexe, ni les mesures | 2026-12-16 | J1 | schéma § 5.3 |
| D22 | Les mesures synthétiques ne seront introduites qu'après validation du mode Replay | validée (séquencement) | le contenu de ces mesures n'est pas encore défini | 2026-12-16 | J1 | n/a (nouveau) |
| D23 | La provenance des données BIDMC et celle des données synthétiques sont distinctes | validée | répertoires séparés (`raw/` et `reference/synthetic/`), `is_synthetic = true`, classes ORIGINAL / DÉRIVÉ / SYNTHÉTIQUE / TECHNIQUE | 2026-12-16 | Mission, J1 | schéma § 1 |

## D. Architecture et communication

| ID | Description | Statut | Justification | Date | Source | Réf. rapports |
|---|---|---|---|---|---|---|
| D24 | Chaîne cible : Simulateur → Mosquitto → Edge → Kafka → Databricks | validée | architecture cible du projet | 2026-12-16 | Mission, J1 | n/a |
| D25 | Mosquitto est placé avant l'Edge | validée | protocole IoT léger entre les appareils et la passerelle | 2026-12-16 | Mission, J1 | n/a |
| D26 | L'Edge est un service Python indépendant | validée | découplage du simulateur ; règles déployables séparément | 2026-12-16 | Mission, J1 | n/a |
| D27 | Kafka est placé après l'Edge | validée | Kafka reçoit des flux déjà qualifiés par l'Edge | 2026-12-16 | Mission, J1 | n/a |
| D28 | Un message par patient et par seconde, avec les 4 paramètres | validée | reflète la structure de `Numerics.csv` ; 53 msg/s | 2026-12-16 | Audit, J1 | schéma D-S1 |
| D29 | Champs techniques : `message_id`, `sequence`, `run_id`, horodatages techniques (`event_time` synthétique, `sent_time`) | validée | déduplication, détection des pertes et du désordre, traçabilité d'exécution | 2026-12-16 | Audit, J1 | schéma § 2.3 |
| D30 | Topic MQTT `smart-hospital/v1/devices/{device_id}/vitals` | validée | un appareil publie sur son propre topic, sans dépendre de sa localisation | 2026-12-16 | Audit, J1 | schéma D-S8, § 2.5 |
| D31 | QoS 1 et `retain = false` | validée | pas de perte ; les doublons sont gérés par `message_id` ; une mesure n'est pas un état | 2026-12-16 | Audit, J1 | schéma D-S8 |
| D32 | Clé Kafka : `patient_id` | validée | ordre garanti par patient au sein d'une partition | 2026-12-16 | Audit, J1 | schéma D-S8 |
| D33 | Noms définitifs des topics Kafka choisis plus tard | **proposée** | le report est acté ; `vitals.raw` et `vitals.validated` ne sont que des candidats | 2026-12-16 | Audit, J1 | schéma § 2.5 |

## E. Simulation et développement

| ID | Description | Statut | Justification | Date | Source | Réf. rapports |
|---|---|---|---|---|---|---|
| D34 | Le développement commence par le mode Replay (rejeu de `Numerics.csv`) | validée | valider la chaîne sur des données réelles avant toute donnée synthétique | 2026-12-16 | J1 | n/a |
| D35 | Le premier rejeu se fait en **un seul passage, sans boucle** (481 échantillons, environ 8 min) | validée | simplicité ; évite la rupture de continuité physiologique en fin de boucle | 2026-12-16 | J1 | **diffère** de la recommandation schéma D-S4 (voir F3) |
| D36 | Les 53 patients démarrent simultanément | validée | scénario de charge simple et lisible | 2026-12-16 | Audit, J1 | schéma D-S5 |
| D37 | Le mode Synthetic vient après validation du mode Replay | validée (séquencement) | le mode lui-même n'est pas encore spécifié | 2026-12-16 | J1 | n/a |
| D38 | Le mode Hybrid vient après validation des deux modes indépendants | validée (séquencement) | le mode lui-même n'est pas encore spécifié | 2026-12-16 | J1 | n/a |
| D39 | Les règles de l'Edge (qualité, seuils, alertes) seront définies plus tard | **proposée** | le report est acté ; aucune règle ni aucun seuil n'est arrêté, et une validation clinique sera nécessaire | 2026-12-16 | Audit, J1 | audit § 7.5 ; schéma § 5.4 |
| D40 | La provenance (BIDMC PPG and Respiration Dataset, PhysioNet / MIMIC-II) et la licence restent à confirmer | **à vérifier** | origine déduite de la structure des fichiers, non documentée dans le projet | 2026-12-16 | Audit | audit D8, § 1 |

---

## F. Écarts entre les rapports et les décisions retenues

Les rapports du 2026-12-16 ne sont pas réécrits : ils conservent l'état de la réflexion à leur date. Les décisions ci-dessus **prévalent**.

| # | Rapport | Ce qu'il proposait | Décision retenue |
|---|---|---|---|
| F1 | audit § 9 (T1 à T5), schéma § 6 | créer `data/prepared/numerics_prepared.*` | **aucun dataset préparé** : lecture directe et adaptations en mémoire (D05, D06) |
| F2 | audit T6 et T7, schéma § 3 et § 6 | créer `data/prepared/patients.*` (champs `age_raw`, `age_years`, `gender`…) | **non créé** à ce stade ; D16 et D17 encadrent une éventuelle normalisation future |
| F3 | schéma D-S4, § 2.3 (`event_time`, `replay.loop`) | rejeu **en boucle**, avec `replay.loop` incrémenté | **un seul passage** (D35). Le champ `replay.loop` vaudrait toujours 0 : il faudra décider de le garder pour plus tard ou de le retirer du schéma |
| F4 | schéma § 5.3 | `assignments.csv` avec `valid_from` et `valid_to` | **pas de dates** dans le référentiel ; les horodatages d'exécution reviennent au simulateur |
| F5 | schéma § 2.4 (JSON Schema) | bloc `source` obligatoire avec `dataset = "BIDMC"` | incompatible tel quel avec les futurs modes Synthetic et Hybrid (D37, D38) : le schéma devra évoluer avant ces modes |
| F6 | audit, brief J1 | fichier cité `signals.parquet`, racine `smart-patient-monitoring/` | fichier réel : **`Signals.parquet`** (S majuscule) ; racine réelle : **`smart-hospital/`** |
