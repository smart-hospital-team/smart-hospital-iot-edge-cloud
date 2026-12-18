# Journal des décisions

**Projet** : Plateforme intelligente de surveillance des patients
**Dernière mise à jour** : 2026-12-18 (J2.3 **validé** : intégration du simulateur avec Mosquitto, décisions D72 à D76 validées ; D70 validée pour ses points 1 et 2)
**Historique** : 2026-12-17, J2.2 (implémentation du simulateur, D60 à D71)
**Historique** : 2026-12-17, J2.1 (contrat JSON V1, D41 à D58 ; reprise de la décision D6 de l'audit initial sous D59)
**Historique** : 2026-12-16, Jalon 1 (référentiel métier synthétique, D01 à D40)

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
| **J2.1** | `reports/audit_contrat_json_v1.md` et sa validation (2026-12-17) ; contrat `docs/contrat_json_v1.md` |
| **J2.2** | audit J2.2 du simulateur et sa validation (2026-12-17) ; `docs/simulateur.md` |
| **J2.3** | plan d'intégration J2.3 (Mosquitto via Docker), approuvé le 2026-12-18 ; jalon validé le 2026-12-18 ; `docs/mosquitto.md` |

La colonne « Réf. rapports » renvoie aux identifiants des rapports (D1 à D9 et T1 à T9 de l'audit, D-S1 à D-S9 de la proposition de schéma). **Ces identifiants sont différents de la numérotation D01 à D76 ci-dessous.** Il en va de même pour les identifiants H1 à H10 et C1 à C11 de l'audit J2.1 (section G), et L1 à L4 de l'audit J2.3 (section J).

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
| F7 | schéma § 2 (contrat JSON, JSON Schema) | contrat proposé avec `replay.loop`, `replay.run_id`, bornes sur les mesures, `$id` relatif | **remplacé** par `docs/contrat_json_v1.md` et `schemas/vital_signs_v1.schema.json` (D41 à D58) |
| F8 | schéma § 2.3 (`message_id`) | « déduplication côté Edge **et Kafka** » | Kafka ne déduplique pas à partir de `message_id` ; la déduplication revient à l'Edge (D56) |
| F9 | schéma § 2.3 (`event_time`) | `replay_start + (loop × 481 + sample_index) × 1 s / speed` | `replay_start + sample_index × 1 s`, indépendant de `time_s` et de `speed` (D46) |

**Résolution des écarts ouverts** (2026-12-17) :
- **F3** est résolu : `replay.loop` est supprimé (D44).
- **F5** reste ouvert, mais il est encadré : le contrat V1 est limité à BIDMC, et les modes Synthetic et Hybrid exigeront une nouvelle version du contrat (D53).

---

## G. Contrat de message JSON V1 (J2.1)

Les décisions D41 à D58 correspondent aux recommandations H1 à H10 de l'audit `reports/audit_contrat_json_v1.md`, validées le 2026-12-17. La spécification complète se trouve dans `docs/contrat_json_v1.md`, et le schéma de référence dans `schemas/vital_signs_v1.schema.json`.

| ID | Description | Statut | Justification | Date | Source | Réf. audit J2.1 |
|---|---|---|---|---|---|---|
| D41 | `patient_id` est **obligatoire** dans chaque message, avec sa valeur d'origine non recodée | validée | clé d'origine de la mesure ; clé Kafka (D32) sans que l'Edge dépende de `assignments.csv` | 2026-12-17 | J2.1 | H1, C7 |
| D42 | `message_id` = **UUID v5 déterministe** de `"{run_id}:{device_id}:{sequence}"`, avec l'espace de noms fixe `ec3d2514-05b8-5d48-a09c-852cf02c9cf1` (= `uuid5(NAMESPACE_URL, "urn:smart-hospital:message-id")`), jamais régénéré | validée | un même message logique a toujours le même identifiant, même s'il est reconstruit ; deux runs n'ont jamais d'identifiant commun | 2026-12-17 | J2.1 | H2 |
| D43 | `run_id` = **UUID v4** unique par exécution, placé **à la racine** du message | validée | un format horodaté à la seconde peut produire des collisions ; `run_id` concerne tous les modes et pas seulement le Replay | 2026-12-17 | J2.1 | H3, C3 |
| D44 | `replay.loop` est **supprimé** | validée | inutile avec un seul passage (D35) ; résout F3 | 2026-12-17 | J2.1 | C1 |
| D45 | `replay.speed` est **conservé** en V1 ; 1.0 est la vitesse normale. Les tests à vitesse accélérée restent **isolés** et ne sont **jamais envoyés vers Kafka** | validée | à une vitesse supérieure à 1, `event_time` prend de l'avance sur l'heure réelle, ce qui fausserait les watermarks en aval | 2026-12-17 | J2.1 | H4 |
| D46 | `event_time = replay_start + sample_index secondes`, **indépendamment de `time_s` et de `speed`**. `replay_start` est un instant UTC unique par run, commun aux 53 appareils | validée | conserve la fréquence de 1 Hz (D09) et le démarrage simultané (D36) ; aligne Patient_23 ; la formule précédente compressait le temps | 2026-12-17 | J2.1 | C2 |
| D47 | `sent_time` est lu **lors de la sérialisation, avant le premier envoi**, et reste **identique lors d'une retransmission** | validée | le contenu QoS 1 n'est pas reconstruit ; la définition précédente était ambiguë | 2026-12-17 | J2.1 | C9 |
| D48 | `sequence` commence à **0** pour chaque appareil et chaque run, puis augmente de **1** par message, sans saut volontaire | validée | c'est la continuité qui rend les trous, le désordre et les doublons détectables | 2026-12-17 | J2.1 | § C de l'audit |
| D49 | En V1, **`sequence == source.sample_index`** | validée | conséquence de D28, D35 et D36 ; invariant à vérifier par les tests du simulateur | 2026-12-17 | J2.1 | § C de l'audit |
| D50 | Les **4 mesures sont obligatoires** dans `vitals`, chacune de type **`integer \| null`**, **sans borne clinique** dans le schéma | validée | le schéma ne doit pas rejeter une anomalie de la source ; la plausibilité est une règle de l'Edge (D39) | 2026-12-17 | J2.1 | H6, H7, C8 |
| D51 | `source.line` est **conservé** | validée | permet de retrouver exactement la ligne (relation vérifiée sur 25 493 lignes) pour un coût négligeable | 2026-12-17 | J2.1 | H8 |
| D52 | Les identifiants et horodatages sont validés par des **expressions régulières** en plus de `format` ; horodatages RFC 3339 **UTC `Z` à la milliseconde** | validée | en Draft 2020-12, `format` est une simple annotation par défaut | 2026-12-17 | J2.1 | C4 |
| D53 | Ce schéma accepte **strictement** `schema_version = "1.0.0"` (`$id` = `urn:smart-hospital:schema:vital-signs:1.0.0`, `additionalProperties: false`). Toute évolution est documentée dans une **nouvelle version** ; une évolution incompatible passe en version majeure | validée | avec `additionalProperties: false`, tout ajout est une rupture pour un validateur strict | 2026-12-17 | J2.1 | H9 |
| D54 | Un **manifeste minimal de run** est obligatoire : SHA-256 de la source, `replay_start`, nombre de messages attendus, version du simulateur, vitesse (et `run_id`) | validée | sans manifeste, la perte des derniers messages est indétectable et `source.line` ne désigne aucune version précise du fichier (`data/raw/` n'est pas versionné) | 2026-12-17 | J2.1 | H5 |
| D55 | Le manifeste doit être **accessible à l'Edge**. Son **mécanisme de transmission** (en particulier des messages de contrôle MQTT de début et de fin de run) **sera conçu plus tard** | validée (principe) | seul le besoin est acté ; le format et le transport ne sont pas définis | 2026-12-17 | J2.1 | H5 |
| D56 | **Kafka ne déduplique pas** les messages à partir de `message_id` : **la déduplication revient à l'Edge**, sur `message_id` (≡ `run_id`, `device_id`, `sequence`), à l'intérieur de chaque run et jamais sur la clé source. `message_id` est conservé en aval | validée | l'idempotence du producteur Kafka ne couvre que ses propres réessais ; corrige le rapport (F8) | 2026-12-17 | J2.1 | C6 |
| D57 | Structure V1 : 12 champs racine obligatoires (`schema_version`, `message_type` = `vital_signs`, `message_id`, `run_id`, `device_id`, `patient_id`, `sequence`, `event_time`, `sent_time`, `vitals`, `source`, `replay`) ; `source.dataset` = `BIDMC` et `source.file` = `Numerics.csv` sont fixés ; aucune borne maximale sur `sample_index` | validée | récapitule les recommandations de l'audit, § 6 et § 8 | 2026-12-17 | J2.1 | § 6, § 8 de l'audit |
| D58 | `docs/contrat_json_v1.md` et `schemas/vital_signs_v1.schema.json` sont le **contrat de référence** ; ils remplacent la section 2 de `reports/proposition_schema_donnees.md` | validée | une seule source de vérité ; un test vérifie que la copie du schéma dans le document est identique au fichier | 2026-12-17 | J2.1 | F7 |

**Paramètres non décidés** (à fixer lors de la conception de l'Edge, D39) : le délai de tolérance avant de déclarer un message manquant, le traitement d'un message arrivé après avoir été déclaré manquant, la durée de mémoire de déduplication, et le mécanisme qui empêche un run à `speed ≠ 1.0` d'atteindre Kafka.

---

## H. Décisions reprises de l'audit initial

Cette section enregistre des décisions de `reports/audit_sources.md` qui n'avaient pas encore été reportées dans le journal. La formulation reste fidèle à l'audit et n'ajoute aucune règle.

| ID | Description | Statut | Justification | Date | Source | Réf. rapports |
|---|---|---|---|---|---|---|
| D59 | Les profils démographiques identiques (en particulier Patient_6 à 9 : 64 ans, F ; Patient_20 à 23 : 44 ans, F) sont traités comme des **patients distincts** : chaque `Patient_id` est une entité distincte, **aucune fusion**, et l'**hypothèse** selon laquelle un même individu pourrait avoir plusieurs enregistrements est **documentée**, sans être confirmée | validée | rien dans les données ne permet de confirmer l'hypothèse ; les séries vitales sont toutes différentes. Validée explicitement le 2026-12-17 ; déjà appliquée de fait par D20, D21 et D41 (53 affectations, `Patient_id` non recodé). L'hypothèse pourra être vérifiée avec la documentation de la source (D40) | proposée le 2026-12-16 ; enregistrée et validée le 2026-12-17 | Audit | audit D6, § 3 |

---

## I. Implémentation du simulateur IoT (J2.2)

Les décisions D60 à D70 correspondent aux choix I1 à I9 de l'audit J2.2 et aux ajustements demandés lors de leur validation (2026-12-17). D71 découle du premier run réel. Le détail se trouve dans `docs/simulateur.md`.

| ID | Description | Statut | Justification | Date | Source | Réf. audit J2.2 |
|---|---|---|---|---|---|---|
| D60 | Le simulateur est le paquet `simulator/` (`python -m simulator`), en couches séparées : lecture (`source`, `reference`), construction (`contract`, fonctions pures), publication (`publisher`), orchestration (`replay`). Il ne lit pas `patients.csv` | validée | chaque couche peut être testée isolément ; aucune donnée démographique n'est manipulée (D15) | 2026-12-17 | J2.2 | I1 |
| D61 | Un **seul client MQTT** est partagé par les 53 appareils en V1, avec un topic par appareil (D30) | validée | simplicité ; l'interface `Publisher` permettra de passer plus tard à un client par appareil | 2026-12-17 | J2.2 | I2 |
| D62 | Le manifeste de run est **provisoirement** un fichier JSON local `runs/<run_id>.json` (exclu de git), écrit au démarrage (`running`) puis à la fin (`completed` ou `incomplete`), et doublé d'une trace dans les logs | validée | son transport vers l'Edge n'est pas encore conçu (D55) | 2026-12-17 | J2.2 | I3 |
| D63 | Dépendances : `paho-mqtt>=2.1,<3` pour l'exécution (`requirements.txt`) ; `jsonschema>=4.23,<5` pour le **développement et les tests uniquement** (`requirements-dev.txt`) ; installation dans `.venv` | validée | `paho-mqtt` est le client MQTT de référence ; `jsonschema` sert de validateur officiel dans les tests | 2026-12-17 | J2.2 | I4, I5 |
| D64 | **Pas de validation du schéma à chaque message** en production. Les tests valident les messages avec le **véritable fichier** `schemas/vital_signs_v1.schema.json` (`Draft202012Validator`), et pas seulement avec le validateur manuel | validée | le producteur est déterministe et entièrement testé ; validation officielle exigée lors de la validation de J2.2 | 2026-12-17 | J2.2 | I5 |
| D65 | Toute anomalie de **format** (en-tête, valeur non entière, `time_s` qui n'augmente pas de 1, identifiant non conforme, affectation manquante ou en trop) **arrête le simulateur avant toute publication**. Les anomalies de **valeur** (0, −1, extrêmes) sont transmises | validée | ne jamais deviner ni corriger (D07) | 2026-12-17 | J2.2 | I6 |
| D66 | Le SHA-256 de la source auditée est **vérifié par défaut**. Une dérogation n'est possible que via l'option explicite `--allow-source-mismatch`, et elle est **enregistrée dans le manifeste et les logs** | validée | traçabilité de `source.line` (D51, D54) ; aucune dérogation silencieuse | 2026-12-17 | J2.2 | I7 |
| D67 | La sortie **JSONL** est le mode par défaut et celui des premiers essais. La publication MQTT exige `--output-mode mqtt` | validée | aucune publication réseau accidentelle ; chaque ligne contient les octets exacts du message | 2026-12-17 | J2.2 | I8 |
| D68 | Sur **Ctrl+C**, le simulateur arrête la production de nouveaux messages, attend les accusés QoS 1 dans une limite de temps (`--flush-timeout`, 10 s par défaut), enregistre les statistiques et marque le run **incomplet** avec ses raisons | validée | aucun message produit à moitié ; état du run explicite pour l'Edge | 2026-12-17 | J2.2 | I9 |
| D69 | **Isolation des flux accélérés** (application de D45) : toute vitesse différente de 1.0 publie **obligatoirement** sous une racine de topic réservée aux tests. Aucune option ne permet de publier un flux accéléré sur le topic normal. Un avertissement dans les logs **ne suffit pas** comme protection | validée | un flux accéléré a un `event_time` dans le futur et ne doit jamais atteindre Kafka | 2026-12-17 | J2.2 | ajustement D45 |
| D70 | Isolation des flux de test, en quatre points : **(1)** racine de test `smart-hospital-test/v1/devices/{device_id}/vitals` ; **(2)** l'Edge de production ne s'abonne **qu'à** `smart-hospital/v1/devices/+/vitals` ; **(3)** seconde barrière : l'Edge **rejette** en plus tout message dont `replay.speed != 1.0` ; **(4)** les flux de test sont traités par une instance séparée, sans sortie vers le Kafka de production | **validée** pour les points 1 et 2 (2026-12-18, formalisés par D72) ; **proposée** pour les points 3 et 4 | points 1 et 2 : validés lors de J2.3 et vérifiés par les tests d'intégration avec Mosquitto. Points 3 et 4 : ce sont des règles de l'Edge, à confirmer lors de sa conception (D39) | 2026-12-17 ; points 1 et 2 validés le 2026-12-18 | J2.2, J2.3 | ajustement D45 |
| D71 | Le décalage entre `sent_time` et `event_time` est **conservé** : la cadence reste sur l'horloge monotone et **aucune attente** n'aligne `sent_time` sur `event_time`. `sent_time` peut donc être légèrement inférieur à `event_time`. L'écart est **surveillé** : le manifeste contient `stats.sent_minus_event_ms` (`min`, `max`, `negative_count`, `warning_threshold_ms`, `beyond_warning_count`), et un avertissement configurable (`--skew-warning-ms`, 250 ms par défaut) est émis sans jamais interrompre le rejeu. D46 et D47 sont inchangées | validée | constat du premier run réel (dérive d'environ −213 ppm de l'horloge système sous Windows, au pire −101 ms sur 8 min) ; le contrat n'impose pas `sent_time ≥ event_time` ; une attente fondée sur l'horloge système exposerait le rejeu à ses sauts | 2026-12-17 | J2.2 | constat du run réel |

---

## J. Intégration du simulateur avec Mosquitto (J2.3)

Les décisions D72 à D75 transcrivent le plan d'intégration J2.3, approuvé le 2026-12-18. D76 est un choix d'implémentation qui découle d'une mesure faite pendant l'intégration ; il a été validé avec le jalon. Le détail se trouve dans `docs/mosquitto.md` (broker) et `docs/simulateur.md` (client MQTT). D46, D47 et le contrat V1 ne sont pas modifiés.

| ID | Description | Statut | Justification | Date | Source | Réf. audit J2.3 |
|---|---|---|---|---|---|---|
| D72 | Isolation des topics selon la vitesse : `speed == 1.0` → racine **`smart-hospital/`** ; `speed != 1.0` → racine **`smart-hospital-test/`**. L'Edge écoutera **exclusivement** `smart-hospital/v1/devices/+/vitals` | validée | formalise les points 1 et 2 de D70 (application de D45 et D69). Vérifié avec le broker réel : rejeu accéléré de 25 493 messages, tous reçus sous `smart-hospital-test/`, aucun sous `smart-hospital/` | 2026-12-18 | J2.3 | D72 du plan |
| D73 | Broker de **développement local** : Docker Compose (`compose.yaml`, projet `smart-hospital-dev`), image **officielle** `eclipse-mosquitto` **2.0.x figée par digest** (2.0.23, `sha256:6a332cc7a8dbe011cbc076180cbb76b37c6f0f55809682ea08e7980ef0112ad9`), configuration `infra/mosquitto/mosquitto.conf` en lecture seule. Port 1883 publié **uniquement sur `127.0.0.1`** ; accès **anonyme** acceptable **uniquement** avec cette liaison locale. Persistance activée dans un **volume nommé** (`smart-hospital-dev_mosquitto-data`). `max_queued_messages 100000`. Healthcheck MQTT (abonnement à `$SYS/broker/version`) | validée | reproductibilité (digest) ; aucune exposition réseau ; la persistance et la file de 100 000 messages (> 25 493 par run, contre 1 000 par défaut) préservent les messages destinés à un abonné à session persistante, même à travers un redémarrage du broker. L'étiquette `eclipse-mosquitto:2` désigne désormais la branche 2.1 : seule une étiquette 2.0.x explicite, avec son digest, garantit la version retenue | 2026-12-18 | J2.3 | plan, § infrastructure |
| D74 | Client MQTT du simulateur, corrections des lacunes L1 à L4 : **fermeture du client** (arrêt du thread réseau) si la connexion initiale échoue ; **`--connect-timeout`** (10 s par défaut) borne la connexion initiale, TCP et CONNACK compris ; reconnexion automatique avec un délai de 1 s, doublé à chaque échec et **plafonné à 10 s** (120 s par défaut dans paho) ; **compteurs** `disconnections`, `reconnections` et `failed_reconnect_attempts` dans **`stats.mqtt`** du manifeste (`null` en JSONL) ; la déconnexion n'a lieu **qu'après** l'attente des accusés QoS 1, ce qui est testé. **Inchangés** : QoS 1, `retain = false`, octets exacts, D46, D47, JSONL par défaut (D67) | validée | un échec de connexion ne doit laisser aucune reconnexion en arrière-plan ; une coupure courte doit être rattrapée vite ; l'état de la connexion doit être traçable dans le manifeste. Constat : après un redémarrage du broker, paho renvoie les messages QoS 1 non acquittés avec des octets identiques, et l'abonné reçoit quelques doublons (entre 3 et 18 sur 25 493 lors de quatre essais : 12, 13, 18, puis 3 ; aucun message manquant), toujours identiques à l'octet. Leur suppression revient à l'Edge, sur `message_id` (D56) | 2026-12-18 | J2.3 | L1 à L4 |
| D75 | Tests d'intégration `tests/integration/test_mqtt_integration.py` avec le broker réel : **désactivés par défaut**, activés **uniquement** par `SMART_HOSPITAL_MQTT_IT=1`. Si la variable est définie et que Mosquitto est inaccessible, les tests **échouent** explicitement (ils ne sont pas ignorés). Les rejeux qu'ils lancent publient uniquement sous `smart-hospital-test/` | validée | la suite par défaut reste exécutable sans Docker ni réseau ; une intégration demandée mais impossible ne doit jamais passer pour un succès | 2026-12-18 | J2.3 | plan, § tests |
| D76 | Hôte MQTT par défaut du simulateur : **`127.0.0.1`** au lieu de `localhost` (`--broker-host` reste modifiable) | validée | le broker ne publie son port que sur `127.0.0.1` (D73). Sous Windows, `localhost` essaie d'abord `::1` : chaque connexion, et donc chaque reconnexion, prenait 2,06 s, contre 15 ms avec `127.0.0.1` (mesure du 2026-12-18). Proposée lors de l'implémentation, validée avec le jalon J2.3 | proposée et validée le 2026-12-18 | J2.3 | constat de l'intégration |

**Validation du jalon J2.3** (2026-12-18, par le porteur du projet). Le jalon est validé, ainsi que D76, au vu des résultats suivants :
- 110 tests réussis (100 tests unitaires, plus 10 tests d'intégration avec le broker réel, activés par `SMART_HOSPITAL_MQTT_IT=1`) ;
- 25 493 messages publiés, reçus et acquittés lors d'un rejeu complet ;
- reconnexion automatique après un redémarrage du broker pendant un rejeu, sans message manquant ;
- doublons QoS 1 identifiés et comptés (12, 13 et 18 lors de trois essais), toujours identiques à l'octet près ;
- aucune publication accélérée sous les topics normaux (`smart-hospital/`).

Vérification de clôture (2026-12-18, après la validation) : les 110 tests réussissent de nouveau. Lors de ce quatrième essai de redémarrage, l'abonné a reçu 3 doublons ; aucun message ne manquait.

Restent **proposés** : les points 3 et 4 de D70 (rejet des messages `replay.speed != 1.0` par l'Edge, instance séparée pour les flux de test) et D39 (règles de l'Edge), jusqu'à la conception de l'Edge ; D33 (noms des topics Kafka), jusqu'à celle de Kafka.
