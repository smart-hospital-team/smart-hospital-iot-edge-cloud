# Spécification des features du modèle de détection d'anomalies (ML)

| | |
|---|---|
| **Version de la spécification** | `2.0.0` (`ml/spec.py`, `FEATURE_SPEC_VERSION`). Changement depuis 1.0.0 : ajout de la ligne de base du patient (§ 3, § 4), donc 36 features au lieu de 20 ; le modèle 1.0.0 n'est plus valable |
| **Statut** | **proposée**, à valider par l'équipe. Elle ne crée aucune décision du journal (`docs/DECISION_LOG.md`) : les choix ci-dessous y seront inscrits par le porteur du projet s'ils sont retenus |
| **Date** | 2026-12-30 |
| **Lecteurs** | l'équipe Databricks (Silver, Gold, scoring en streaming) et l'auteur du modèle |
| **Implémentations de référence** | `ml/features.py` (pandas, entraînement) et `ml/features_spark.py` (PySpark, Databricks). Un test vérifie qu'elles donnent les mêmes valeurs (§ 9) |

Ce document fixe **l'interface** entre les données Silver et le modèle : ce que le modèle reçoit, comment les features sont calculées, ce qu'il rend. Si les deux côtés appliquent cette spécification, un modèle entraîné hors de Databricks peut y être chargé sans adaptation.

---

## 1. Rôle du modèle

- **Ce qu'il fait** : il attribue un **score d'anomalie** à chaque fenêtre de 30 s d'un patient, à partir de ses quatre signes vitaux. Il signale ce qui est **inhabituel** au regard des données d'entraînement, surtout un **changement** par rapport aux minutes précédentes du même patient (montée ou chute de fréquence, désaturation, variation brutale).
- **Ce qu'il ne fait pas** :
  - il ne pose **aucun diagnostic** et ne remplace aucune règle clinique. Son seuil est **statistique** (un taux d'alerte choisi sur des données d'entraînement), **pas clinique** (D39, D149) ;
  - il ne traite pas la **qualité des données** (valeurs absentes, doublons, trous de séquence, signal figé) : c'est le rôle des marques de Silver (D176). Une fenêtre trop incomplète n'est pas scorée (§ 5) ;
  - il **ne détecte pas de façon fiable un état anormal stable** (une SpO2 basse ou une HR élevée pendant tout l'enregistrement). Dans une population de réanimation, ces niveaux ne sont pas statistiquement rares ; les signaler demande des plages de référence. C'est le rôle de la **couche de règles** (§ 12), tirée du score publié NEWS2, calculée sur la même table. Mesure : § 8 et `ml/README.md`.
- **Population** : un modèle **unique pour tous les patients**. Il reçoit, en plus du niveau de la fenêtre, son **écart à la ligne de base du patient** (§ 3), calculé dans la même agrégation : aucun état par patient à gérer en dehors de Spark.

## 2. Entrée : la table Silver attendue

Une ligne par **mesure** (un message accepté), avec au minimum les colonnes suivantes. Les noms sont ceux du contrat 2.0.0 (`docs/contrat_json_v2.md`, § 3).

| Colonne | Type Spark | Origine (contrat 2.0.0) | Règle |
|---|---|---|---|
| `run_id` | string | `run_id` | clé de regroupement |
| `patient_id` | string | `patient_id` | clé de regroupement |
| `device_id` | string | `device_id` | clé de regroupement |
| `event_time` | timestamp (UTC) | `event_time` | **temps de la mesure**, jamais `sent_time` ni l'heure de réception |
| `hr_bpm` | int, nullable | `vitals.hr_bpm` | valeur telle que reçue, `null` conservé |
| `pulse_bpm` | int, nullable | `vitals.pulse_bpm` | idem |
| `resp_rpm` | int, nullable | `vitals.resp_rpm` | idem |
| `spo2_pct` | int, nullable | `vitals.spo2_pct` | idem |

Exigences sur Silver :
1. **Dédoublonnée sur `message_id`** avant le fenêtrage. L'Edge perd son état au redémarrage (README) : un doublon compterait deux fois dans une fenêtre.
2. **Aucune imputation ni correction** (D176) : une valeur absente reste `null`. Les features ignorent les `null` (§ 4).
3. Les patients **Replay et Synthetic** sont scorés de la même façon. Le modèle est entraîné sur les seuls patients Replay (§ 8).
4. Les marques de qualité de Silver (D176) ne sont **pas** des entrées du modèle en v1. Elles peuvent être jointes à la sortie pour l'affichage.

## 3. Fenêtrage

| Paramètre | Valeur | Constante (`ml/spec.py`) |
|---|---|---|
| Durée de la fenêtre évaluée | **30 s** | `WINDOW_SECONDS` |
| Pas (glissement) | **10 s** | `SLIDE_SECONDS` |
| Ligne de base du patient | les **270 s** qui précèdent la fenêtre évaluée | `BASELINE_SECONDS` |
| Fenêtre de contexte | ligne de base + fenêtre évaluée = **300 s** | `CONTEXT_SECONDS` |
| Temps utilisé | `event_time` | — |
| Clé | (`run_id`, `patient_id`, `device_id`) | `GROUP_KEYS` |
| Alignement | celui de Spark : fenêtres `[début, début + 300 s[`, débuts multiples de 10 s depuis l'epoch Unix | — |

En Spark, **une seule agrégation** : `F.window("event_time", "300 seconds", "10 seconds")`. Dans chaque fenêtre de contexte :
- la **fenêtre évaluée** est formée des mesures des 30 dernières secondes : `event_time ≥ window.end − 30 s`. Ses bornes sont `window_start = window.end − 30 s` et `window_end = window.end` ;
- la **ligne de base** est formée des 270 premières secondes.

Les agrégats de la fenêtre évaluée et de la ligne de base sont des agrégats conditionnels (`avg(CASE WHEN … THEN x END)`), calculés en même temps. Chaque mesure appartient à 30 fenêtres de contexte, et à **3 fenêtres évaluées**. À 1 Hz, une fenêtre évaluée complète contient **30 mesures**. Une fenêtre de contexte sans mesure dans sa partie évaluée (fin d'un flux) ne produit pas de ligne.

Pourquoi cette construction : elle donne l'écart au passé récent du patient **sans fonction analytique** (`lag`, `lead`) ni état personnalisé (`applyInPandasWithState`), qui ne sont pas admis ou plus complexes en Structured Streaming. La fenêtre de contexte se termine en même temps que la fenêtre évaluée : la ligne de base n'ajoute **aucune latence**. Elle augmente l'état gardé par Spark (fenêtres de 300 s au lieu de 30 s).

En streaming, recommandation : `withWatermark("event_time", "1 minute")` et le mode de sortie `append`. Une fenêtre est alors émise environ 1 min après sa fin, une fois close. Ce délai est un choix de l'équipe Databricks : il n'affecte pas les features.

Conséquence : au début d'un flux, une fenêtre n'est scorée qu'avec **60 s de ligne de base** au moins (§ 5). Les 60 premières secondes d'un patient ne sont donc jamais scorées.

## 4. Les 36 features

Pour chaque signal, cinq agrégats de **niveau** sur la fenêtre évaluée et quatre **écarts à la ligne de base**, calculés sur les valeurs **non nulles** :

| Signal | Colonne Silver |
|---|---|
| `hr` | `hr_bpm` |
| `pulse` | `pulse_bpm` |
| `resp` | `resp_rpm` |
| `spo2` | `spo2_pct` |

| Agrégat | Définition | Spark SQL |
|---|---|---|
| `mean` | moyenne | `avg(x)` |
| `std` | écart-type **d'échantillon** (n − 1) | `stddev_samp(x)` |
| `min` | minimum | `min(x)` |
| `max` | maximum | `max(x)` |
| `slope` | pente de la droite des moindres carrés de `x` en fonction du temps, en **unités par seconde** | `covar_samp(t, x) / var_samp(CASE WHEN x IS NOT NULL THEN t END)`, avec `t = CAST(event_time AS DOUBLE)` |

Dans ce tableau, `x` désigne les valeurs de la **fenêtre évaluée** (`CASE WHEN <dans la fenêtre évaluée> THEN x END`).

Ligne de base (valeurs `b` des 270 s précédentes, `CASE WHEN <dans la ligne de base> THEN x END`) : `{signal}_base_mean = avg(b)` et `{signal}_base_std = stddev_samp(b)`. Ce sont des colonnes de contexte, **pas** des entrées du modèle. Les écarts, entrées du modèle :

| Écart | Définition |
|---|---|
| `dev_mean` | `mean − base_mean` |
| `dev_min` | `min − base_mean` |
| `dev_max` | `max − base_mean` |
| `dev_std` | `std − base_std` |

Nom d'une feature : `{signal}_{agrégat}`, par exemple `hr_mean`, `spo2_slope` ou `hr_dev_mean`.

**Ordre des colonnes, fixe**, tel qu'attendu par le modèle (`ml/spec.py`, `FEATURE_COLUMNS`) : les 20 features de niveau, puis les 16 écarts.

```
hr_mean,    hr_std,    hr_min,    hr_max,    hr_slope,
pulse_mean, pulse_std, pulse_min, pulse_max, pulse_slope,
resp_mean,  resp_std,  resp_min,  resp_max,  resp_slope,
spo2_mean,  spo2_std,  spo2_min,  spo2_max,  spo2_slope,
hr_dev_mean,    hr_dev_min,    hr_dev_max,    hr_dev_std,
pulse_dev_mean, pulse_dev_min, pulse_dev_max, pulse_dev_std,
resp_dev_mean,  resp_dev_min,  resp_dev_max,  resp_dev_std,
spo2_dev_mean,  spo2_dev_min,  spo2_dev_max,  spo2_dev_std
```

Toutes les features sont de type **double**. Ces agrégats sont tous admis par Spark Structured Streaming.

Pourquoi ces features :
- `mean`, `min`, `max` décrivent le **niveau** de la fenêtre ;
- `std` décrit la **variabilité** : un artefact a un `std` élevé ;
- `slope` décrit la **tendance** : une dégradation progressive ;
- les **écarts** décrivent le **changement par rapport au patient lui-même**. Les niveaux varient beaucoup d'un patient à l'autre (HR moyenne de 61 à 124 bpm selon le patient) : une montée de 30 bpm peut rester dans la plage de la population, mais elle se voit nettement dans l'écart. Mesure de l'apport : `ml/README.md`.

## 5. Règles d'éligibilité

Colonnes de contrôle calculées en même temps que les features :

| Colonne | Définition | Spark SQL |
|---|---|---|
| `n_rows` | nombre de mesures dans la fenêtre évaluée | `count(CASE WHEN <évaluée> THEN 1 END)` |
| `n_valid_{signal}` | nombre de valeurs non nulles du signal dans la fenêtre évaluée | `count(x)` |
| `n_base_valid_{signal}` | nombre de valeurs non nulles du signal dans la ligne de base | `count(b)` |

Une fenêtre est **éligible** (`eligible = true`), donc scorée, si **toutes** ces conditions sont vraies :

| Condition | Valeur | Constante | Raison |
|---|---|---|---|
| `n_rows ≥ 24` | 80 % de 30 | `MIN_ROWS` | écarte les fenêtres partielles (début et fin d'un enregistrement, pertes) |
| `n_rows ≤ 30` | 1 Hz × 30 s | `MAX_ROWS` | plus de 30 mesures signale des doublons non retirés (§ 2, point 1) |
| `n_valid_{signal} ≥ 15` pour les 4 signaux | 50 % de 30 | `MIN_VALID` | toutes les features de niveau sont alors définies |
| `n_base_valid_{signal} ≥ 60` pour les 4 signaux | 1 min | `MIN_BASE_VALID` | une ligne de base assez longue pour être stable |

Une fenêtre non éligible n'est **pas scorée** : `anomaly_score` et `is_anomaly` valent `null`. C'est un sujet de qualité des données, déjà marqué par Silver, et non une anomalie physiologique.

## 6. Sortie : table Gold des scores (proposition)

Nom proposé : `gold.vitals_anomaly_scores`. Une ligne par fenêtre.

| Colonne | Type | Contenu |
|---|---|---|
| `run_id`, `patient_id`, `device_id` | string | clé |
| `window_start`, `window_end` | timestamp | bornes de la fenêtre |
| `n_rows`, `n_valid_{signal}`, `n_base_valid_{signal}` | long | contrôle |
| `{signal}_base_mean`, `{signal}_base_std` | double | contexte : ligne de base du patient, utile à l'affichage |
| les 36 features (§ 4) | double | entrée du modèle |
| `eligible` | boolean | § 5 |
| `anomaly_score` | double, nullable | sortie du modèle : **plus il est élevé, plus la fenêtre est inhabituelle** |
| `is_anomaly` | boolean, nullable | `anomaly_score ≥ seuil` du modèle |
| `news2_hr`, `news2_resp`, `news2_spo2` | long, nullable | points NEWS2 de chaque paramètre, de 0 à 3 (§ 12) |
| `news2_partial` | long, nullable | somme des trois ; **ce n'est pas un score NEWS2 complet** (§ 12) |
| `rule_alert` | boolean, nullable | un paramètre vaut 3 points (§ 12) |
| `rule_signals` | string, nullable | paramètres à 3 points, par exemple `resp,spo2` |
| `model_name`, `model_version` | string | traçabilité |
| `scored_at` | timestamp | heure du scoring |

Les alertes du tableau de bord (Streamlit) se lisent dans cette table : `is_anomaly = true` (changement inhabituel, modèle) **ou** `rule_alert = true` (niveau hors plage, règles). Afficher la source de l'alerte : elles n'ont pas le même sens.

## 7. Contrat du modèle MLflow

| Élément | Valeur |
|---|---|
| Format | modèle **MLflow pyfunc** (« models from code », fichier `ml/pyfunc_model.py`) |
| Algorithme | Isolation Forest (scikit-learn) ; la ligne de base du patient arrive par les features (§ 4) |
| Entrée | les **36 colonnes du § 4**, lues par leur nom, en double, sans `null`. Une ligne contenant un `null` reçoit un score `null` |
| Sortie | deux colonnes : `anomaly_score` (double) et `is_anomaly` (boolean) |
| Seuil | inclus dans le modèle ; sa valeur figure dans les paramètres du run MLflow (`threshold`) |
| Signature | enregistrée avec le modèle, avec un exemple d'entrée |

Utilisation dans Databricks :

```python
import mlflow
from pyspark.sql import functions as F
from ml.features_spark import build_window_features, FEATURE_COLUMNS   # ou copie du fichier

features = build_window_features(silver_df)          # § 3 à § 5 : clé, bornes, contrôle, ligne de base, features, eligible
features = add_rule_columns(features)                 # § 12 : couche de règles NEWS2 (ml.features_spark)
score = mlflow.pyfunc.spark_udf(
    spark, model_uri, result_type="anomaly_score double, is_anomaly boolean", env_manager="local")
inputs = [F.coalesce(F.col(c), F.lit(0.0)) for c in FEATURE_COLUMNS]     # voir la remarque ci-dessous
scored = (features
          .withColumn("pred", F.when(F.col("eligible"), score(*inputs)))
          .select("*", "pred.anomaly_score", "pred.is_anomaly").drop("pred"))
```

C'est ce que fait `ml.features_spark.score_windows`. **Remarque** : Spark évalue l'UDF sur toutes les lignes, même sous `F.when`. Une feature nulle (fenêtre non éligible) ferait échouer la conversion du booléen `is_anomaly`. Les `null` sont donc remplacés par 0 à l'entrée de l'UDF, et le résultat de ces lignes est écarté par `F.when`. Une fenêtre éligible n'a aucune feature nulle : son score n'est pas modifié.

Le modèle score toute ligne dont les 36 features sont présentes, éligible ou non : **l'éligibilité doit être appliquée avant**, comme ci-dessus.

`model_uri` : par exemple `models:/<catalogue>.<schéma>.vitals_anomaly/1` (Unity Catalog), ou le chemin du dossier `ml/artifacts/model/` copié dans le workspace.

**Versions des bibliothèques.** Le modèle est sérialisé avec la version de scikit-learn de l'entraînement (fichier `requirements.txt` du modèle). Avec `env_manager="local"`, le cluster doit avoir **la même version** : l'installer avec `%pip install -r <dossier du modèle>/requirements.txt`, ou réentraîner avec la version du Databricks Runtime utilisé (point ouvert, § 11).

## 8. Données d'entraînement

L'entraînement local construit une « Silver locale » à partir de `data/raw/bidmc/Numerics.csv`, **en lecture seule**, avec les mêmes colonnes qu'au § 2 :

| Colonne | Valeur |
|---|---|
| `run_id` | constante `numerics-csv` |
| `patient_id` | `Patient_id`, tel quel |
| `device_id` | moniteur affecté, lu dans `data/reference/synthetic/assignments.csv` |
| `event_time` | `2026-01-01T00:00:00Z + sample_index` secondes. `sample_index` est le rang de la ligne dans l'enregistrement du patient, comme le `tick` d'un Replay (`docs/contrat_json_v2.md`, § 5.3). `Time[s]` n'est pas utilisé : Patient_23, qui commence à −1, est ainsi aligné sur les autres |
| `hr_bpm` … `spo2_pct` | `HR`, `PULSE`, `RESP`, `SpO2`, sans correction ; les cellules vides restent `null` |

Ces lignes sont exactement les mesures qu'un Replay publie : la Silver réelle d'un Replay contiendra les mêmes valeurs. Seul l'alignement des fenêtres diffère, puisque `replay_start` est un instant quelconque. Les features n'en dépendent pas de façon notable.

La séparation entraînement et test se fait **par patient**, jamais par ligne. Cinq enregistrements anormaux sur toute leur durée, relevés par l'audit des sources (`reports/audit_sources.md`, § 7.3 à 7.5), **ne servent pas de référence du normal** : ils sont exclus de l'entraînement et du calcul du seuil, et servent de contrôle (`ml/evaluation.py`, `ATYPICAL_RECORDINGS`) :

| Patient | Relevé de l'audit (descriptif, sans diagnostic) |
|---|---|
| Patient_13 | RESP nulle (220 s) ou absente (146 s) sur 481 s ; capteur défaillant probable |
| Patient_21, Patient_25 | HR au-dessus de 120 bpm sur plus de 92 % de l'enregistrement |
| Patient_32, Patient_49 | SpO2 entre 83 et 88 % sur tout l'enregistrement |

Le détail de l'entraînement et de l'évaluation est dans `ml/README.md`.

## 9. Vérification de parité

`ml/tests/test_parity_spark.py` calcule les features d'un même jeu de mesures (avec des `null`) avec `ml/features.py` et avec `ml/features_spark.py`, puis vérifie que les clés, les bornes, les colonnes de contrôle et `eligible` sont identiques, et les features et colonnes de ligne de base égales à 1e-9 près. Un second test lance le même code en **Structured Streaming** (watermark, mode `append`) et compare les fenêtres émises ; Spark sous Windows ne pouvant lire de fichiers sans `winutils.exe`, ce test est sauté sous Windows et se lance sous Linux, WSL ou Databricks. Pour les pentes, la tolérance relative est de 1e-6 : Spark calcule sur l'epoch brut (environ 1,8e9 s), d'où un écart relatif d'environ 1e-8, sans effet sur le score. Ce test demande PySpark et Java. Il est désactivé par défaut (voir `ml/README.md`).

Contrôle recommandé à l'intégration : calculer les features d'un Replay réel dans Databricks et les comparer avec celles de `ml/features.py` pour les mêmes patients, sur les fenêtres complètes.

## 10. Évolution de la spécification

Tout changement des § 2 à § 7 change la version de la spécification :
- version **majeure** si le modèle doit être réentraîné : nouvelle feature, autre fenêtre, autre ordre des colonnes ;
- version **mineure** si seule la table de sortie change.

Le modèle enregistre la version de spécification avec laquelle il a été entraîné (paramètre MLflow `feature_spec_version`).

## 11. Points ouverts

| Point | Proposition actuelle | À trancher par |
|---|---|---|
| Taille de la fenêtre | 30 s, pas de 10 s : retenue par l'auteur du modèle (l'infographie évoque 1 min) | l'équipe, pour validation |
| Versions de scikit-learn et MLflow | celles de `ml/requirements.txt` ; à aligner sur le Databricks Runtime | l'équipe Databricks |
| Ligne de base par patient | 270 s précédentes, 60 s au moins (2.0.0) ; à vérifier en streaming sur Databricks (§ 9) | l'équipe Databricks |
| États anormaux stables (SpO2 basse, HR élevée en continu) | couche de règles NEWS2 (§ 12), plages publiées **non validées cliniquement** pour ce projet | l'équipe, avec une validation clinique (D39) |
| Fréquence cardiaque de 111 à 130 bpm en continu | 2 points NEWS2, pas d'alerte seule (Patient_21 et 25) ; `news2_partial` peut être affiché | l'équipe, avec une validation clinique |
| Liste des enregistrements atypiques (§ 8) | tirée de l'audit des sources | l'équipe |
| Entrée des marques de qualité de Silver | non utilisées en v1 | après leur conception (D176) |
| Utilisation des patients Synthetic pour l'entraînement | non : entraînement sur Replay, Synthetic réservé aux essais | l'équipe |
| Inscription au journal des décisions | aucune à ce stade | le porteur du projet |

## 12. Couche de règles (NEWS2)

Le modèle détecte un **changement** par rapport au patient lui-même. Un patient anormal dès le début (SpO2 à 85 % en continu) ne change pas : le modèle ne le signale pas (§ 1). La couche de règles signale les **niveaux hors plage**, avec les plages publiées du **National Early Warning Score 2** (NEWS2, Royal College of Physicians, 2017).

**Statut** : plages **publiées**, mais **non validées cliniquement pour ce projet** (D39). Leur adoption est une décision du porteur du projet, à inscrire au journal. Limites connues :
- NEWS2 a été conçu pour repérer la dégradation d'adultes à l'hôpital, **hors réanimation**. Les patients BIDMC sont en réanimation ;
- NEWS2 compte aussi la pression artérielle, la température, la conscience et l'oxygène d'appoint (+2 points), **absents des données**. Seule l'**échelle 1** de SpO2 est utilisée : l'échelle 2 (cible de 88 à 92 %, insuffisance respiratoire hypercapnique) est prescrite par un clinicien, information absente ici ;
- la somme partielle (`news2_partial`, au plus 9) **n'est donc pas un score NEWS2**. Seul le déclencheur **« 3 points sur un paramètre »** (score rouge, qui appelle une revue clinique urgente selon NEWS2) s'applique tel quel : c'est `rule_alert`.

Plages (points NEWS2), appliquées à la **moyenne de la fenêtre évaluée de 30 s** :

| Paramètre | Colonne | 3 | 2 | 1 | 0 | 1 | 2 | 3 |
|---|---|---|---|---|---|---|---|---|
| Fréquence cardiaque (bpm) | `hr_mean` | ≤ 40 | | 41 à 50 | 51 à 90 | 91 à 110 | 111 à 130 | ≥ 131 |
| Fréquence respiratoire (/min) | `resp_mean` | ≤ 8 | | 9 à 11 | 12 à 20 | | 21 à 24 | ≥ 25 |
| SpO2, échelle 1 (%) | `spo2_mean` | ≤ 91 | 92 à 93 | 94 à 95 | ≥ 96 | | | |

Règles de calcul (`ml/rules.py` en pandas, `add_rule_columns` dans `ml/features_spark.py`, même sémantique, test de parité) :
- une moyenne non entière tombe dans la plage dont elle ne dépasse pas la borne haute : 90,5 bpm est dans la plage 91 à 110 ;
- la fréquence cardiaque est celle de l'ECG (`hr_bpm`), et non `pulse_bpm` de l'oxymètre, sujet aux artefacts (Patient_39, `reports/audit_sources.md`, § 7.2) ;
- un paramètre est évalué si la fenêtre a de 24 à 30 mesures et au moins 15 valeurs non nulles du signal (§ 5). **Aucune ligne de base n'est nécessaire** : les règles s'appliquent dès les 30 premières secondes d'un patient, avant que le modèle ne puisse scorer ;
- `rule_alert` est vrai si un paramètre vaut 3 points, faux si aucun (un paramètre au moins étant évalué), `null` sinon.

La moyenne sur 30 s écarte les artefacts d'une ou deux secondes. Une valeur **RESP = 0** déclenche la règle : apnée et capteur décroché sont indécidables dans les données (Patient_13, `reports/J2.5.2_E_RAPPORT.md`). L'affichage doit joindre les marques de qualité de Silver (Q-01, Q-02) à l'alerte.
