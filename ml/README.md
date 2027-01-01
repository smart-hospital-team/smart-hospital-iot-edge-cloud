# Modèle de détection d'anomalies sur les signes vitaux (`ml/`)

Version **0.2.0**, spécification des features **2.0.0**. Statut : **à valider par l'équipe**.

Le modèle est entraîné **hors de Databricks**, sur `Numerics.csv`, puis exporté en modèle **MLflow pyfunc** que
Databricks charge pour scorer les fenêtres en streaming. L'interface entre Silver, Gold et le modèle est fixée par
[`docs/ml_features.md`](../docs/ml_features.md) : **à lire en premier** par l'équipe Databricks.

> Les anomalies utilisées pour l'évaluation sont **injectées** avec des valeurs de conception de test. Le seuil
> d'alerte est **statistique**. Aucun des deux n'a de valeur clinique (D39, D149).

## 1. Contenu

| Fichier | Rôle |
|---|---|
| `spec.py` | constantes de la spécification : signaux, features et leur ordre, fenêtre, éligibilité (bibliothèque standard seulement) |
| `data.py` | « Silver locale » depuis `Numerics.csv` (lecture seule, empreinte vérifiée) |
| `features.py` | features par fenêtre en **pandas** (entraînement) |
| `features_spark.py` | mêmes features en **PySpark**, plus `score_windows` (Databricks) |
| `inject.py` | injection d'anomalies connues dans une copie des mesures (évaluation) |
| `models.py` | Isolation Forest (modèle livré) et score z robuste (référence de comparaison) |
| `rules.py` | couche de règles sur les niveaux absolus, plages NEWS2 (pandas ; version Spark : `add_rule_columns`) |
| `evaluation.py` | séparation par patient, jeux étiquetés, métriques |
| `pyfunc_model.py` | modèle MLflow livré (« models from code ») ; fichier autonome |
| `train.py` | `python -m ml.train` : entraînement, évaluation, export, run MLflow |
| `tests/` | tests unitaires ; parité pandas/PySpark et scoring Spark (facultatifs) |

## 2. Installation

Depuis la racine du dépôt, dans le `.venv` du projet (README principal) :

```bash
.venv/Scripts/python -m pip install -r ml/requirements.txt          # entraînement et tests
.venv/Scripts/python -m pip install -r ml/requirements-spark.txt    # facultatif : tests Spark (Java 17+)
```

`data/raw/bidmc/Numerics.csv` doit être présent (il n'est pas versionné, voir `HANDOVER.md`, § 9). Son empreinte
SHA-256 est vérifiée avant toute lecture.

## 3. Entraîner

```bash
.venv/Scripts/python -m ml.train                  # graine 42, taux d'alerte visé 2 %, stabilité sur 5 graines
.venv/Scripts/python -m ml.train --repeat 0       # plus rapide : sans l'étude de stabilité
.venv/Scripts/python -m ml.train --help           # options : --seed, --alert-rate, --folds, --repeat, --no-mlflow…
```

Sorties dans `ml/artifacts/`. Le modèle (`model/`) et le rapport sont **versionnés** : l'équipe Databricks les récupère avec le dépôt. Le suivi MLflow local (`mlflow.db`, `mlruns/`) et `build/` sont exclus de git. Réentraîner remplace `model/` et le rapport : committer ensemble le code et le modèle qu'il a produit.

| Sortie | Contenu |
|---|---|
| `model/` | **le modèle à transmettre** : dossier MLflow pyfunc (code, Isolation Forest, seuil, signature, `requirements.txt`) |
| `report.md`, `report.json` | rapport d'évaluation |
| `mlflow.db`, `mlruns/` | suivi MLflow local : paramètres, métriques, artefacts, modèle. Interface : `mlflow ui --backend-store-uri sqlite:///ml/artifacts/mlflow.db` |

L'entraînement est **déterministe** pour une graine donnée.

## 4. Méthode

1. **Silver locale.** Mesures de `Numerics.csv` sans correction ni imputation, aux colonnes de la Silver attendue (spécification, § 8).
2. **Features.** Fenêtres évaluées de 30 s, pas de 10 s. Pour chacune, 20 features de niveau (moyenne, écart-type, minimum, maximum, pente des 4 signaux) et 16 écarts à la **ligne de base du patient**, les 270 s précédentes (spécification, § 3 et § 4). Seules les fenêtres **éligibles** sont utilisées (§ 5).
3. **Enregistrements atypiques mis à part.** Cinq enregistrements sont anormaux sur toute leur durée selon l'audit des sources : Patient_13 (RESP nulle ou absente), Patient_21 et 25 (HR au-dessus de 120 bpm), Patient_32 et 49 (SpO2 entre 83 et 88 %). Ce ne sont pas des exemples de « normal » : ils sont **exclus de l'entraînement et du seuil**, et servent de contrôle naturel (`evaluation.py`, `ATYPICAL_RECORDINGS`).
4. **Séparation par patient**, jamais par ligne : 10 patients de test, le reste (38) en entraînement. Les séries consécutives 6 à 9 et 20 à 23, qui pourraient venir d'un même individu (`reports/audit_sources.md`), restent ensemble.
5. **Entraînement non supervisé.** Isolation Forest (300 arbres, 256 échantillons par arbre) sur les fenêtres d'entraînement, sans étiquette. Score : `-score_samples`, plus haut = plus inhabituel.
6. **Seuil par validation croisée.** Quantile `1 - alert_rate` (défaut : 2 % de fenêtres signalées) des scores **hors échantillon** d'une validation croisée à 5 plis par patient (`GroupKFold`) sur les 38 patients d'entraînement. Puis le modèle livré est entraîné sur ces 38 patients.
7. **Évaluation.** Sur les patients de test, des épisodes connus sont injectés dans des copies des mesures (`inject.py`) : tachycardie, bradycardie, désaturation, tachypnée, apnée, signal figé, pic d'une seconde. Un épisode commence après 90 s au moins, pour que ses fenêtres aient une ligne de base. Étiquetage :
   - une fenêtre est positive si elle recouvre le plateau de l'épisode d'au moins 15 s (3 s pour le pic) ;
   - les fenêtres d'origine sont négatives.

   Métriques : précision, rappel, F1, ROC-AUC, PR-AUC, globales et par type ; rappel par épisode (au moins une fenêtre signalée). Le score z robuste sert de référence.
8. **Stabilité.** Étapes 4 à 7 répétées avec 5 graines : chacune change les patients de test, les épisodes injectés et la forêt.

## 5. Résultats de la version 0.2.0

Détail : `ml/artifacts/report.md`. Moyenne ± écart type sur 5 graines (42 à 46), taux d'alerte visé : 2 %.

| Métrique | Isolation Forest (livré) | Score z robuste (référence) |
|---|---|---|
| Alertes sur données d'origine (patients de test) | 1,4 % ± 1,2 | 3,0 % ± 2,5 |
| Précision | 97,9 % ± 1,6 | 93,8 % ± 9,2 |
| Rappel par fenêtre | 32,5 % ± 3,7 | 42,4 % ± 19,7 |
| ROC-AUC | 0,901 ± 0,020 | 0,881 ± 0,045 |
| Rappel par épisode (5 types physiologiques) | 60,8 % ± 4,0 | 70,4 % ± 17,2 |
| Fenêtres des enregistrements atypiques signalées | 2,8 % ± 1,9 | 1,2 % ± 0,4 |

Par type, graine 42 (rappel par épisode) : tachycardie et bradycardie 100 % ; désaturation 40 % ; apnée 35 % ; tachypnée 30 % ; pic d'une seconde 10 % ; signal figé 0 %.

Lecture :
- **Le taux d'alerte visé est tenu** (1,4 % en moyenne pour 2 % visés), et les résultats varient peu d'une graine à l'autre. Isolation Forest est livré plutôt que le score z : son classement est meilleur (ROC-AUC 0,90 contre 0,88), et le score z est instable. Selon les patients de test, son rappel va de 10 à 59 %, et son taux d'alerte dépasse souvent la cible (jusqu'à 5,5 % pour 2 % visés).
- **Les variations de fréquence cardiaque sont bien détectées.** Les variations de RESP et de SpO2 le sont moins à ce taux d'alerte. Le classement reste bon (ROC-AUC de 0,94 à 0,95 pour ces types) : avec un taux d'alerte plus élevé, davantage d'épisodes sont signalés. Avec `--alert-rate 0.05` (5 graines) : 2,8 % ± 1,9 d'alertes sur données d'origine, rappel par fenêtre de 52,5 %, **83,2 % des épisodes physiologiques** détectés. Le taux d'alerte est un **choix de l'équipe** (nombre d'alertes acceptable par patient et par heure).
- **Les états anormaux stables ne sont pas détectés par le modèle** (2,8 % des fenêtres des enregistrements atypiques), ni par la version 0.1.0 une fois son seuil corrigé (§ 6). Dans une population de réanimation, une SpO2 de 86 % ou une HR de 125 bpm n'est pas statistiquement rare : 2 patients sur 53 pour chacune. Les signaler demande des **plages de référence** : c'est la couche de règles (§ 5 bis).
- **Patient_13 n'est pas signalé par le modèle** : ses minutes précédentes ont aussi une RESP nulle, l'écart à la ligne de base est donc faible. Les règles le signalent (RESP ≤ 8). Le relevé de l'audit (capteur défaillant probable) relève aussi des **marques de qualité de Silver** (Q-01, Q-02), comme le signal figé (Q-03) : des fenêtres d'origine ont déjà un écart-type nul (SpO2 stable à 100 %).

## 5 bis. Couche de règles NEWS2 et système complet

Le modèle détecte les **changements** ; les règles (`rules.py`, spécification § 12) détectent les **niveaux hors plage**, avec les plages publiées du score NEWS2 : fréquence cardiaque, fréquence respiratoire, SpO2 (échelle 1). Alerte si un paramètre vaut 3 points (score rouge), sur la moyenne de la fenêtre de 30 s. **Plages publiées, non validées cliniquement pour ce projet** (D39).

Moyenne ± écart type sur 5 graines, mêmes fenêtres que le modèle :

| Métrique | Modèle seul | Règles seules | **Modèle OU règles** |
|---|---|---|---|
| Alertes sur données d'origine (patients de test) | 1,4 % ± 1,2 | 0,7 % ± 0,9 | **1,8 % ± 1,3** |
| Précision | 97,9 % | 99,3 % | 98,6 % |
| Rappel par fenêtre | 32,5 % | 44,3 % | **66,6 %** |
| Rappel par épisode (5 types physiologiques) | 60,8 % | 62,4 % | **96,8 %** |
| Fenêtres des enregistrements atypiques signalées | 2,8 % | 55,2 % | 55,9 % |

Les deux couches se complètent (graine 42, rappel par épisode) :

| Type injecté | Modèle | Règles | Modèle OU règles |
|---|---|---|---|
| tachycardie, bradycardie | 100 % | 35 % et 5 % | 100 % |
| apnée, tachypnée | 35 % et 30 % | 100 % | 100 % |
| désaturation | 40 % | 75 % | 85 % |

Enregistrements atypiques : Patient_32 et 49 (SpO2 basse) signalés à 100 % par les règles, Patient_13 (RESP nulle) à 76 %. **Patient_21 et 25 ne sont pas signalés** : une HR de 111 à 130 bpm vaut 2 points NEWS2, pas 3. C'est la règle publiée ; NEWS2 traite ces cas par la somme de tous les paramètres, qui n'est pas calculable ici (pression artérielle, température, conscience absentes). `news2_partial` peut être affiché.

Les alertes des règles sur les patients de test (0,7 %) viennent de fenêtres à RESP ≥ 25 /min (Patient_33, 53, 14…) : ce ne sont pas des erreurs de calcul, mais des niveaux que NEWS2 classe à 3 points.
- **La précision dépend** du rapport entre fenêtres injectées et fenêtres d'origine, fixé par l'évaluation. Les rappels, les ROC-AUC et le taux d'alerte sur données d'origine sont plus informatifs.

## 6. Changements depuis la version 0.1.0

La version 0.1.0 annonçait un rappel de 54,6 % et un F1 de 66 %, avec **19 % d'alertes** sur les données d'origine. Ces chiffres étaient **trop optimistes**, pour deux raisons corrigées ici :

1. **Les enregistrements atypiques comptaient comme « normaux ».** Patient_49 et Patient_25 étaient dans le jeu de validation, qui fixait le seuil, et Patient_21 dans l'entraînement. Le seuil et la notion de normal en étaient faussés. Ils sont maintenant mis à part (§ 4, étape 3).
2. **Le seuil reposait sur 8 patients de validation**, et variait beaucoup selon les patients tirés : de 1 % à 19 % d'alertes en test selon la graine. Il est maintenant calculé par validation croisée sur 38 patients (§ 4, étape 6), et le taux visé est tenu.

Avec un seuil correct, les 20 features de la version 0.1.0 donnaient un rappel par fenêtre d'environ 15 % (ROC-AUC 0,84). Les écarts à la ligne de base du patient le portent à 32,5 % (ROC-AUC 0,90), au même taux d'alerte : c'est la raison de la spécification 2.0.0.

## 7. Tests

```bash
.venv/Scripts/python -m unittest discover -s ml/tests -t .          # 57 tests, dont 5 Spark ignorés par défaut
# Tests Spark (Git Bash ; PowerShell : $env:SMART_HOSPITAL_SPARK = "1" ; $env:PYSPARK_PYTHON = ".venv\Scripts\python.exe")
SMART_HOSPITAL_SPARK=1 PYSPARK_PYTHON=.venv/Scripts/python.exe .venv/Scripts/python -m unittest ml.tests.test_parity_spark -v
```

| Test | Vérifie |
|---|---|
| `test_features` | valeurs calculées à la main, bornes des fenêtres au sens de Spark, ligne de base, éligibilité |
| `test_inject` | profils d'injection, source non modifiée, étiquettes, séparation par patient, enregistrements atypiques |
| `test_model` | export et rechargement du pyfunc, contrat de sortie, valeur absente → `null`, signature |
| `test_rules` | bornes exactes des plages NEWS2, valeurs absentes, déclencheur à 3 points, application sans ligne de base |
| `test_parity_spark` (facultatif) | features pandas = features PySpark (données mixtes et 4 patients réels) ; règles pandas = règles Spark ; `score_windows` = pyfunc, `null` pour les fenêtres non éligibles ; même code en Structured Streaming (sauté sous Windows sans `HADOOP_HOME`) |

État au 2027-01-01, sous Windows : 57 tests, 0 échec, 5 ignorés ; tests Spark : 4 réussis et 1 sauté, le test Structured Streaming (PySpark 4.3.0, Java 23). Spark sous Windows ne lit pas de fichiers sans `winutils.exe` : **le test streaming n'a pas encore été exécuté**. À lancer sous Linux, WSL ou Databricks.

## 8. Points ouverts

- **Validation par l'équipe** de la spécification (`docs/ml_features.md`, § 11). Fenêtre de 30 s retenue.
- **Taux d'alerte** : 2 % retenu (moins de fausses alertes).
- **Enregistrements atypiques** : exclus de la référence du normal, retenu.
- **Couche de règles NEWS2** : plages publiées, **validation clinique à obtenir** (D39), puis inscription au journal des décisions par le porteur du projet. Limites : NEWS2 n'est pas conçu pour la réanimation ; trois paramètres sur six.
- **Exécution en streaming sur Databricks** (test `test_structured_streaming_append`, puis contrôle de parité sur une vraie Silver, spécification § 9).
- **Versions du Databricks Runtime.** Aligner `ml/requirements.txt`, puis réentraîner.
- **Inscription au journal des décisions**, par le porteur du projet, des choix retenus.
