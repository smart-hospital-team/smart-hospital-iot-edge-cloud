# Rapport d'entraînement du modèle de détection d'anomalies

Généré le 2027-01-01T12:12:09+00:00 par `python -m ml.train` (ml 0.2.0, spécification des features 2.0.0).

> Anomalies d'évaluation **injectées** (valeurs de conception de test, non cliniques). Le seuil est **statistique** : il vise un taux d'alerte sur des données d'origine, et n'a aucune valeur clinique.

## Données

- Source : `data\raw\bidmc\Numerics.csv` (SHA-256 `0f68a409b9ed…`)
- Fenêtres évaluées de 30 s, pas de 10 s ; ligne de base du patient : les 270 s précédentes, 60 s valides au moins ; 36 features
- Fenêtres : 2100 éligibles sur 2703
- Patients : 38 en entraînement, 10 en test, 5 atypiques (mis à part, contrôle naturel)
- Test : Patient_5, Patient_11, Patient_24, Patient_27, Patient_34, Patient_37, Patient_38, Patient_42, Patient_51, Patient_53
- Atypiques : Patient_13, Patient_21, Patient_25, Patient_32, Patient_49
- Fenêtres d'entraînement : 1512 (sans étiquette)
- Seuil : quantile 0.98 des scores hors échantillon d'une validation croisée à 5 plis par patient, sur les patients d'entraînement
- Règles : NEWS2, Royal College of Physicians (2017), chart 1, paramètres HR, RESP et SpO2 (échelle 1) (version 1.0.0), alerte si un paramètre vaut 3 points. Plages publiées, **non validées cliniquement pour ce projet** (D39)

## Résultats sur le jeu de test (graine 42)

| Modèle | Seuil | Alertes sur données d'origine | Précision | Rappel | F1 | ROC-AUC | PR-AUC |
|---|---|---|---|---|---|---|---|
| Isolation Forest (modèle livré) | 0.5688 | 0.8 % | 98.8 % | 32.5 % | 48.9 % | 0.896 | 0.946 |
| score z robuste (référence) | 25.7412 | 0.8 % | 99.0 % | 38.9 % | 55.8 % | 0.895 | 0.954 |
| règles NEWS2 | — | 0.2 % | 99.7 % | 41.6 % | 58.7 % | — | — |
| modèle OU règles | — | 1.0 % | 99.2 % | 64.5 % | 78.2 % | — | — |

Fenêtres de test : 400 d'origine (négatives), 787 d'épisodes injectés (positives). La précision dépend de ce rapport. Les règles donnent une alerte oui ou non, sans score : ROC-AUC et PR-AUC ne s'appliquent pas.

## Par type d'anomalie (test, rappel par épisode)

| Type | Famille | Catalogue | Injection | Isolation Forest : fenêtres | Isolation Forest : épisodes | ROC-AUC | Règles NEWS2 : épisodes | Modèle OU règles : épisodes |
|---|---|---|---|---|---|---|---|---|
| apnea | physiological | P-03 | RESP = 0 pendant 60 s | 15.6 % | 35.0 % (20) | 0.953 | 100.0 % | 100.0 % |
| bradycardia | physiological | P-01 | HR et PULSE - 30 bpm | 57.4 % | 100.0 % (20) | 0.992 | 5.0 % | 100.0 % |
| desaturation | physiological | P-02 | SpO2 - 8 points | 20.7 % | 40.0 % (20) | 0.939 | 75.0 % | 85.0 % |
| freeze | technical | Q-03 | les 4 signaux figés pendant 60 s | 0.0 % | 0.0 % (20) | 0.529 | 5.0 % | 5.0 % |
| spike | technical | Q-04 | HR + 30 bpm pendant 3 s | 3.6 % | 10.0 % (20) | 0.939 | 0.0 % | 10.0 % |
| tachycardia | physiological | P-01 | HR et PULSE + 35 bpm | 100.0 % | 100.0 % (20) | 0.999 | 35.0 % | 100.0 % |
| tachypnea | physiological | P-04 | RESP + 14 /min | 16.1 % | 30.0 % (20) | 0.947 | 100.0 % | 100.0 % |

## Stabilité sur 5 graines (42, 43, 44, 45, 46)

Chaque graine change la séparation des patients, les épisodes injectés et la forêt.

| Métrique | Isolation Forest : moyenne ± écart type (min – max) | z robuste | règles NEWS2 | modèle OU règles |
|---|---|---|---|---|
| Alertes sur données d'origine | 1.4 % ± 1.2 (0.0 % – 3.0 %) | 3.0 % ± 2.5 | 0.7 % ± 0.9 | 1.8 % ± 1.3 |
| Précision | 97.9 % ± 1.6 (95.7 % – 100.0 %) | 93.8 % ± 9.2 | 99.3 % ± 1.0 | 98.6 % ± 0.9 |
| Rappel (fenêtres) | 32.5 % ± 3.7 (26.1 % – 35.0 %) | 42.4 % ± 19.7 | 44.3 % ± 2.7 | 66.6 % ± 3.6 |
| F1 | 48.7 % ± 4.2 (41.4 % – 51.6 %) | 56.5 % ± 22.9 | 61.2 % ± 2.4 | 79.4 % ± 2.3 |
| ROC-AUC | 0.901 ± 0.020 (0.886 – 0.935) | 0.881 ± 0.045 | — | — |
| Rappel (épisodes physiologiques) | 60.8 % ± 4.0 (56.0 % – 67.0 %) | 70.4 % ± 17.2 | 62.4 % ± 3.0 | 96.8 % ± 1.5 |
| Fenêtres atypiques signalées | 2.8 % ± 1.9 (0.0 % – 4.8 %) | 1.2 % ± 0.4 | 55.2 % ± 0.0 | 55.9 % ± 0.5 |

## Contrôle naturel : Patient_13

Condition : resp_rpm == 0 sur au moins 15 s de la fenêtre. Patient jamais vu à l'entraînement.

- Fenêtres dans l'épisode : 18, signalées : 0.0 %
- Autres fenêtres éligibles : 11, signalées : 0.0 %

## Contrôle naturel : enregistrements atypiques

Anormaux sur toute leur durée selon l'audit des sources (relevé descriptif, sans diagnostic). Jamais vus à l'entraînement ni au calcul du seuil.

| Patient | Relevé de l'audit | Fenêtres | Isolation Forest | Règles NEWS2 | Modèle OU règles |
|---|---|---|---|---|---|
| Patient_13 | RESP nulle (220 s) ou absente (146 s) sur 481 s ; capteur défaillant probable (§ 7.3) | 29 | 0.0 % | 75.9 % | 75.9 % |
| Patient_21 | HR au-dessus de 120 bpm pendant 446 s sur 481 (§ 7.5) | 40 | 0.0 % | 0.0 % | 0.0 % |
| Patient_25 | HR au-dessus de 120 bpm pendant 455 s sur 481 (§ 7.5) | 39 | 0.0 % | 0.0 % | 0.0 % |
| Patient_32 | SpO2 entre 83 et 87 % pendant 481 s sur 481 (§ 7.4) | 40 | 0.0 % | 100.0 % | 100.0 % |
| Patient_49 | SpO2 entre 84 et 88 % pendant 481 s sur 481 (§ 7.4) | 40 | 0.0 % | 100.0 % | 100.0 % |

## Taux d'alerte par patient de test (fenêtres d'origine)

| Patient | Fenêtres signalées |
|---|---|
| Patient_38 | 7.5 % |
| Patient_11 | 0.0 % |
| Patient_24 | 0.0 % |
| Patient_27 | 0.0 % |
| Patient_34 | 0.0 % |
| Patient_37 | 0.0 % |
| Patient_42 | 0.0 % |
| Patient_5 | 0.0 % |
| Patient_51 | 0.0 % |
| Patient_53 | 0.0 % |

## Versions

- scikit-learn 1.10.0
- pandas 2.3.3
- numpy 2.3.5
- joblib 1.6.0
- mlflow 3.19.0
