# Générateur Synthetic `smart-hospital-synthetic`

| | |
|---|---|
| **Version du générateur** | `1.0.0` (`GENERATOR_VERSION`, `simulator/synthetic.py`), indépendante de la version du simulateur (`0.10.0` ; le générateur est inchangé depuis le simulateur 0.6.0) (D125). Les anomalies de données du Scenario Engine (J2.5.2-D, D174) s'appliquent **hors** du générateur, à une copie de ses mesures (§ 18) |
| **Date** | 2026-12-21 (J2.4.3-D) ; générateur implémenté et calibré le 2026-12-20 (J2.4.3-A) |
| **Statut** | implémenté, calibré et intégré au simulateur (J2.4.3-A à C, validés) ; ce document est la **référence** du générateur (D131) |
| **Décisions** | D117 à D125 (section P de [`DECISION_LOG.md`](DECISION_LOG.md)) ; D126 à D130 pour la ligne de commande |
| **Mesures** | [`reports/J2.4.3_A_CALIBRATION.md`](../reports/J2.4.3_A_CALIBRATION.md) : rapport daté de la calibration, qui garde le détail des statistiques et des essais |
| **Utilisation** | [`simulateur.md`](simulateur.md), § 6 octies (options, manifeste, erreurs) |

> **Avertissement.** Les séries produites sont des **données de simulation logicielle, non cliniques**. Leurs paramètres sont calibrés sur des statistiques descriptives de `Numerics.csv` (53 patients, 481 s chacun) ou fixés comme valeurs de conception. Ce ne sont ni des mesures réelles, ni des normes physiologiques, ni des seuils cliniques, et elles ne doivent servir à aucune décision médicale ni à valider un algorithme clinique.

---

## 1. Objectif et périmètre

Le générateur produit, à 1 Hz, les quatre mesures du contrat 2.0.0 (HR, PULSE, RESP, SpO2) pour K patients synthétiques (1 ≤ K ≤ 499). Ses séries sont :
- **individuelles** : chaque patient a un profil propre, tiré une fois ;
- **cohérentes dans le temps** : variations progressives, corrélations entre paramètres, périodes de stabilité ; jamais de tirage indépendant d'un échantillon à l'autre ;
- **déterministes** : une même graine reproduit les mêmes séries.

Il sert à simuler davantage de patients que la source réelle, et à préparer de futurs scénarios contrôlés (paramètres imposés par le code, EX-SYN-14). **Hors périmètre** : valeurs manquantes ou aberrantes, déconnexions, artefacts (Scenario Engine, jalon ultérieur) ; validation clinique ; persistance des séries.

Le module `simulator/synthetic.py` est **autonome** : il ne lit aucun fichier (ni `data/raw`, ni référentiel), et ne connaît ni l'horloge, ni la vitesse, ni `run_id`, ni le publieur.

## 2. Différence entre Replay et Synthetic

| | Replay | Synthetic |
|---|---|---|
| Origine des mesures | lignes de `Numerics.csv` (BIDMC), copiées sans correction | générateur `smart-hospital-synthetic`, en mémoire |
| Patients | 53 (ou une sélection), `Patient_1` à `Patient_53` | K de 1 à 499, `Patient_1001` à `Patient_1499` |
| Appareils | `assignments.csv` : MON-001 à MON-053 | `MON-501` à `MON-999` |
| Lecture de `data/raw` | oui, avec contrôle du SHA-256 | **jamais** |
| Valeurs `null` | celles de la source (cellules vides) | jamais |
| Provenance dans le message | `source.kind = "replay"`, `dataset`, `file`, `line`, `time_s`, `sample_index` | `source.kind = "synthetic"`, `generator`, `generator_version` |
| `sequence` | rang du message de l'appareil (`ℓ × len_d + sample_index`) | `= simulation.tick` |
| Fin d'un passage | silence possible au-delà de l'enregistrement (D99) | aucun silence ; 481 ticks par passage ; la série continue au passage suivant |
| Reproductibilité | même source, même configuration | même graine, même K, même version du générateur, même version mineure de Python |

Les deux modes partagent l'ordonnanceur, le contrat 2.0.0, les topics, les arrêts et le manifeste ([`simulateur.md`](simulateur.md), § 3). Le mode **Hybrid** (J2.4.4, D134) place les mêmes `SyntheticStream` après les flux Replay dans le même ordonnanceur. Le générateur n'est pas modifié, et à graine égale les séries sont identiques en Hybrid et en Synthetic seul (T-SYN-04, T-HYB-04 ; [`simulateur.md`](simulateur.md), § 6 nonies).

## 3. Architecture du générateur

```
SyntheticGenerator(count=K, seed)          K patients, avancés ensemble
 └── SyntheticSeries(seed, k_s, profile)   un patient (k_s = 1..K)
      ├── identity     identity_for(k_s) → SyntheticIdentity (patient, appareil, affectation, chambre)
      ├── profile      draw_profile(seed, k_s) → SyntheticProfile (tiré une fois), ou profil imposé
      ├── rng profile  random.Random(derive_seed(seed, k_s, "profile"))   tirage du profil
      └── rng dynamics random.Random(derive_seed(seed, k_s, "dynamics"))  évolution à chaque tick
```

Dans le simulateur, chaque `SyntheticSeries` est enveloppée par un `SyntheticStream` (`simulator/replay.py`), qui l'avance d'un pas par tick et construit le message par `contract.build_synthetic_message` (D121, D122). Le générateur lui-même ignore la notion de passage.

## 4. Interface `SyntheticSeries`

```python
SyntheticSeries(seed, k_s, profile=None, population=DEFAULT_POPULATION)
```

| Élément | Rôle |
|---|---|
| `seed` | graine du run, entier de 0 à 2^53 − 1 (`validate_seed`) |
| `k_s` | indice du patient, entier de 1 à 499 (`validate_k_s`) |
| `profile` | `SyntheticProfile` imposé par le code ; `None` : profil tiré par `draw_profile(seed, k_s)` |
| `identity` | `SyntheticIdentity` du patient (§ 13) |
| `next_vitals()` | avance d'**un** tick (une seconde simulée) et rend `SyntheticVitals(hr, pulse, resp, spo2)`, quatre entiers |
| `tick` | nombre de ticks déjà générés, c'est-à-dire le tick du prochain échantillon |
| `regime` | régime appliqué au prochain échantillon : `"stable"` ou `"variation"` |
| `drift` | dérives courantes (HR, RESP, SpO2), pour le diagnostic et les tests |

Deux instances de même (graine, `k_s`, profil) produisent la même suite. Une nouvelle instance recommence la série depuis le début : il n'existe aucune reprise (D106).

## 5. Interface `SyntheticGenerator`

```python
SyntheticGenerator(count, seed, *, profiles=None, population=DEFAULT_POPULATION)
```

| Élément | Rôle |
|---|---|
| `count` | K, entier de 1 à 499 (`validate_count`) |
| `profiles` | dictionnaire `{k_s: SyntheticProfile}` des profils imposés ; un `k_s` absent du run est refusé |
| `series` | tuple des `SyntheticSeries`, dans l'ordre des `k_s` |
| `step()` | un échantillon par patient pour le tick courant : tuple de `(SyntheticIdentity, SyntheticVitals)`, dans l'ordre des `k_s` |
| `tick`, `count` | tick courant ; nombre de patients |
| `describe()` | description reproductible : `generator`, `generator_version`, `seed`, `patients_count`, `data_notice`, `patients` (identités et profils). Le simulateur la complète pour le bloc `synthetic` du manifeste (`seed_origin`, `seed_derivation`, `python_version`, `population`, `profile_source`, D123) |

Toute valeur invalide (graine, K, `k_s`, profil, paramètre) lève `SyntheticError` avant toute génération ; la ligne de commande la convertit en code 2.

Autres fonctions publiques : `draw_profile(seed, k_s)`, `identity_for(k_s)`, `derive_seed(seed, k_s, usage)`, `new_seed()`.

## 6. Génération des séries

Pour chaque patient, un **profil** est tiré une fois ; puis, à chaque tick, le générateur fait évoluer des composantes latentes :

| Composante | Évolution | Rôle |
|---|---|---|
| `c` | AR(1), coefficient φ_HR | composante cardiaque **commune** à HR et PULSE |
| `h`, `p` | AR(1), coefficients φ_HR et φ_PULSE | composantes propres à HR et à PULSE : elles abaissent leur corrélation à la seconde |
| `r` | AR(1), coefficient φ_RESP | composante propre à RESP ; RESP reçoit aussi une faible part de `c` |
| `s` | AR(1) lent, coefficient φ_SpO2 | SpO2, sans lien avec HR |
| `D_HR`, `D_RESP`, `D_SpO2` | Ornstein-Uhlenbeck discrétisé à 1 s, `a = 1 − 1/τ` | dérives lentes sur plusieurs minutes ; PULSE suit la dérive de HR |
| régime | « stable » (facteur 1) ou « variation » (facteur `variation_factor`), durée tirée uniformément à chaque changement | périodes de stabilité ; en variation, les innovations des composantes rapides sont amplifiées (pas la dérive) |

Sorties, arrondies à l'entier (arrondi de Python, au pair le plus proche) :

```
HR    = round(μ_HR + D_HR + c + h)
PULSE = round(μ_HR + δ + D_HR + c + p)
RESP  = round(μ_R + D_R + √w_R · σ_R · (c / σ_c) + r)
SpO2  = min(100, round(μ_S + D_S + s))
```

Bornes **techniques** seulement : aucune valeur négative, SpO2 ≤ 100, aucune valeur `null` (D118). Ce ne sont pas des bornes cliniques.

**Initialisation** : les composantes et les dérives sont tirées dans leur loi stationnaire, sans période de chauffe ; le régime initial est « variation » avec la probabilité de sa part moyenne du temps (environ 19 %).

## 7. Profils et lois de génération

Un profil (`SyntheticProfile`) fixe, pour un patient, les niveaux moyens, les écarts types, les coefficients AR(1), les parts de corrélation, les régimes et la dérive. Le profil d'un patient est tiré des lois de `PopulationParams`, figées pour la version 1.0.0 (D118) :

| Paramètre | Loi ou valeur (1.0.0) | Statut |
|---|---|---|
| μ HR | normale (90 ; 16) tronquée à [60 ; 125] | calibré |
| δ = μ PULSE − μ HR | normale (0 ; 0,8) tronquée à ±6 | calibré |
| σ HR (composantes rapides) | log-normale (médiane 1,25 ; paramètre 0,85) | calibré |
| φ HR | 0,97 | calibré |
| part commune HR/PULSE `w_c` | 0,28 | calibré |
| φ PULSE | 0,99 | calibré |
| μ RESP | normale (18 ; 3) tronquée à [10 ; 26] | calibré |
| σ RESP | log-normale (1,15 ; 0,6) | calibré |
| φ RESP | 0,995 | calibré |
| part cardiaque de RESP `w_R` | 0,1 | calibré |
| μ SpO2 | 101,5 − log-normale (3,6 ; 0,75) | calibré |
| σ SpO2 | log-normale (0,4 ; 0,45) | calibré |
| φ SpO2 | 0,99 | calibré |
| troncature des log-normales | ±2,5 écarts types | conception |
| régimes | stable 300 à 1 200 s ; variation 60 à 300 s ; facteur 2 | **conception** (non mesurable sur 481 s) |
| dérive | τ = 900 s ; amplitudes HR 1,5, RESP 0,5, SpO2 0,3 | **conception** (non mesurable sur 481 s) |

Un profil peut aussi être **construit par le code** (`SyntheticProfile(...)`) et imposé à un patient (`profile=` ou `profiles=`), pour un futur scénario contrôlé (EX-SYN-14). Le manifeste l'indique (`profile_source = "imposed"`). Aucune option de la ligne de commande ne le permet en J2.4.

## 8. Gestion des graines

- **Graine du run** : entier de 0 à 2^53 − 1 (`SEED_MAX`), exact dans tout analyseur JSON. Fournie par `--synthetic-seed`, ou tirée par `new_seed()` (module `secrets`) ; le simulateur l'enregistre alors dans le manifeste avec `seed_origin = "generated"` (D119, D128).
- **Graines dérivées** : chaque patient a deux générateurs `random.Random` indépendants, l'un pour le profil, l'autre pour la dynamique. Leur graine est `derive_seed(seed, k_s, usage)` : les 8 premiers octets, en entier non signé gros-boutiste, du SHA-256 de la chaîne ASCII `smart-hospital-synthetic/1/{usage}/{graine}/{k_s}`, avec `usage` = `profile` ou `dynamics`. Le `1` est la version du schéma de dérivation (`DERIVATION_SCHEME`). Exemple : `derive_seed(42, 1, "profile") = 6711866324177628739`.
- **Tirages portables** : les gaussiennes sont des sommes de 12 valeurs de `random()` moins 6 (loi d'Irwin-Hall, valeurs dans [−6, 6]), sans `random.gauss`. L'exponentielle des log-normales est calculée par une série de Taylor à nombre de termes fixe (`portable_exp`). Seules des opérations IEEE 754 exactes et la suite de `random()`, dont Python garantit la stabilité, interviennent.
- **Nombre de tirages constant** : 98 valeurs de `random()` à l'initialisation (`INIT_DRAWS`), 97 par tick (`DRAWS_PER_TICK`), quel que soit le régime. Un changement de régime ne décale donc jamais la suite des tirages.

## 9. Reproductibilité

**Promesse** (D119) : mêmes séries pour une **même version du générateur**, une **même graine**, un **même `k_s`** et un **même profil**, sur une **même version mineure de Python**. `run_id`, `message_id`, `replay_start` et `sent_time` n'en font pas partie : ils changent à chaque run, ce qui est voulu.

Pour reproduire un run du simulateur, il suffit de relire dans son manifeste `synthetic.seed`, `synthetic.patients_count`, `synthetic.generator_version` et `synthetic.python_version`, puis de relancer avec `--mode synthetic --synthetic-patients <K> --synthetic-seed <graine>`.

La portabilité entre plateformes est **probable**, par construction (§ 8), mais elle n'est **vérifiée** que sous Windows avec Python 3.12.7.

## 10. Stabilité des préfixes lorsque K augmente

La série du patient `k_s` ne dépend que de (graine, `k_s`, profil) : les patients 1 à 7 d'un run à K = 7 sont identiques aux patients 1 à 7 d'un run à K = 20 (`test_prefix_stability_when_count_grows`). Ajouter des patients ne modifie donc pas les patients existants.

## 11. Indépendance de l'ordre des patients

Les générateurs de chaque patient sont indépendants : avancer les patients dans un autre ordre, ou en avancer certains plus que d'autres, ne change aucune série (`test_patient_series_independent_of_other_patients_and_order`). Imposer un profil ne change pas non plus la suite `dynamics` du patient (`test_profile_and_dynamics_streams_are_independent`).

## 12. Indépendance du générateur aléatoire global

Le module n'utilise jamais l'état global de `random` : un appel à `random.seed()` ou à `random.random()` ailleurs dans le processus ne change aucune série (`test_independent_of_global_random_state`). `run_id` (UUID v4, `os.urandom`) et `new_seed()` (`secrets`) ne consomment pas non plus cet aléa.

## 13. Convention des identifiants Synthetic

| Élément | Formule (`identity_for(k_s)`) | Plage pour K = 499 |
|---|---|---|
| patient | `Patient_{1000 + k_s}` | `Patient_1001` à `Patient_1499` |
| appareil | `MON-{500 + k_s:03d}` | `MON-501` à `MON-999` (D94) |
| affectation | `ASG-S{k_s:03d}` | `ASG-S001` à `ASG-S499` |
| chambre | `ROOM-S{k_s:03d}` | `ROOM-S001` à `ROOM-S499` |

Ces identités sont **calculées en mémoire** et décrites dans le manifeste ; elles ne sont jamais écrites dans `data/` (D120). L'affectation et la chambre n'apparaissent pas dans les messages (le contrat 2.0.0 ne les contient pas). Avant un run, la ligne de commande vérifie qu'aucune n'existe déjà dans `devices.csv`, `assignments.csv` ou `rooms.csv`, espace par espace (D129, [`simulateur.md`](simulateur.md), § 6 octies). La limite de 499 vient de l'espace MON-501 à MON-999.

> Le répertoire `data/reference/synthetic/` ne contient **pas** ces identités : malgré son nom, il contient les référentiels fabriqués du **Replay** (MON-001 à MON-053).

## 14. Nombre de ticks par passage

Le générateur produit une série continue, sans fin. C'est l'ordonnanceur qui découpe le run en passages : en mode Synthetic, un passage dure **481 ticks** (`SYNTHETIC_TICKS_PER_LOOP`, `simulator/replay.py`, D121), la même durée qu'un passage de la source réelle. Avec `--loops N`, la série **continue** d'un passage à l'autre (le tick 481 est le 482e pas du générateur, et non une reprise du premier) ; `--max-ticks` plafonne le nombre de pas ; la boucle infinie (MQTT seulement) avance jusqu'à l'arrêt. Un run produit `481 × N` messages par appareil.

## 15. Calibration et limites statistiques

La calibration (J2.4.3-A) compare le générateur à `Numerics.csv` avec les mêmes définitions des deux côtés : fenêtres de 481 ticks, autocorrélation de rang 1, corrélations de Pearson, valeurs `null` ignorées. Côté Synthetic, l'échantillon compte 150 patients (3 graines × 50) et 1 050 fenêtres ; un second jeu de graines mesure la variabilité d'échantillonnage. `scripts/calibrate_synthetic.py` lit `Numerics.csv` en lecture seule ; le générateur, jamais.

| Cible | Bande retenue | Mesuré (deux jeux de graines) |
|---|---|---|
| autocorrélation HR à 1 s, p50 | 0,85 à 0,98 | 0,932 ; 0,933 |
| \|Δ HR\| à 1 s, p99 | ≤ 6 | 2 ; 3 |
| valeurs HR inchangées d'une seconde à l'autre | 50 % à 90 % | 68 % ; 65 % |
| écart type intra-patient HR, p50 | 1,0 à 2,5 | 1,45 ; 1,55 |
| corrélation des moyennes HR/PULSE | ≥ 0,95 | 0,995 ; 0,989 |
| corrélation intra-patient HR/PULSE | 0,2 à 0,8 | 0,457 ; 0,461 |
| corrélation intra-patient HR/RESP | 0,0 à 0,4 | 0,193 ; 0,192 |
| \|corrélation intra-patient HR/SpO2\| | < 0,15 | 0,012 ; 0,010 |
| SpO2 = 100 | 10 % à 40 % | 22,3 % ; 17,9 % |
| SpO2 ≥ 95 | 60 % à 95 % | 81,4 % ; 76,2 % |

Toutes les cibles sont atteintes. Les **écarts résiduels** connus (rapport de calibration, § 8) :
1. les données de référence sont courtes (53 patients de 481 s) : les cibles sont descriptives, et les régimes et la dérive ne sont pas mesurables ;
2. RESP et SpO2 avancent par paliers dans les données réelles ; le modèle continu arrondi donne 84 % de valeurs RESP inchangées (91 % dans la source) et une autocorrélation de 0,93 (0,955) ;
3. les sauts brusques de HR sont plus rares que dans la source (\|Δ\| p99 de 2 ou 3, contre 5) : le bruit gaussien borné n'a pas de queues épaisses ;
4. HR = PULSE la même seconde dans 22 % des cas, contre 35 % ;
5. les corrélations entre **moyennes** HR/RESP (0,17) et RESP/SpO2 (−0,35) de la source ne sont pas modélisées ;
6. aucune moyenne RESP sous 10 (troncature), alors que la source descend à 3,7 ; la moyenne SpO2 minimale est de 78 (source : 84,7) ;
7. la variabilité d'échantillonnage est sensible : la part de SpO2 à 100 passe de 22,3 % à 17,9 % d'un jeu de graines à l'autre ;
8. aucune valeur `null` ni RESP = 0 (220 lignes dans la source) : ces anomalies relèvent du futur Scenario Engine.

**Coût** : 3,99 µs par patient et par tick, soit 2,1 ms par tick à K = 499, très inférieur à la construction d'un message (environ 20 µs). En bout de chaîne (messages, sérialisation, publication JSONL), un tick à K = 499 coûte environ 26 ms ; au-delà d'une vitesse d'environ ×39, les ticks prennent du retard (mesure de J2.4.3-C).

**Règle de version** (D125) : toute modification d'une valeur produite pour une même (graine, `k_s`) incrémente au moins la version **mineure** du générateur. `test_golden_values` échoue sinon.

## 16. Tests disponibles

| Fichier | Tests | Contenu |
|---|---|---|
| `tests/test_synthetic.py` | 47 | générateur seul. `IdentityAndValidationTest` (6) : identités, plages, erreurs ; `SeedDerivationTest` (3) : formule, valeurs figées, usages ; `PortableDrawsTest` (4) : 12 uniformes par gaussienne, `portable_exp`, absence de `random.gauss` ; `ProfileTest` (7) : déterminisme, individualité, bornes, sérialisation, profils invalides ; `GenerationTest` (14) : bornes techniques, valeurs de référence figées, reproductibilité, préfixes, indépendances, tirages constants, réinitialisation, 5 000 ticks, aucun accès fichier ; `GeneratorTest` (3) : ordre, `describe()`, profils imposés ; `DynamicsTest` (10) : AR(1) et permutation, variabilité, corrélations, SpO2 près du plafond, régimes, amplification, dérive, profils imposés |
| `tests/test_synthetic_runner.py` | 27 | générateur dans l'ordonnanceur : messages, flux, passages, arrêts, manifeste |
| `tests/test_cli_synthetic.py` | 33 | ligne de commande : K, graines, incompatibilités, collisions, intégrité des référentiels, non-régression du Replay |

Les tests statistiques utilisent des graines fixes : ils sont déterministes. Correspondance avec les identifiants T-SYN : [`J2.4_PLAN_DE_TEST.md`](J2.4_PLAN_DE_TEST.md), § 3.4.

```powershell
.venv\Scripts\python -m unittest discover -s tests -p test_synthetic.py -v
```

## 17. Exemples d'utilisation

**Par la ligne de commande** (référence : [`simulateur.md`](simulateur.md), § 6 octies) :

```powershell
.venv\Scripts\python -m simulator --mode synthetic --synthetic-patients 7 --synthetic-seed 42 --max-ticks 5
```

**Par l'API Python**, sans ordonnanceur ni fichier (résultats observés le 2026-12-21, Python 3.12.7) :

```python
from simulator.synthetic import SyntheticGenerator, SyntheticSeries, derive_seed

series = SyntheticSeries(42, 1)
series.identity
# SyntheticIdentity(k_s=1, patient_id='Patient_1001', device_id='MON-501', assignment_id='ASG-S001', room_id='ROOM-S001')
series.next_vitals()
# SyntheticVitals(hr=64, pulse=63, resp=15, spo2=100)

generator = SyntheticGenerator(7, 42)
[(identity.device_id, vitals) for identity, vitals in generator.step()][:2]
# [('MON-501', SyntheticVitals(hr=64, pulse=63, resp=15, spo2=100)),
#  ('MON-502', SyntheticVitals(hr=112, pulse=112, resp=21, spo2=97))]

derive_seed(42, 1, "profile")
# 6711866324177628739
```

Les mêmes valeurs apparaissent au tick 0 du run de la ligne de commande ci-dessus (MON-501 : HR 64, PULSE 63, RESP 15, SpO2 100).

## 18. Limites et précautions d'interprétation

- **Données non cliniques** : les séries imitent quelques propriétés statistiques d'un petit jeu réel (§ 15). Elles ne représentent aucune population, aucune pathologie et aucun patient.
- **Pas d'anomalies** dans le générateur : aucune valeur manquante, aberrante ou bloquée ; aucun artefact de capteur. Un système testé avec ces seules séries n'est pas testé sur ces cas. Depuis J2.5.2-D (D174), le Scenario Engine injecte des valeurs absentes, des plateaux et des sauts sur une **copie** des mesures, entre le générateur et le message (`simulator/scenario_data.py`) : le générateur, ses tirages et sa reproductibilité sont inchangés.
- **Paramètres de conception** : régimes et dérive ne sont pas calibrés (§ 7) ; leurs effets sur des runs longs ne sont pas validés par des données.
- **Reproductibilité bornée** : même version du générateur, même version mineure de Python (§ 9).
- **Valeurs arrondies à l'entier** : comme les mesures de la source.
- **Débit** : au-delà d'une vitesse d'environ ×39 à K = 499, les ticks prennent du retard (§ 15).
