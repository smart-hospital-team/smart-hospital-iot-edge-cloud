# Audit J2.1 : contrat JSON des messages IoT

| | |
|---|---|
| **Date de l'audit** | 2026-12-17 |
| **Statut** | **clos** : recommandations validées le 2026-12-17, enregistrées sous D41 à D58 dans [`docs/DECISION_LOG.md`](../docs/DECISION_LOG.md) |
| **Objet audité** | [`reports/proposition_schema_donnees.md`](proposition_schema_donnees.md), section 2 (proposition du 2026-12-16) |
| **Résultat** | [`docs/contrat_json_v1.md`](../docs/contrat_json_v1.md) et [`schemas/vital_signs_v1.schema.json`](../schemas/vital_signs_v1.schema.json) |
| **Méthode** | lecture seule ; vérifications sur `Numerics.csv`, dont l'empreinte SHA-256 est inchangée |

> Ce rapport conserve les constats tels qu'ils ont été établis pendant l'audit. Les sections 9 et 10 indiquent ce qui a été décidé et corrigé. Les identifiants H1 à H10 (décisions) et C1 à C11 (incohérences) sont propres à ce rapport.

---

## 1. État du contrat avant l'audit

- **Où se trouvait le contrat.** Il n'existait que dans `reports/proposition_schema_donnees.md`, § 2, avec le statut de proposition. Il n'y avait aucun autre document sur le simulateur ou l'architecture. Le brief citait `docs/audit_sources.md`, mais le fichier réel est `reports/audit_sources.md`.
- **Ce que le journal validait.** Il validait D10 à D14, D28 à D32, D35 et D36, ainsi que la liste des champs techniques (D29), mais **pas le contrat JSON dans son ensemble**.
- **Verdict.** La structure générale était bonne. Il y avait 4 incohérences bloquantes et plusieurs points à décider.

Vérifications faites sur les données :
- pour les 25 493 lignes, `source.line = 2 + (n−1)×481 + sample_index` ;
- le fichier ne contient aucun guillemet, donc une ligne physique correspond toujours à un enregistrement ;
- la clé (`patient_id`, `time_s`) est unique ;
- `jsonschema` et `paho-mqtt` ne sont pas installés.

## 2. Analyse champ par champ

| Champ | Signification | Utilité réelle | Provenance | V1 | Recommandation |
|---|---|---|---|---|---|
| `schema_version` | version du contrat | l'Edge choisit le schéma de validation ; prépare l'évolution vers Synthetic | TECHNIQUE | nécessaire | conserver |
| `message_type` | type de message | redondant avec le topic `/vitals`, mais distingue les types si Kafka les mélange plus tard | TECHNIQUE | facultatif | conserver (valeur constante) |
| `message_id` | identifiant unique | déduplication par l'Edge ; corrélation en aval | TECHNIQUE | nécessaire | conserver, en UUID v5 déterministe |
| `device_id` | moniteur émetteur | identifie l'émetteur, sert de clé de séquence, doit correspondre au topic | SYNTHÉTIQUE | nécessaire | conserver |
| `patient_id` | identifiant patient de la source | clé Kafka (D32), jointure avec le référentiel | ORIGINAL | nécessaire | conserver (pas encore acté dans le journal) |
| `event_time` | instant simulé | temps métier (fenêtres, watermarks) | SYNTHÉTIQUE | nécessaire | conserver, avec une formule corrigée |
| `sent_time` | instant réel d'émission | latence, retard | TECHNIQUE | nécessaire | conserver, avec une définition précisée |
| `sequence` | compteur par appareil et par run | pertes, désordre, doublons | TECHNIQUE | nécessaire | conserver : commence à 0, +1, sans trou |
| `vitals` | 4 mesures | cœur du message | ORIGINAL | nécessaire | conserver ; 4 clés toujours présentes |
| `source.dataset` | jeu de données | provenance (D23) | TECHNIQUE | nécessaire | conserver |
| `source.file` | fichier d'origine | provenance ; insuffisant pour identifier la version du fichier | TECHNIQUE | facultatif | conserver, avec le SHA-256 au niveau du run |
| `source.line` | ligne physique | retrouver directement la ligne | DÉRIVÉ | facultatif | conserver |
| `source.time_s` | `Time[s]` brut | traçabilité, −1 compris | ORIGINAL | nécessaire | conserver, valeur strictement originale |
| `source.sample_index` | rang de 0 à 480 | ordre (D14) et calcul de `event_time` | DÉRIVÉ | nécessaire | conserver |
| `replay.run_id` | identifiant d'exécution | délimite séquences et identifiants ; sépare les rejeux | TECHNIQUE | nécessaire | conserver, **à la racine**, en UUID v4 |
| `replay.loop` | numéro de boucle | aucune (D35) | TECHNIQUE | inutile | **supprimer** |
| `replay.speed` | facteur de vitesse | interprétation de l'écart entre `event_time` et `sent_time` | TECHNIQUE | facultatif | conserver si la vitesse est configurable |

## 3. Analyse détaillée

### A. Traçabilité

- **`source.line`** retrouve exactement la ligne (vérifié sur 100 % des lignes), mais seulement pour **cette version exacte** du fichier. Comme `data/raw/` n'est pas versionné, il faut aussi le SHA-256 du fichier au niveau du run.
- **`sample_index`** est nécessaire : `line` est une position physique, fragile en cas de retri, alors que `sample_index` est la position dans l'enregistrement du patient, sur laquelle reposent `event_time` et l'ordre des échantillons. La clé logique robuste reste (`patient_id`, `time_s`).
- **`time_s`** doit rester strictement original, −1 compris, et n'est jamais utilisé pour calculer `event_time`.

### B. Identifiants et doublons

- **UUID v4 ou v5 ?** Un UUID v4 est unique mais non reproductible : si l'application reconstruit un message, le doublon devient invisible. Un **UUID v5** calculé sur `run_id:device_id:sequence` donne toujours le même identifiant pour un même message logique, et il est disponible dans la bibliothèque standard.
- **Unicité** : elle découle de l'unicité du triplet, donc de celle de `run_id`.
- **Retransmission ou nouveau rejeu ?** Une retransmission QoS 1 garde le même contenu et les mêmes identifiants. Un nouveau rejeu a un nouveau `run_id` et une séquence qui repart à 0. L'Edge déduplique **à l'intérieur d'un run**, jamais sur la clé source. Le drapeau DUP de MQTT n'est pas une base fiable côté abonné.
- **`run_id`** identifie une exécution et délimite séquences et identifiants. Il concerne tous les modes, donc il doit être à la racine. Le format `run-20261216-100000` risque des collisions ; un UUID v4 est recommandé.
- **Déduplication** : sur `message_id`, ce qui revient au même que le triplet. La « déduplication côté Kafka » annoncée par la proposition est **inexacte**.

### C. Séquence et ordre

- `sequence` est un compteur monotone pour chaque couple (`run_id`, `device_id`) : il commence à 0 et augmente de 1, sans saut volontaire.
- Il est distinct de `sample_index`, bien que les deux soient égaux en V1. `sequence` concerne le transport dans tous les modes ; `sample_index` concerne la source en mode Replay. Leur égalité devient un test du simulateur.
- Détection côté Edge :
  - séquence supérieure à celle attendue : trou en attente ;
  - séquence inférieure et jamais vue : message en retard ou hors ordre ;
  - séquence déjà vue : doublon.
- **Limite** : la perte des derniers messages d'un appareil n'est pas détectable sans connaître le nombre de messages attendu.

### D. Temps

- `source.time_s` est relatif à la source. `event_time` est simulé et vaut `replay_start + sample_index × 1 s`. `sent_time` est l'heure réelle lue à la sérialisation.
- **La formule proposée était fausse** : `(loop × 481 + sample_index) × 1 s / speed`. `loop` est obsolète, et la division par `speed` compresse le temps, ce qui contredit D09.
- Avec la bonne formule, une vitesse supérieure à 1 met `event_time` dans le futur, ce qui gêne les watermarks.
- `sent_time` est celui du premier envoi, et il ne change pas en cas de retransmission.
- Pour éviter les confusions : un format UTC `Z` à la milliseconde imposé par un motif, et `event_time` documenté comme SYNTHÉTIQUE.

### E. Paramètres du rejeu

- `replay.loop` : à supprimer.
- `replay.speed` : à conserver si la vitesse est configurable.
- Les constantes du run (SHA-256 de la source, nombre attendu, `replay_start`, version) relèvent d'un **manifeste de run**, dont le canal n'existe pas encore.

## 4. Audit du JSON Schema d'origine

| Point | Constat |
|---|---|
| `replay.loop` obligatoire | contraire à D35 |
| `run_id` sous `replay` | mauvais emplacement ; aucun motif de format |
| `format: uuid` et `format: date-time` | **simples annotations** en Draft 2020-12 : ils ne sont pas vérifiés par défaut |
| `minimum: 0` et `maximum: 100` sur les mesures | ils rejetteraient une anomalie de la source (aucune ligne BIDMC n'est concernée aujourd'hui) |
| `sample_index` `maximum: 480` | fige la taille du jeu de données |
| `$id` relatif (`smart-hospital/vital_signs/1.0.0`) | devrait être un URI absolu |
| `schema_version` avec motif `^1\.\d+\.\d+$` | à fixer à `1.0.0` ; `\d` est à éviter (chiffres Unicode avec Python `re`) |
| `["integer", "null"]`, 4 clés obligatoires, `additionalProperties: false`, `time_s` sans borne, `line ≥ 2` | conformes |
| Rien n'empêche qu'un `null` soit changé en 0 | non exprimable dans le schéma : à couvrir par un test du simulateur |

## 5. Gestion des doublons et des absences

| Cas | Couverture |
|---|---|
| Retransmission QoS 1 | ✅ même `message_id` |
| Second rejeu | ✅ nouveau `run_id`, état de l'Edge tenu séparément pour chaque run |
| Valeur `null` | ✅ clé présente, valeur `null`, différente de 0 |
| Message entier absent | ⚠️ partiel : un trou de séquence est déclaré après un **délai de tolérance (paramètre Edge à décider)** ; la perte en fin de flux n'est pas détectée sans manifeste |
| Message en retard | ✅ ; le traitement d'un message arrivé après avoir été déclaré manquant est à décider dans l'Edge |
| Message hors ordre | ✅ ordre rétabli par `sequence` |

## 6. Incohérences relevées

| # | Incohérence | Gravité |
|---|---|---|
| C1 | `replay.loop` obligatoire alors que D35 prévoit un seul passage | bloquante |
| C2 | formule de `event_time` avec `loop` et division par `speed` | bloquante |
| C3 | `run_id` sous `replay`, avec un format exposé aux collisions | bloquante |
| C4 | `format` non vérifié en Draft 2020-12 | bloquante |
| C5 | D-S4 (boucle) remplacée par D35 | déjà levée (F3) |
| C6 | « déduplication côté Kafka » | documentaire |
| C7 | `patient_id` dans le message non acté dans le journal | à décider |
| C8 | bornes sur les mesures présentées à tort comme « ne filtrant pas » | à décider |
| C9 | définition ambiguë de `sent_time` en cas de retransmission | documentaire |
| C10 | `sample_index ≤ 480` et `source.dataset` fixé à `BIDMC`, incompatibles avec Synthetic | report (V1 acceptable) |
| C11 | le brief accepte « un nombre », le schéma impose `integer` | compatible (plus strict) |

## 7. Décisions qui étaient demandées

| ID | Question | Recommandation |
|---|---|---|
| H1 | `patient_id` dans le message ? | oui |
| H2 | génération de `message_id` ? | UUID v5 déterministe |
| H3 | format de `run_id` ? | UUID v4, à la racine |
| H4 | vitesse configurable ? | oui, `replay.speed` conservé ; jamais vers Kafka si la vitesse diffère de 1.0 |
| H5 | manifeste de run ? | oui, minimal |
| H6 | bornes sur les mesures ? | les retirer |
| H7 | `integer` ou `number` ? | `integer` |
| H8 | `source.line` ? | le conserver |
| H9 | politique de versionnement ? | version fixe ; tout ajout crée une nouvelle version |
| H10 | validateur ? | dépendance de test ou validation manuelle |

## 8. Autres constats (hors contrat)

- `data/raw/bidmc/` est exclu par `.gitignore` : sur un clone neuf, les sources sont absentes.
- `README.md` n'était pas commité.

---

## 9. Décisions validées (2026-12-17)

| Audit | Décision | Contenu |
|---|---|---|
| H1, C7 | **D41** | `patient_id` obligatoire |
| H2 | **D42** | `message_id` en UUID v5, espace de noms fixe `ec3d2514-05b8-5d48-a09c-852cf02c9cf1` |
| H3, C3 | **D43** | `run_id` en UUID v4, à la racine |
| C1 | **D44** | `replay.loop` supprimé |
| H4 | **D45** | `replay.speed` conservé ; tests accélérés isolés, jamais vers Kafka |
| C2 | **D46** | `event_time = replay_start + sample_index s` |
| C9 | **D47** | `sent_time` lu à la sérialisation, identique en cas de retransmission |
| § C | **D48**, **D49** | `sequence` commence à 0 et augmente de 1 ; en V1, `sequence == sample_index` |
| H6, H7, C8 | **D50** | 4 mesures obligatoires, `integer \| null`, sans borne |
| H8 | **D51** | `source.line` conservé |
| C4 | **D52** | expressions régulières en plus de `format` |
| H9 | **D53** | `schema_version` fixé à `1.0.0`, politique de versionnement |
| H5 | **D54**, **D55** | manifeste minimal, accessible à l'Edge ; transport à concevoir |
| C6 | **D56** | Kafka ne déduplique pas ; la déduplication revient à l'Edge |
| § 6 de l'audit | **D57** | structure V1 complète |
| n/a | **D58** | `docs/contrat_json_v1.md` et le schéma remplacent la proposition § 2 |
| H10 | non tranchée | le validateur du simulateur et de l'Edge sera choisi à l'implémentation. Les tests documentaires utilisent un contrôle minimal écrit avec la bibliothèque standard (§ 10) |

## 10. Corrections apportées

| # | Correction | Où |
|---|---|---|
| C1 | `replay.loop` retiré du schéma et du dictionnaire | schéma, contrat § 3 |
| C2 | formule de `event_time` corrigée | contrat § 5.3 |
| C3 | `run_id` placé à la racine, motif UUID v4 | schéma, contrat § 4.1 |
| C4 | motifs ajoutés pour les UUID et les horodatages, avec `[0-9]` au lieu de `\d` | schéma, contrat § 11 |
| C6 | responsabilité de la déduplication précisée | contrat § 12.1, D56 |
| C8 | bornes retirées des mesures | schéma, D50 |
| C9 | définition de `sent_time` précisée | contrat § 5.4, D47 |
| C10 | `maximum: 480` retiré ; `source` fixé à BIDMC en V1, avec une évolution prévue | schéma, contrat § 14 |
| Schéma | `$id` absolu `urn:smart-hospital:schema:vital-signs:1.0.0` ; `schema_version` fixé à `"1.0.0"` | schéma |

Tests associés : `tests/test_contract_v1.py`. Ils vérifient que le schéma est conforme aux décisions, que la copie du schéma dans le document est identique au fichier, que les exemples sont valides, que l'espace de noms et les vecteurs UUID v5 sont reproductibles, et que les mesures des 25 493 lignes sources sont toutes acceptées.
