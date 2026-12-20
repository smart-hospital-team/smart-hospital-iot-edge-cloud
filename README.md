# Smart Hospital : plateforme intelligente de surveillance des patients

Architecture cible : **Simulateur IoT (Python) → Mosquitto MQTT → Edge Computing (Python) → Apache Kafka → Databricks**.

## État d'avancement

| Étape | Statut |
|---|---|
| Audit des sources BIDMC | terminé : `reports/` |
| Jalon 1 : référentiel métier synthétique | terminé |
| J2.1 : contrat JSON V1 des messages IoT | validé (2026-12-17) : `docs/contrat_json_v1.md` |
| J2.2 : simulateur IoT, mode Replay | implémenté et testé en JSONL : `docs/simulateur.md` |
| J2.3 : intégration avec Mosquitto (Docker, développement local) | validé (2026-12-18) : `docs/mosquitto.md` |
| J2.4.0 : cadrage de l'évolution du simulateur | terminé (2026-12-19 et 2026-12-20) : `docs/J2.4_*.md`, `reports/J2.4_*.md` |
| J2.4.1-A : contrat JSON 2.0.0 (Replay, Synthetic, Hybrid) | validé (2026-12-20) : `docs/contrat_json_v2.md` |
| J2.4.1-B : Replay Loop (passages, boucle infinie MQTT, arrêts, protection, verrou) | validé (2026-12-20 ; simulateur 0.4.0, tests d'intégration 15 sur 15, INF-04 réussi) : `docs/simulateur.md`, `reports/J2.4.1-B_VALIDATION_INTEGRATION.md` |
| J2.4.2 : sélection des patients Replay (`--replay-patients`, `--replay-patient-ids`) | implémenté (simulateur 0.5.0), 241 tests, en attente de validation : `docs/simulateur.md`, `reports/J2.4.2_CADRAGE.md` |
| Edge, Kafka, Databricks | non commencé |

## Arborescence

```
compose.yaml               Broker Mosquitto de développement local (docker compose)
infra/mosquitto/           Configuration de Mosquitto (mosquitto.conf)
data/raw/bidmc/            Sources originales, immuables (Numerics.csv, patients.csv ; Signals.parquet hors périmètre)
data/reference/synthetic/  Référentiels SYNTHÉTIQUES : rooms, devices, assignments (voir le README du dossier)
docs/DECISION_LOG.md       Journal des décisions (fait foi)
docs/contrat_json_v2.md    Contrat des messages IoT 2.0.0 (actif)
docs/contrat_json_v1.md    Contrat des messages IoT V1 (archivé)
docs/simulateur.md         Simulateur : usage, architecture, isolation des flux de test (consignes pour l'Edge)
docs/mosquitto.md          Broker MQTT : version et digest, configuration, sécurité, tests d'intégration
simulator/                 Code du simulateur (python -m simulator)
runs/                      Manifestes et sorties JSONL des runs (exclu de git)
schemas/                   JSON Schema Draft 2020-12 du contrat (fait foi)
reports/                   Rapports d'audit (historique) et proposition de schéma (historique)
scripts/                   Génération des référentiels synthétiques
tests/                     Contrôles automatisés (tests/integration/ : broker réel, désactivés par défaut)
```

## Commandes

Python ≥ 3.10. Environnement : `python -m venv .venv` puis `.venv/Scripts/python -m pip install -r requirements-dev.txt`.

```bash
# Régénérer les référentiels synthétiques (bibliothèque standard, sortie déterministe)
python scripts/generate_synthetic_reference.py

# Simulateur, essai JSONL sans réseau (défaut)
.venv/Scripts/python -m simulator --max-ticks 5

# Lancer tous les contrôles (jsonschema requis ; tests d'intégration ignorés)
.venv/Scripts/python -m unittest discover -s tests -v

# Broker MQTT local (Docker) et publication réelle, sous la racine de test
docker compose up -d --wait
.venv/Scripts/python -m simulator --output-mode mqtt --speed 10 --max-ticks 5

# Tests d'intégration avec le broker réel (Git Bash ; PowerShell : $env:SMART_HOSPITAL_MQTT_IT = "1")
SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest discover -s tests -p "test_mqtt_integration.py" -v
```

## Principes

- Les fichiers de `data/raw/` ne sont jamais modifiés. Leurs empreintes SHA-256 sont vérifiées par les tests.
- Aucune imputation ni correction des mesures physiologiques.
- Toute donnée fabriquée est rangée dans `data/reference/synthetic/` et marquée `is_synthetic = true`.
