"""Constantes de l'Edge (J2.5.1-A, J2.5.1-B). Aucune n'est importée de simulator/ (D151)."""
from __future__ import annotations

import uuid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_PATH = PROJECT_ROOT / "schemas" / "vital_signs_v2.schema.json"   # schéma partagé, jamais copié (D150)

SUPPORTED_SCHEMA_VERSION = "2.0.0"           # D93 : toute autre version est rejetée, 1.0.0 comprise

PRODUCTION_TOPIC_ROOT = "smart-hospital"     # D72, D92
TEST_TOPIC_ROOT = "smart-hospital-test"      # D69, D72, D146 : jamais accepté par l'instance de production
TOPIC_VERSION_SEGMENT = "v2"                 # D92 : segment de version = version majeure du contrat

# J2.5.2-C (D70 point 4, D172) : deux instances, jamais mélangées. L'instance de production est celle de J2.5.1,
# inchangée. L'instance de test ne lit que la racine de test, écrit dans ses propres sorties et n'a aucune sortie
# vers Kafka.
INSTANCE_PRODUCTION = "production"
INSTANCE_TEST = "test"
INSTANCES = (INSTANCE_PRODUCTION, INSTANCE_TEST)

# D42 : message_id = uuid5(NAMESPACE_MESSAGE_ID, "{run_id}:{device_id}:{sequence}") ; valeur recopiée du contrat
# 2.0.0, § 5 (= uuid5(NAMESPACE_URL, "urn:smart-hospital:message-id")), et non importée du simulateur.
NAMESPACE_MESSAGE_ID = uuid.UUID("ec3d2514-05b8-5d48-a09c-852cf02c9cf1")

# D153 : paramètres du suivi, configurables par EdgeProcessor.
DEFAULT_DUPLICATE_WINDOW = 256    # messages dont les octets sont retenus par contexte, pour comparer les doublons
DEFAULT_LATE_THRESHOLD_MS = None  # seuil de latence de late_message : désactivé tant qu'E-Q17 n'est pas tranché
