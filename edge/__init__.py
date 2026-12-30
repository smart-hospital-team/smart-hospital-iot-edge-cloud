"""Edge minimal du projet Smart Hospital (J2.5.1, D150 à D160).

Sous-jalon A : validation technique d'un message MQTT reçu, sans réseau (MessageChecker).
    - décodage de la charge utile (UTF-8, JSON strict, clés uniques, objet) ;
    - version du contrat (2.0.0 seulement, D93) ;
    - validation par le schéma partagé schemas/vital_signs_v2.schema.json (Draft 2020-12, D150) ;
    - contrôle strict des motifs (sémantique ECMA-262 de fin de chaîne, D150) et des dates (D152) ;
    - cohérence entre le topic de production v2 et device_id (D92), identité UUIDv5 du message_id (D42).
Sous-jalon B : déduplication sur message_id et suivi des séquences par (run_id, device_id) (EdgeProcessor, D153),
sans délai d'attente ni perte déclarée, état en mémoire seulement.
Sous-jalon C : abonné MQTT réel (EdgeSubscriber, python -m edge), QoS 1, session persistante, sorties JSONL
locales et accusé MQTT après écriture durable (D154 à D160).

J2.5.2-C (D172) : instance de test (--instance test) : abonnement à la seule racine smart-hospital-test, identifiant
client et sorties propres, jamais de sortie vers Kafka ; rejeu hors ligne d'un fichier JSONL du simulateur
(edge/offline.py). L'instance de production, par défaut, est inchangée.

J2.5.3 (D177 à D180) : seconde barrière de vitesse (0.5.0) et sortie Kafka (Edge 0.6.0).

Le composant est séparé de simulator/ et n'en importe rien (D151). L'instance de test ne publie jamais
vers Kafka (D172). Il n'applique aucune règle physiologique (D149).
"""

EDGE_VERSION = "0.6.0"  # J2.5.3 : Edge -> Kafka (D178-D180) ; 0.5.0 : D177 ; 0.4.0 : J2.5.2-C ; 0.3.0 : J2.5.1-C
