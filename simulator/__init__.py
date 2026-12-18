"""Simulateur IoT Smart Hospital : rejeu de Numerics.csv (BIDMC) selon le contrat JSON V1.

Couches (D60) :
    source     lecture et validation de Numerics.csv (aucune correction, aucune imputation)
    reference  affectations patient -> moniteur -> chambre (référentiels synthétiques)
    contract   construction des messages conformes à docs/contrat_json_v1.md (fonctions pures)
    manifest   manifeste de run (D54)
    publisher  publication : JSONL (essais) ou MQTT
    replay     orchestration des tops à 1 Hz pour les 53 flux
    cli        ligne de commande (python -m simulator)
"""

SIMULATOR_VERSION = "0.2.0"
