"""Simulateur IoT Smart Hospital : rejeu de Numerics.csv (BIDMC) selon le contrat JSON 2.0.0 (D89).

Couches (D60) :
    source     lecture et validation de Numerics.csv (aucune correction, aucune imputation)
    reference  affectations patient -> moniteur -> chambre (référentiels synthétiques)
    contract   construction des messages conformes à docs/contrat_json_v2.md (fonctions pures)
    manifest   manifeste de run (D54, D100), verrou de vivacité (D103)
    selection  sélection des patients Replay (J2.4.2, D108 à D113)
    publisher  publication : JSONL (essais) ou MQTT
    replay     orchestration des ticks : passages, boucle infinie, arrêts, protection (D97 à D105)
    cli        ligne de commande (python -m simulator)
"""

SIMULATOR_VERSION = "0.5.0"  # D115 : 0.5.0 sélection des patients (J2.4.2) ; 0.4.0 Replay Loop (J2.4.1-B) ;
                              # 0.3.0 contrat 2.0.0 ; 0.1.0 et 0.2.0 contrat V1
