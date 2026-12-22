"""Simulateur IoT Smart Hospital : rejeu de Numerics.csv (BIDMC), génération synthétique, ou les deux dans le même
run (Hybrid), selon le contrat JSON 2.0.0 (D89).

Couches (D60) :
    source     lecture et validation de Numerics.csv (aucune correction, aucune imputation)
    reference  affectations patient -> moniteur -> chambre (référentiels synthétiques) ; collisions (D129)
    contract   construction des messages conformes à docs/contrat_json_v2.md (fonctions pures)
    manifest   manifeste de run (D54, D100), verrou de vivacité (D103)
    selection  sélection des patients Replay (J2.4.2, D108 à D113)
    synthetic  générateur Synthetic smart-hospital-synthetic (J2.4.3, D118 à D120 ; docs/generateur_synthetic.md)
    publisher  publication : JSONL (essais) ou MQTT
    scenario   Scenario Engine (J2.5.2-A et B, D161 à D169) : définition, validation, dérivation SHA-256,
               compteurs, vérité terrain
    scenario_publisher  décorateur du Publisher : injections techniques drop, duplicate, delay, reorder, alter
    replay     orchestration des ticks : flux Replay, Synthetic ou les deux (D121, D134), passages, boucle infinie,
               arrêts, protection (D97 à D105)
    cli        ligne de commande (python -m simulator)
"""

SIMULATOR_VERSION = "0.10.0"  # J2.5.2-D : 0.10.0 anomalies de données Synthetic (D174, règle D115) ;
                              # J2.5.2-B : 0.9.0 injections techniques (D167, règle D115) ;
                              # J2.5.2-A : 0.8.0 Scenario Engine minimal (D161) ;
                              # J2.4.4-D : 0.7.0 mode Hybrid (règle D115) ; D125 : 0.6.0 mode Synthetic (J2.4.3) ;
                              # D115 : 0.5.0 sélection des patients (J2.4.2) ; 0.4.0 Replay Loop (J2.4.1-B) ;
                              # 0.3.0 contrat 2.0.0 ; 0.1.0 et 0.2.0 contrat V1
