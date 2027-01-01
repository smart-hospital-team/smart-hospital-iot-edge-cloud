"""Constantes de la spécification des features (docs/ml_features.md). Source unique pour pandas et PySpark.

Ce module n'importe rien d'autre que la bibliothèque standard : il peut être copié tel quel dans Databricks.
"""
FEATURE_SPEC_VERSION = "2.0.0"

# Signal court -> colonne Silver (contrat 2.0.0, vitals.*) ; l'ordre fixe l'ordre des features.
SIGNALS = {
    "hr": "hr_bpm",
    "pulse": "pulse_bpm",
    "resp": "resp_rpm",
    "spo2": "spo2_pct",
}

# Fenêtre évaluée : 30 s, pas de 10 s.
WINDOW_SECONDS = 30
SLIDE_SECONDS = 10
# Ligne de base du patient : les 270 s qui précèdent la fenêtre évaluée. Fenêtre de contexte = ligne de base +
# fenêtre évaluée = 300 s, qui se termine en même temps que la fenêtre évaluée (aucune latence ajoutée).
BASELINE_SECONDS = 270
CONTEXT_SECONDS = BASELINE_SECONDS + WINDOW_SECONDS

# Niveau et dynamique dans la fenêtre évaluée.
LEVEL_STATS = ("mean", "std", "min", "max", "slope")
# Écart à la ligne de base du patient : dev_mean = mean - base_mean, dev_min = min - base_mean,
# dev_max = max - base_mean, dev_std = std - base_std.
DEVIATION_STATS = ("dev_mean", "dev_min", "dev_max", "dev_std")

LEVEL_COLUMNS = tuple(f"{signal}_{stat}" for signal in SIGNALS for stat in LEVEL_STATS)
DEVIATION_COLUMNS = tuple(f"{signal}_{stat}" for signal in SIGNALS for stat in DEVIATION_STATS)
FEATURE_COLUMNS = LEVEL_COLUMNS + DEVIATION_COLUMNS          # entrées du modèle, dans cet ordre (36)

# Colonnes de contrôle et de contexte : publiées dans la table des features, mais pas entrées du modèle.
VALID_COLUMNS = tuple(f"n_valid_{signal}" for signal in SIGNALS)
BASE_VALID_COLUMNS = tuple(f"n_base_valid_{signal}" for signal in SIGNALS)
BASE_COLUMNS = tuple(f"{signal}_base_{stat}" for signal in SIGNALS for stat in ("mean", "std"))

GROUP_KEYS = ("run_id", "patient_id", "device_id")
TIME_COLUMN = "event_time"

MIN_ROWS = 24          # 80 % d'une fenêtre évaluée complète à 1 Hz
MAX_ROWS = 30          # au-delà : doublons non retirés en amont
MIN_VALID = 15         # 50 % de valeurs non nulles dans la fenêtre évaluée, pour chaque signal
MIN_BASE_VALID = 60    # 60 s de valeurs non nulles dans la ligne de base, pour chaque signal

OUTPUT_COLUMNS = ("anomaly_score", "is_anomaly")
