"""Features par fenêtre glissante, en PySpark (docs/ml_features.md, § 3 à § 5). Implémentation pour Databricks.

Une seule agrégation sur F.window(event_time, "300 seconds", "10 seconds") : les 30 dernières secondes de chaque
fenêtre de contexte forment la fenêtre évaluée, les 270 premières la ligne de base du patient. Seuls des agrégats
standards sont utilisés (aucun lag/lead, aucun état personnalisé) : le code fonctionne en batch comme en Structured
Streaming. En streaming, appliquer le watermark avant l'appel, par exemple
silver.withWatermark("event_time", "1 minute").

Dépendances : pyspark et ml/spec.py (bibliothèque standard seulement). Les deux fichiers peuvent être copiés tels
quels dans un workspace Databricks.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

try:                                    # paquet ml/ du dépôt
    from ml.spec import (BASE_COLUMNS, BASE_VALID_COLUMNS, CONTEXT_SECONDS, FEATURE_COLUMNS, GROUP_KEYS, MAX_ROWS,
                         MIN_BASE_VALID, MIN_ROWS, MIN_VALID, OUTPUT_COLUMNS, SIGNALS, SLIDE_SECONDS, TIME_COLUMN,
                         VALID_COLUMNS, WINDOW_SECONDS)
except ImportError:                     # spec.py copié à côté de ce fichier
    from spec import (BASE_COLUMNS, BASE_VALID_COLUMNS, CONTEXT_SECONDS, FEATURE_COLUMNS, GROUP_KEYS, MAX_ROWS,
                      MIN_BASE_VALID, MIN_ROWS, MIN_VALID, OUTPUT_COLUMNS, SIGNALS, SLIDE_SECONDS, TIME_COLUMN,
                      VALID_COLUMNS, WINDOW_SECONDS)

# Vrai pour une mesure de la fenêtre évaluée (les WINDOW_SECONDS dernières secondes de la fenêtre de contexte).
_IN_WINDOW = (F.col(TIME_COLUMN).cast("double")
              >= F.col("window.end").cast("double") - F.lit(float(WINDOW_SECONDS)))


def _signal_aggregates(signal: str, column: str) -> list[Column]:
    x_all = F.col(column).cast("double")
    x = F.when(_IN_WINDOW, x_all)
    b = F.when(~_IN_WINDOW, x_all)
    t_valid = F.when(x.isNotNull(), F.col(TIME_COLUMN).cast("double"))
    var_t = F.var_samp(t_valid)
    return [
        F.count(x).alias(f"n_valid_{signal}"),
        F.avg(x).alias(f"{signal}_mean"),
        F.stddev_samp(x).alias(f"{signal}_std"),
        F.min(x).alias(f"{signal}_min"),
        F.max(x).alias(f"{signal}_max"),
        F.when(var_t > 0, F.covar_samp(t_valid, x) / var_t).alias(f"{signal}_slope"),
        F.count(b).alias(f"n_base_valid_{signal}"),
        F.avg(b).alias(f"{signal}_base_mean"),
        F.stddev_samp(b).alias(f"{signal}_base_std"),
    ]


def build_window_features(silver: DataFrame) -> DataFrame:
    """Une ligne par fenêtre évaluée : clé, bornes, contrôles, ligne de base, 36 features et `eligible`."""
    aggregates = [F.count(F.when(_IN_WINDOW, F.lit(1))).alias("n_rows")]
    for signal, column in SIGNALS.items():
        aggregates += _signal_aggregates(signal, column)
    # La fenêtre est calculée avant le regroupement : chaque mesure est dupliquée dans ses 30 fenêtres de contexte,
    # et les agrégats peuvent comparer event_time à window.end.
    windowed = silver.withColumn("window",
                                 F.window(TIME_COLUMN, f"{CONTEXT_SECONDS} seconds", f"{SLIDE_SECONDS} seconds"))
    features = windowed.groupBy(*GROUP_KEYS, "window").agg(*aggregates).where(F.col("n_rows") > 0)

    for signal in SIGNALS:
        for stat in ("mean", "min", "max"):
            features = features.withColumn(f"{signal}_dev_{stat}",
                                           F.col(f"{signal}_{stat}") - F.col(f"{signal}_base_mean"))
        features = features.withColumn(f"{signal}_dev_std", F.col(f"{signal}_std") - F.col(f"{signal}_base_std"))

    eligible = F.col("n_rows").between(MIN_ROWS, MAX_ROWS)
    for column in VALID_COLUMNS:
        eligible = eligible & (F.col(column) >= MIN_VALID)
    for column in BASE_VALID_COLUMNS:
        eligible = eligible & (F.col(column) >= MIN_BASE_VALID)
    for column in FEATURE_COLUMNS:
        eligible = eligible & F.col(column).isNotNull()

    return features.select(
        *GROUP_KEYS,
        (F.col("window.end") - F.expr(f"INTERVAL {WINDOW_SECONDS} SECONDS")).alias("window_start"),
        F.col("window.end").alias("window_end"),
        "n_rows", *VALID_COLUMNS, *BASE_VALID_COLUMNS, *BASE_COLUMNS, *FEATURE_COLUMNS,
        F.coalesce(eligible, F.lit(False)).alias("eligible"),
    )


def add_rule_columns(features: DataFrame) -> DataFrame:
    """Ajoute les colonnes de la couche de règles NEWS2 (ml/rules.py, RULE_COLUMNS), même sémantique qu'en pandas."""
    try:
        from ml.rules import BANDS, RED_SCORE
    except ImportError:
        from rules import BANDS, RED_SCORE

    complete = F.col("n_rows").between(MIN_ROWS, MAX_ROWS)
    out = features
    for signal, spec in BANDS.items():
        x = F.col(spec["column"])
        score = None
        for upper, value in spec["bands"]:
            score = F.when(x <= upper, value) if score is None else score.when(x <= upper, value)
        score = score.otherwise(spec["above"])
        usable = complete & (F.col(f"n_valid_{signal}") >= MIN_VALID) & x.isNotNull()
        out = out.withColumn(f"news2_{signal}", F.when(usable, score).cast("long"))
    scores = [F.col(f"news2_{s}") for s in BANDS]
    evaluated = F.greatest(*[s.isNotNull() for s in scores])
    red = [F.coalesce(s == RED_SCORE, F.lit(False)) for s in scores]
    partial = scores[0]
    for s in scores[1:]:
        partial = partial + s                       # null si l'un manque
    names = F.concat_ws(",", *[F.when(r, F.lit(s)) for r, s in zip(red, BANDS)])
    return (out
            .withColumn("news2_partial", partial)
            .withColumn("rule_alert", F.when(evaluated, F.greatest(*red)))
            .withColumn("rule_signals", F.when(evaluated, names)))


def score_windows(spark, features: DataFrame, model_uri: str, *, model_name: str = "vitals_anomaly",
                  model_version: str = "unknown", env_manager: str = "local") -> DataFrame:
    """Ajoute anomaly_score, is_anomaly et la traçabilité (§ 6). Les fenêtres non éligibles restent à null."""
    import mlflow

    score = mlflow.pyfunc.spark_udf(spark, model_uri, result_type="anomaly_score double, is_anomaly boolean",
                                    env_manager=env_manager)
    # Spark évalue l'UDF sur toutes les lignes, même sous F.when : une feature nulle (fenêtre non éligible) ferait
    # échouer la conversion du booléen. Les null sont donc remplacés par 0 à l'entrée de l'UDF seulement ; le
    # résultat de ces lignes est ensuite écarté par F.when. Une fenêtre éligible n'a aucune feature nulle.
    inputs = [F.coalesce(F.col(c), F.lit(0.0)) for c in FEATURE_COLUMNS]
    prediction = F.when(F.col("eligible"), score(*inputs))
    return (features
            .withColumn("_prediction", prediction)
            .select("*", *[F.col(f"_prediction.{c}").alias(c) for c in OUTPUT_COLUMNS])
            .drop("_prediction")
            .withColumn("model_name", F.lit(model_name))
            .withColumn("model_version", F.lit(model_version))
            .withColumn("scored_at", F.current_timestamp()))
