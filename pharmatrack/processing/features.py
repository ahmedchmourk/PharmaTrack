"""Variables et cible du modèle.

Règle anti-fuite : une variable à l'instant t n'utilise que [t − 1 h, t] ; la
cible n'utilise que ]t, t + 2 h]. Les deux fenêtres ne se recouvrent jamais.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ..common.config import HORIZON_S, TEMP_MAX

FEATURES = [
    "temp_mean", "temp_max", "temp_std", "temp_mean_15m", "temp_mean_60m", "temp_max_60m",
    "temp_var_60m", "temp_delta_15m", "temp_delta_60m", "temp_std_30m",
    "vibration_mean", "vibration_15m", "vibration_60m", "vibration_delta_60m",
    "humidity_mean", "door_ratio_30m", "speed_kmh", "hour_sin", "hour_cos",
    "fridge_age_years", "days_since_maintenance",
]


def build_features(silver: DataFrame) -> DataFrame:
    df = silver.withColumn("ts", F.col("event_time").cast("long"))
    w = Window.partitionBy("truck_id").orderBy("ts")
    past = {m: w.rangeBetween(-(m * 60 - 1), 0) for m in (15, 30, 60)}
    future = w.rangeBetween(1, HORIZON_S)
    hour = F.hour("event_time") + F.minute("event_time") / 60
    return (
        df
        .withColumn("temp_mean_15m", F.avg("temp_mean").over(past[15]))
        .withColumn("temp_mean_60m", F.avg("temp_mean").over(past[60]))
        .withColumn("temp_max_60m", F.max("temp_max").over(past[60]))
        .withColumn("temp_var_60m", F.coalesce(F.var_pop("temp_mean").over(past[60]), F.lit(0.0)))
        .withColumn("temp_delta_15m", F.col("temp_mean") - F.first("temp_mean").over(past[15]))
        .withColumn("temp_delta_60m", F.col("temp_mean") - F.first("temp_mean").over(past[60]))
        .withColumn("temp_std_30m", F.avg("temp_std").over(past[30]))
        .withColumn("vibration_15m", F.avg("vibration_mean").over(past[15]))
        .withColumn("vibration_60m", F.avg("vibration_mean").over(past[60]))
        .withColumn("vibration_delta_60m", F.col("vibration_mean") - F.first("vibration_mean").over(past[60]))
        .withColumn("door_ratio_30m", F.avg("door_open_ratio").over(past[30]))
        .withColumn("hour_sin", F.sin(hour / 24 * 2 * F.pi()))
        .withColumn("hour_cos", F.cos(hour / 24 * 2 * F.pi()))
        # Cible : NULL tant que les 2 h suivantes ne sont pas (presque) entièrement observées
        .withColumn("_seen", F.count("*").over(future))
        .withColumn("_last", F.max("ts").over(future))
        .withColumn("_max", F.max("temp_max").over(future))
        .withColumn("label", F.when((F.col("_seen") >= 100) & (F.col("_last") >= F.col("ts") + HORIZON_S - 300),
                                    (F.col("_max") > TEMP_MAX).cast("int")))
        .select("event_id", "truck_id", "event_time", "ts", *FEATURES, "is_breach", "label",
                "lat", "lon", "trip_id", "destination", "hospital", "product", "cargo_value_mad",
                "event_date")
    )
