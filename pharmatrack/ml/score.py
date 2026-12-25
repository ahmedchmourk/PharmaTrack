"""Inférence distribuée : applique le Random Forest à la dernière minute de chaque camion."""
import io

import joblib
from pyspark.sql import Window
from pyspark.sql import functions as F

from ..common import lake
from ..processing.features import FEATURES
from ..processing.session import LAKE
from .train import MODEL_KEY


def score(spark, features) -> None:
    bundle = joblib.load(io.BytesIO(lake.read_bytes(lake.filesystem(), MODEL_KEY)))
    bundle["model"].n_jobs = 1
    shared = spark.sparkContext.broadcast(bundle)
    latest = Window.partitionBy("truck_id").orderBy(F.desc("ts"))
    rows = (features.withColumn("_r", F.row_number().over(latest)).where("_r = 1")
            .select("truck_id", "event_time", "lat", "lon", "trip_id", "destination", "hospital",
                    "product", "cargo_value_mad", "is_breach", *FEATURES).na.drop(subset=FEATURES))

    def predict(batches):
        b = shared.value
        for pdf in batches:
            pdf["score_risque"] = b["model"].predict_proba(pdf[b["features"]])[:, 1]
            pdf["seuil"] = b["threshold"]
            yield pdf

    schema = rows.withColumn("score_risque", F.lit(0.0)).withColumn("seuil", F.lit(0.0)).schema
    (rows.mapInPandas(predict, schema)
     .withColumn("a_risque", F.col("score_risque") >= F.col("seuil"))
     .withColumn("calcule_le", F.current_timestamp())
     .coalesce(1).write.mode("overwrite").parquet(f"{LAKE}/gold/predictions"))
