"""Orchestration batch : ERP -> Silver -> Features -> KPI -> modèle -> prédictions.

Premier passage complet, puis passages incrémentaux (hier et aujourd'hui)
toutes les PIPELINE_INTERVAL_S secondes. `--once` : un seul passage.
"""
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from ..common import config as c, lake
from ..ml import score as scoring, train as training
from . import features, gold_kpi, silver
from .session import LAKE, get_spark

log = c.get_logger("pipeline")


def run(spark, fs, full: bool, retrain: bool) -> dict:
    timings, today = {}, datetime.now(timezone.utc).date()
    since = None if full else str(today - timedelta(days=1))
    context = None if full else str(today - timedelta(days=2))   # contexte des fenêtres glissantes

    def timed(name, action):
        t0 = time.time()
        action()
        timings[name] = round(time.time() - t0, 2)
        log.info("%-9s %6.1f s", name, timings[name])

    def read_silver():
        df = spark.read.parquet(f"{LAKE}/silver/telemetry")
        return df.where(F.col("event_date") >= context) if context else df

    def write_features():
        df = features.build_features(read_silver())
        if since:
            df = df.where(F.col("event_date") >= since)
        df.repartition("event_date").write.mode("overwrite").partitionBy("event_date") \
            .parquet(f"{LAKE}/gold/features")

    def predict():
        recent = spark.read.parquet(f"{LAKE}/gold/features").where(F.col("event_date") >= str(today - timedelta(days=1)))
        scoring.score(spark, recent)

    timed("erp", lambda: silver.extract_erp(spark))
    timed("silver", lambda: silver.build(spark, since))
    timed("features", write_features)
    timed("kpi", lambda: gold_kpi.build(spark))
    if retrain or not lake.exists(fs, training.MODEL_KEY):
        timed("modele", lambda: training.train(fs))
    timed("scoring", predict)
    lake.write_json(fs, "gold/pipeline_status.json", {
        "termine_le": datetime.now(timezone.utc), "mode": "complet" if full else "incremental",
        "durees_s": timings})
    return timings


def main():
    once, retrain = "--once" in sys.argv, "--retrain" in sys.argv
    interval = int(os.getenv("PIPELINE_INTERVAL_S", "120"))
    spark, fs = get_spark("pharmatrack-pipeline", cores=2, executor_memory="1g"), lake.filesystem()
    full = "--full" in sys.argv or not lake.exists(fs, "gold/pipeline_status.json")
    failures = 0
    while True:
        t0 = time.time()
        try:
            run(spark, fs, full, retrain)
            full, retrain, failures = False, False, 0
        except Exception:
            failures += 1
            log.exception("passage en échec (%d)", failures)
            if once or failures >= 5:
                raise
        if once:
            return
        time.sleep(max(5, interval - (time.time() - t0)))


if __name__ == "__main__":
    main()
