"""Passage à l'échelle PySpark : contrôle qualité + jointure + agrégation.

Mode local[n] pour isoler l'effet du nombre de cœurs. Médiane de 3 mesures.
"""
import json
import statistics
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pharmatrack.processing.silver import check_quality, enrich

TRUCKS, T0 = 1000, 1_760_000_000


def main():
    cores = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    spark = (SparkSession.builder.master(f"local[{cores}]").appName("bench")
             .config("spark.sql.shuffle.partitions", 8).config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    trucks = spark.range(TRUCKS).select(F.format_string("T%04d", "id").alias("truck_id"),
                                        F.lit("m").alias("fridge_model"), (F.col("id") % 12.0).alias("fridge_age_years"))
    maintenance = trucks.select("truck_id", F.explode(F.sequence(F.lit(0), F.lit(9))).alias("k")).select(
        "truck_id", F.timestamp_seconds(F.lit(T0 - 86400) + F.col("k") * 86400).alias("performed_at"))
    plannings = trucks.select("truck_id", F.explode(F.sequence(F.lit(0), F.lit(9))).alias("k")).select(
        "truck_id", F.concat("truck_id", "k").alias("trip_id"),
        *[F.lit("x").alias(n) for n in ("origin", "destination", "hospital", "product", "driver_id")],
        F.lit(1).alias("cargo_value_mad"), F.timestamp_seconds(F.lit(T0) + F.col("k") * 43200).alias("departure"),
        F.timestamp_seconds(F.lit(T0 + 20000) + F.col("k") * 43200).alias("actual_arrival"),
        F.timestamp_seconds(F.lit(T0 + 20000) + F.col("k") * 43200).alias("planned_arrival"))
    results = []
    for rows in (100_000, 1_000_000, 3_000_000):
        ms = (F.lit(T0) + F.floor(F.col("id") / TRUCKS) * 60) * 1000
        bronze = spark.range(rows, numPartitions=8).select(
            F.format_string("T%04d", F.col("id") % TRUCKS).alias("truck_id"),
            F.col("id").cast("string").alias("event_id"), ms.cast("long").alias("window_start_ms"),
            (ms + 60000).cast("long").alias("window_end_ms"), (ms + 60000).cast("long").alias("edge_ts_ms"),
            (ms + 61000).cast("long").alias("bronze_ts_ms"),
            *[(F.lit(5.0) + F.rand(1)).alias(n) for n in ("temp_mean", "temp_min", "temp_max")],
            *[F.lit(0.3).alias(n) for n in ("temp_std", "humidity_mean", "vibration_mean", "speed_kmh", "door_open_ratio")],
            F.lit(33.5).alias("lat"), F.lit(-7.6).alias("lon"), F.lit(60).alias("n_samples"),
            F.lit(0).alias("n_rejected"), F.lit("b").alias("source"), F.current_date().alias("event_date")).cache()
        bronze.count()

        def job():
            t0 = time.perf_counter()
            valid = check_quality(bronze, trucks).where("reject_reason IS NULL")
            out = enrich(valid, trucks, maintenance, plannings)
            n = out.groupBy("truck_id").agg(F.count("*").alias("n"), F.avg("temp_mean"),
                                           F.max("days_since_maintenance"), F.count("trip_id")).agg(F.sum("n")).first()[0]
            assert n == rows, (n, rows)
            return time.perf_counter() - t0

        if not results:
            job()                                            # échauffement de la JVM
        seconds = statistics.median(job() for _ in range(3))
        results.append({"coeurs": cores, "lignes": rows, "secondes": round(seconds, 2),
                        "lignes_par_s": round(rows / seconds)})
        bronze.unpersist()
    print("RESULT " + json.dumps(results))


if __name__ == "__main__":
    main()
