"""A5 — Bronze -> Silver : contrôle qualité puis jointure IoT × Cassandra."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ..common import config as c
from .session import LAKE, TELEMETRY_SCHEMA, read_bronze

ERP_TABLES = {"trucks": "trucks", "maintenance": "maintenance_by_truck",
              "plannings": "plannings_by_truck"}


def extract_erp(spark) -> None:
    """Ingestion batch : instantané de Cassandra vers le lake, chauffeur pseudonymisé."""
    for name, table in ERP_TABLES.items():
        df = (spark.read.format("org.apache.spark.sql.cassandra")
              .options(keyspace=c.KEYSPACE, table=table).load())
        if "driver_name" in df.columns:
            df = (df.withColumn("driver_id", F.substring(F.sha2(F.concat(F.lit(c.SALT), "driver_name"), 256), 1, 16))
                  .drop("driver_name"))
        df.coalesce(1).write.mode("overwrite").parquet(f"{LAKE}/bronze/erp/{name}")


def read_erp(spark, name: str) -> DataFrame:
    return spark.read.parquet(f"{LAKE}/bronze/erp/{name}")


def check_quality(bronze: DataFrame, trucks: DataFrame) -> DataFrame:
    """Ajoute `reject_reason` : première règle violée, NULL si la ligne est valide."""
    order = Window.partitionBy("event_id").orderBy("edge_ts_ms", "bronze_ts_ms")
    known = F.broadcast(trucks.select("truck_id", F.lit(True).alias("_known")))
    return (
        bronze.withColumn("_rank", F.row_number().over(order))
        .join(known, "truck_id", "left")
        .withColumn("reject_reason", F.expr(f"""
            CASE WHEN _known IS NULL THEN 'camion_inconnu'
                 WHEN _rank > 1 THEN 'doublon'
                 WHEN temp_mean IS NULL OR temp_max IS NULL OR lat IS NULL OR lon IS NULL
                      THEN 'valeur_nulle'
                 WHEN temp_mean NOT BETWEEN -40 AND 60 THEN 'temperature_hors_plage'
                 WHEN lat NOT BETWEEN -90 AND 90 OR lon NOT BETWEEN -180 AND 180
                      THEN 'gps_invalide'
                 WHEN window_end_ms > bronze_ts_ms + 60000 THEN 'horodatage_futur'
            END"""))
        .drop("_rank", "_known")
    )


def enrich(valid: DataFrame, trucks: DataFrame, maintenance: DataFrame, plannings: DataFrame) -> DataFrame:
    """Jointure « as-of » : seule la maintenance déjà effectuée à l'instant t est visible."""
    by_truck = Window.partitionBy("truck_id").orderBy("performed_at")
    intervals = maintenance.select(
        F.col("truck_id").alias("m_truck"), F.col("performed_at").alias("last_maintenance"),
        F.lead("performed_at").over(by_truck).alias("next_maintenance"))
    # Trajet en retard, arrivée pas encore saisie : il reste en cours jusqu'à 2 h après
    # l'heure prévue, ou jusqu'au départ suivant.
    next_departure = F.lead("departure").over(Window.partitionBy("truck_id").orderBy("departure"))
    trips = plannings.select(
        F.col("truck_id").alias("p_truck"), "trip_id", "origin", "destination", "hospital",
        "product", "cargo_value_mad", "driver_id", "departure",
        F.coalesce("actual_arrival", F.least(F.col("planned_arrival") + F.expr("INTERVAL 2 HOURS"),
                                             next_departure)).alias("trip_end"))
    t = valid.withColumn("event_time", F.timestamp_millis("window_start_ms"))
    return (
        t.join(F.broadcast(trucks.select("truck_id", "fridge_model", "fridge_age_years")), "truck_id")
        .join(F.broadcast(intervals),
              (F.col("truck_id") == F.col("m_truck")) & (F.col("event_time") >= F.col("last_maintenance"))
              & (F.col("next_maintenance").isNull() | (F.col("event_time") < F.col("next_maintenance"))), "left")
        .join(F.broadcast(trips),
              (F.col("truck_id") == F.col("p_truck")) & (F.col("event_time") >= F.col("departure"))
              & (F.col("event_time") < F.col("trip_end")), "left")
        .withColumn("days_since_maintenance",
                    (F.col("event_time").cast("long") - F.col("last_maintenance").cast("long")) / 86400)
        .withColumn("is_compliant", (F.col("temp_max") <= c.TEMP_MAX) & (F.col("temp_min") >= c.TEMP_MIN))
        .withColumn("is_breach", F.col("temp_max") > c.TEMP_MAX)
        .select("event_id", "truck_id", "event_time", "temp_mean", "temp_min", "temp_max", "temp_std",
                "humidity_mean", "vibration_mean", "lat", "lon", "speed_kmh", "door_open_ratio",
                "n_samples", "n_rejected", "fridge_model", "fridge_age_years", "days_since_maintenance",
                "trip_id", "origin", "destination", "hospital", "product", "cargo_value_mad", "driver_id",
                "is_compliant", "is_breach", "source", "event_date")
    )


def build(spark, since: str | None = None) -> None:
    """Reconstruit Silver ; `since` limite aux partitions récentes (mode incrémental)."""
    bronze = read_bronze(spark, "telemetry_history", "telemetry_stream", schema=TELEMETRY_SCHEMA)
    if since:
        bronze = bronze.where(F.col("event_date") >= since)
    trucks = read_erp(spark, "trucks")
    checked = check_quality(bronze, trucks).cache()
    enrich(checked.where("reject_reason IS NULL"), trucks, read_erp(spark, "maintenance"),
           read_erp(spark, "plannings")).repartition("event_date").write.mode("overwrite") \
        .partitionBy("event_date").parquet(f"{LAKE}/silver/telemetry")
    (checked.where("reject_reason IS NOT NULL").coalesce(1).write.mode("overwrite")
     .partitionBy("event_date").parquet(f"{LAKE}/silver/quarantine"))
    (checked.groupBy("event_date", F.coalesce("reject_reason", F.lit("valide")).alias("resultat"))
     .count().coalesce(1).write.mode("overwrite").partitionBy("event_date").parquet(f"{LAKE}/gold/quality"))
    checked.unpersist()
