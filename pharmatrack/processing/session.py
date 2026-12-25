"""Session Spark configurée pour MinIO (S3A), Kafka et Cassandra."""
import os
import threading
import time

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from ..common import config as c

log = c.get_logger("spark")
LAKE = f"s3a://{c.BUCKET}"

TELEMETRY_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("truck_id", T.StringType()),
    T.StructField("window_start_ms", T.LongType()), T.StructField("window_end_ms", T.LongType()),
    T.StructField("temp_mean", T.DoubleType()), T.StructField("temp_min", T.DoubleType()),
    T.StructField("temp_max", T.DoubleType()), T.StructField("temp_std", T.DoubleType()),
    T.StructField("humidity_mean", T.DoubleType()), T.StructField("vibration_mean", T.DoubleType()),
    T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType()),
    T.StructField("speed_kmh", T.DoubleType()), T.StructField("door_open_ratio", T.DoubleType()),
    T.StructField("n_samples", T.LongType()), T.StructField("n_rejected", T.LongType()),
    T.StructField("edge_ts_ms", T.LongType()),
])
ALERT_SCHEMA = T.StructType([
    T.StructField("alert_id", T.StringType()), T.StructField("truck_id", T.StringType()),
    T.StructField("kind", T.StringType()), T.StructField("status", T.StringType()),
    T.StructField("temperature", T.DoubleType()), T.StructField("duration_s", T.DoubleType()),
    T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType()),
    T.StructField("sensor_ts_ms", T.LongType()), T.StructField("edge_ts_ms", T.LongType()),
])

# Colonnes ajoutées à l'écriture dans la zone Bronze
BRONZE_EXTRA = [T.StructField("bronze_ts_ms", T.LongType()), T.StructField("source", T.StringType()),
                T.StructField("event_date", T.DateType())]


def read_bronze(spark, *names: str, schema: T.StructType):
    """Lit et réunit des dossiers Bronze.

    Historique et flux ont chacun leur dossier : Spark ne lit, dans un dossier
    alimenté par un flux, que les fichiers inscrits dans son journal
    `_spark_metadata`. Des fichiers déposés à côté y seraient ignorés.
    """
    full = T.StructType(schema.fields + BRONZE_EXTRA)
    frames = [spark.read.schema(full).parquet(f"{LAKE}/bronze/{name}") for name in names]
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def _watch_executors(spark, limit_s: int = 60) -> None:
    """Arrête l'application si elle n'a plus d'exécuteur.

    Après la perte du master, un driver Spark standalone attend indéfiniment sans
    erreur. On sort du processus : Docker le relance et le flux reprend à son checkpoint.
    """
    tracker, last_ok = spark.sparkContext._jsc.sc().statusTracker(), time.time()
    while True:
        time.sleep(10)
        try:
            alive = len(tracker.getExecutorInfos()) > 1          # le driver compte pour un
        except Exception:
            alive = False
        last_ok = time.time() if alive else last_ok
        if time.time() - last_ok > limit_s:
            log.error("aucun exécuteur depuis %d s : redémarrage", limit_s)
            os._exit(1)


def get_spark(app: str, cores: int = 2, executor_memory: str = "1g") -> SparkSession:
    spark = (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.cores.max", cores)
        .config("spark.executor.memory", executor_memory)
        .config("spark.sql.shuffle.partitions", 8)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", c.S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", c.S3_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", c.S3_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(c.S3_ENDPOINT.startswith("https")).lower())
        .config("spark.cassandra.connection.host", c.CASSANDRA_HOST)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    if spark.sparkContext.master.startswith("spark://"):
        threading.Thread(target=_watch_executors, args=(spark,), daemon=True).start()
    return spark
