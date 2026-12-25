"""A4 — Ingestion continue Kafka -> zone Bronze (Parquet), sans transformation métier."""
import time

from pyspark.sql import functions as F

from ..common import config as c
from .session import ALERT_SCHEMA, LAKE, TELEMETRY_SCHEMA, get_spark

log = c.get_logger("bronze")


def start(spark, topic: str, schema, name: str, ts_column: str):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", c.KAFKA_BOOTSTRAP)
           .option("subscribe", topic).option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 200_000)
           .option("failOnDataLoss", "false").load())
    events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                         F.col("timestamp").alias("kafka_ts"))
              .select("e.*", "kafka_ts")
              .where(F.col(ts_column).isNotNull())
              .withColumn("bronze_ts_ms", (F.current_timestamp().cast("double") * 1000).cast("long"))
              .withColumn("source", F.lit("temps_reel"))
              .withColumn("event_date", F.to_date(F.timestamp_millis(ts_column))))
    return (events.coalesce(1).writeStream.format("parquet").queryName(name)
            .partitionBy("event_date")
            .option("path", f"{LAKE}/bronze/{name}")
            .option("checkpointLocation", f"{LAKE}/_checkpoints/{name}")
            .trigger(processingTime="20 seconds").start())


def main():
    spark = get_spark("pharmatrack-bronze", cores=1, executor_memory="512m")
    queries = [start(spark, c.TOPIC_TELEMETRY, TELEMETRY_SCHEMA, "telemetry_stream", "window_start_ms"),
               start(spark, c.TOPIC_ALERTS, ALERT_SCHEMA, "alerts", "sensor_ts_ms")]
    log.info("streaming démarré : %s", [q.name for q in queries])
    while all(q.isActive for q in queries):
        time.sleep(60)
        for q in queries:
            p = q.lastProgress
            if p:
                log.info("%s lot=%s lignes=%s durée=%s ms", q.name, p["batchId"],
                         p["numInputRows"], p["durationMs"].get("triggerExecution"))
    for q in queries:                 # une requête en échec : on sort, Docker redémarre
        if q.exception():
            raise q.exception()


if __name__ == "__main__":
    main()
