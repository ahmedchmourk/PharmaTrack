"""Couche analytique : exécute chaque requête de sql/ avec Spark SQL vers la zone Gold."""
from pathlib import Path

from ..common.reference import CITIES
from .session import ALERT_SCHEMA, LAKE, read_bronze
from .silver import read_erp

SQL_DIR = Path(__file__).parent / "sql"


def build(spark) -> None:
    spark.read.parquet(f"{LAKE}/silver/telemetry").createOrReplaceTempView("silver")
    read_erp(spark, "plannings").createOrReplaceTempView("plannings")
    read_bronze(spark, "alerts", schema=ALERT_SCHEMA).createOrReplaceTempView("alerts")
    spark.createDataFrame([(n, float(v[0]), float(v[1])) for n, v in CITIES.items()],
                          "city string, city_lat double, city_lon double").createOrReplaceTempView("cities")
    for query in sorted(SQL_DIR.glob("*.sql")):
        (spark.sql(query.read_text()).coalesce(1).write.mode("overwrite")
         .parquet(f"{LAKE}/gold/{query.stem}"))
