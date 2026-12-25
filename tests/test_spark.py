"""Pipeline PySpark : qualité, jointure as-of, étanchéité temporelle des variables."""
from datetime import datetime, timezone

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from pharmatrack.processing.features import FEATURES, build_features  # noqa: E402
from pharmatrack.processing.session import TELEMETRY_SCHEMA  # noqa: E402
from pharmatrack.processing.silver import check_quality, enrich  # noqa: E402

T0 = int(datetime(2026, 3, 1, 8, tzinfo=timezone.utc).timestamp())


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 2)
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


def reading(minute, temp=5.0, truck="TRK-001", **extra):
    ms = (T0 + minute * 60) * 1000
    row = dict(event_id=f"{truck}-{ms}", truck_id=truck, window_start_ms=ms, window_end_ms=ms + 60000,
               temp_mean=temp, temp_min=temp, temp_max=temp, temp_std=0.1, humidity_mean=50.0,
               vibration_mean=0.3, lat=33.5, lon=-7.6, speed_kmh=60.0, door_open_ratio=0.0,
               n_samples=60, n_rejected=0, edge_ts_ms=ms + 60000)
    row.update(extra)
    return row


def bronze(spark, rows):
    return (spark.createDataFrame([tuple(r[f.name] for f in TELEMETRY_SCHEMA) for r in rows], TELEMETRY_SCHEMA)
            .withColumn("bronze_ts_ms", F.col("edge_ts_ms") + 1000).withColumn("source", F.lit("test"))
            .withColumn("event_date", F.to_date(F.timestamp_millis("window_start_ms"))))


def ts(minute):
    return datetime.fromtimestamp(T0 + minute * 60, timezone.utc)


@pytest.fixture(scope="module")
def erp(spark):
    trucks = spark.createDataFrame([("TRK-001", "Carrier", 4.0)], "truck_id string, fridge_model string, fridge_age_years double")
    maintenance = spark.createDataFrame([("TRK-001", ts(-1440), "a"), ("TRK-001", ts(10), "b")],
                                        "truck_id string, performed_at timestamp, kind string")
    plannings = spark.createDataFrame(
        [("TRK-001", "trip-1", "A", "B", "H", "Vaccin", 100, "x", ts(0), ts(5), ts(8)),
         ("TRK-001", "trip-2", "B", "A", "H", "Vaccin", 100, "x", ts(12), ts(20), None)],
        "truck_id string, trip_id string, origin string, destination string, hospital string, product string,"
        "cargo_value_mad int, driver_id string, departure timestamp, planned_arrival timestamp, actual_arrival timestamp")
    return trucks, maintenance, plannings


def test_each_quality_rule(spark, erp):
    rows = [reading(0), reading(0), reading(1, None), reading(2, 85.0), reading(3, lat=120.0),
            reading(4, truck="INCONNU"), reading(5, edge_ts_ms=T0 * 1000)]
    found = {(r.event_id, r.reject_reason) for r in check_quality(bronze(spark, rows), erp[0]).collect()}
    reasons = sorted(str(r) for _, r in found)
    assert reasons == sorted(["None", "doublon", "valeur_nulle", "temperature_hors_plage",
                              "gps_invalide", "camion_inconnu", "horodatage_futur"])


def test_join_is_as_of_and_keeps_every_row(spark, erp):
    rows = [reading(m) for m in [*range(0, 25), 139, 140]]
    out = {int(r.event_time.replace(tzinfo=timezone.utc).timestamp() - T0) // 60: r
           for r in enrich(bronze(spark, rows), *erp).collect()}
    assert len(out) == 27
    assert abs(out[9].days_since_maintenance - (1 + 9 / 1440)) < 1e-6    # maintenance à t=10 invisible
    assert out[10].days_since_maintenance == 0
    assert [out[m].trip_id for m in (7, 8, 12, 19)] == ["trip-1", None, "trip-2", "trip-2"]
    # trip-2 est en retard (arrivée prévue à 20, non saisie) : rattaché pendant 2 h de plus
    assert [out[m].trip_id for m in (20, 139, 140)] == ["trip-2", "trip-2", None]


def with_features(spark, erp, rows):
    out = build_features(enrich(bronze(spark, rows), *erp)).collect()
    return {(r.ts - T0) // 60: r for r in out}


def test_future_changes_label_but_never_features(spark, erp):
    calm = [reading(m) for m in range(300)]
    hot = [reading(m, 12.0 if m >= 180 else 5.0) for m in range(300)]
    a, b = with_features(spark, erp, calm), with_features(spark, erp, hot)
    for minute in range(180):
        assert [a[minute][f] for f in FEATURES] == [b[minute][f] for f in FEATURES]
    assert a[100].label == 0 and b[100].label == 1
    assert b[59].label == 0 and b[60].label == 1             # horizon exact de 120 min
    assert a[299].label is None                              # futur non observé


def test_chronological_split_has_embargo():
    pytest.importorskip("sklearn")
    import pandas as pd
    from pharmatrack.ml.train import chronological_split
    df = pd.DataFrame({"ts": range(0, 10 * 86400, 300)}).sample(frac=1, random_state=1)
    train, val, test = chronological_split(df)
    assert val.ts.min() - train.ts.max() >= 7200 and test.ts.min() - val.ts.max() >= 7200
    assert len(train) > len(val) > 0 and len(test) > 0


def test_episode_scores_are_strict():
    pytest.importorskip("sklearn")
    import numpy as np
    import pandas as pd
    from pharmatrack.ml.train import episode_scores
    ts = list(range(0, 7200, 300))                                    # 2 h avant une rupture
    df = pd.concat([pd.DataFrame({"truck_id": t, "ts": ts, "label": 1}) for t in "ABC"]
                   + [pd.DataFrame({"truck_id": "D", "ts": ts[:3], "label": 1})], ignore_index=True)
    p = np.r_[[0] * 12 + [1] * 12, [1] * 23 + [0], [0] * 24, [1] * 3]   # tenue / retombée / ratée / trop courte
    assert episode_scores(df, p, 0.5) == {"ruptures": 3, "annoncees": 1, "avance_mediane_min": 55.0}
