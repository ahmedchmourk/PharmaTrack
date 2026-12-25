"""Contrôle de la chaîne démarrée : chaque étage doit contenir des données fraîches et cohérentes."""
import json
import sys
import time

import pyarrow.dataset as ds
from cassandra.cluster import Cluster
from confluent_kafka import Consumer, TopicPartition

from pharmatrack.common import config as c, lake


def main():
    fs, results = lake.filesystem(), []
    now = time.time()

    def check(name, action):
        try:
            ok, detail = action()
        except Exception as error:
            ok, detail = False, f"{type(error).__name__}: {error}"
        results.append(ok)
        print(f"{'OK   ' if ok else 'ECHEC'} {name} : {detail}")

    def kafka():
        consumer = Consumer({"bootstrap.servers": c.KAFKA_BOOTSTRAP, "group.id": "check"})
        parts = consumer.list_topics(c.TOPIC_TELEMETRY, timeout=10).topics[c.TOPIC_TELEMETRY].partitions
        n = sum(consumer.get_watermark_offsets(TopicPartition(c.TOPIC_TELEMETRY, p))[1] for p in parts)
        return n > 0, f"{n} agrégats dans {c.TOPIC_TELEMETRY}"

    def cassandra():
        s = Cluster([c.CASSANDRA_HOST]).connect(c.KEYSPACE)
        n = {t: s.execute(f"SELECT count(*) FROM {t}").one()[0]
             for t in ("trucks", "maintenance_by_truck", "plannings_by_truck")}
        return all(n.values()), json.dumps(n)

    def table(key, column, max_age_s, **kw):
        df = lake.read_parquet(fs, key, columns=[column, "truck_id"], **kw)
        last = df[column].max()
        last = last.timestamp() if hasattr(last, "timestamp") else last / 1000
        return now - last < max_age_s, f"{len(df)} lignes, dernière il y a {now - last:.0f} s"

    def predictions():
        df = lake.read_parquet(fs, "gold/predictions")
        ok = len(df) == c.FLEET_SIZE and df.score_risque.between(0, 1).all()
        return bool(ok), f"{len(df)} camions, score max {df.score_risque.max():.2f}"

    def privacy():
        names = ds.dataset(lake.path("bronze/erp/plannings"), filesystem=fs).schema.names
        return "driver_name" not in names and "driver_id" in names, "chauffeurs pseudonymisés dans le lake"

    check("Kafka", kafka)
    check("Cassandra", cassandra)
    check("Bronze (temps réel)", lambda: table("bronze/telemetry_stream", "bronze_ts_ms", 180))
    check("Silver", lambda: table("silver/telemetry", "event_time", 600))
    check("Gold / prédictions", predictions)
    check("Modèle", lambda: (True, f"PR-AUC test {lake.read_json(fs, 'models/metrics.json')['test']['pr_auc']:.3f}"))
    check("Anonymisation", privacy)
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
