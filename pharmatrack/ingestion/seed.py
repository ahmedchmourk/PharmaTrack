"""A2 — Initialisation : topics Kafka, bucket, schéma Cassandra et historique.

Relançable sans risque : l'historique n'est généré qu'une fois (marqueur dans le
lake) et les écritures Cassandra sont des upserts.
"""
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from confluent_kafka.admin import AdminClient, NewTopic

from ..common import config as c, lake
from ..common.reference import fleet, trips_for_day
from ..iot.physics import simulate_history, utc_now

log = c.get_logger("init")
MARKER = "_meta/history.json"


def retry(action, what: str, attempts: int = 60):
    for n in range(attempts):
        try:
            return action()
        except Exception as error:
            if n == attempts - 1:
                raise
            if n % 5 == 0:
                log.info("attente de %s (%s)", what, type(error).__name__)
            time.sleep(3)


def create_topics():
    admin = AdminClient({"bootstrap.servers": c.KAFKA_BOOTSTRAP})
    existing = admin.list_topics(timeout=10).topics
    wanted = [NewTopic(t, num_partitions=p, replication_factor=1,
                       config={"retention.ms": str(7 * 86400 * 1000)})
              for t, p in ((c.TOPIC_TELEMETRY, 4), (c.TOPIC_ALERTS, 2)) if t not in existing]
    for future in (admin.create_topics(wanted) if wanted else {}).values():
        future.result()


def create_bucket():
    fs = lake.filesystem()
    fs.create_dir(c.BUCKET)
    return fs


def insert(session, table: str, rows: list[dict]):
    if not rows:
        return
    columns = list(rows[0])
    statement = session.prepare(f"INSERT INTO {table} ({','.join(columns)}) "
                                f"VALUES ({','.join('?' * len(columns))})")
    execute_concurrent_with_args(session, statement, [tuple(r[k] for k in columns) for r in rows],
                                 concurrency=50, raise_on_first_error=True)
    log.info("%s : %d lignes", table, len(rows))


def seed_cassandra(session, now: datetime):
    insert(session, "trucks", list(fleet(c.FLEET_SIZE)))
    trips = []
    for offset in range(-c.HISTORY_DAYS - 1, 15):
        day = (now + timedelta(days=offset)).date()
        for i in range(c.FLEET_SIZE):
            for trip in trips_for_day(i, day, c.FLEET_SIZE):
                trip = dict(trip)
                if trip["actual_arrival"] > now:
                    trip["actual_arrival"] = None
                trips.append(trip)
    insert(session, "plannings_by_truck", trips)


def seed_history(fs, session, now: datetime):
    end = now.replace(second=0, microsecond=0)
    start = (end - timedelta(days=c.HISTORY_DAYS)).replace(hour=0, minute=0)
    rng = np.random.default_rng([c.SEED, 3])
    maintenance, total, sim = [], 0, None
    for day, frame, sim in simulate_history(c.FLEET_SIZE, start, end):
        if total == 0:
            maintenance += [{"truck_id": t, "ts": float(ts), "kind": "Révision annuelle"}
                            for t, ts in zip(sim.ids, sim.initial_maintenance)]
        frame["bronze_ts_ms"] = frame["edge_ts_ms"]
        frame["source"] = "historique"
        lake.write_parquet(fs, f"bronze/telemetry_history/event_date={day}/historique.parquet", frame)
        total += len(frame)
    maintenance += sim.repairs
    insert(session, "maintenance_by_truck", [{
        "truck_id": m["truck_id"], "kind": m["kind"], "cost_mad": int(rng.integers(1500, 25000)),
        "performed_at": datetime.fromtimestamp(m["ts"], timezone.utc)} for m in maintenance])
    lake.write_json(fs, MARKER, {"start": start, "end": end, "rows": total,
                                 "repairs": len(sim.repairs), "trucks": c.FLEET_SIZE})
    log.info("historique : %d lignes, %d pannes réparées", total, len(sim.repairs))


def main():
    retry(create_topics, "Kafka")
    fs = retry(create_bucket, "MinIO")
    session = retry(lambda: Cluster([c.CASSANDRA_HOST]).connect(), "Cassandra")
    cql = "\n".join(line for line in (Path(__file__).parent / "schema.cql").read_text().splitlines()
                    if not line.startswith("--"))
    for statement in filter(str.strip, cql.split(";")):
        session.execute(statement)
    session.set_keyspace(c.KEYSPACE)
    now = utc_now()
    seed_cassandra(session, now)
    if lake.exists(fs, MARKER):
        log.info("historique déjà présent")
    else:
        seed_history(fs, session, now)
    session.cluster.shutdown()
    log.info("initialisation terminée")


if __name__ == "__main__":
    main()
