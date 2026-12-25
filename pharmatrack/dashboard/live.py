"""Consommateur Kafka en arrière-plan : état temps réel de la flotte."""
import json
import threading
import time
from collections import defaultdict, deque

from confluent_kafka import Consumer, TopicPartition

from pharmatrack.common import config as c

log = c.get_logger("dashboard")
WINDOW_H = 3


class LiveState:
    def __init__(self):
        self.history = defaultdict(lambda: deque(maxlen=WINDOW_H * 60))
        self.alerts: dict[str, dict] = {}
        self.lock = threading.Lock()
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self):
        while True:
            try:
                self._consume()
            except Exception:
                log.exception("consommateur Kafka interrompu, nouvelle tentative")
                time.sleep(5)

    def _consume(self):
        consumer = Consumer({"bootstrap.servers": c.KAFKA_BOOTSTRAP, "group.id": "dashboard",
                             "enable.auto.commit": False, "auto.offset.reset": "latest"})
        since = int((time.time() - WINDOW_H * 3600) * 1000)
        partitions = [TopicPartition(t, p, since)
                      for t in (c.TOPIC_TELEMETRY, c.TOPIC_ALERTS)
                      for p in consumer.list_topics(t, timeout=10).topics[t].partitions]
        consumer.assign(consumer.offsets_for_times(partitions, timeout=10))
        while True:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            event = json.loads(msg.value())
            if not event["truck_id"].startswith("TRK-"):
                continue
            with self.lock:
                if msg.topic() == c.TOPIC_TELEMETRY:
                    rows = self.history[event["truck_id"]]
                    if not rows or event["window_start_ms"] > rows[-1]["window_start_ms"]:
                        rows.append(event)
                else:
                    known = self.alerts.setdefault(event["alert_id"], {
                        "truck_id": event["truck_id"], "kind": event["kind"], "status": "OUVERTE",
                        "opened_ms": event["sensor_ts_ms"], "temperature": event["temperature"]})
                    if event["status"] == "CLOSE":
                        known.update(status="CLOSE", duration_s=event["duration_s"])

    def snapshot(self):
        with self.lock:
            return ([rows[-1] for rows in self.history.values() if rows],
                    [{"alert_id": k, **v} for k, v in self.alerts.items()])

    def series(self, truck: str) -> list[dict]:
        with self.lock:
            return list(self.history.get(truck, ()))
