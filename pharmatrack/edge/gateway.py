"""Passerelle Edge : MQTT local -> filtrage / agrégation / alerte -> Kafka."""
import json
import os
import threading
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

from ..common import config as c
from .outbox import Outbox
from .processing import TruckEdge

log = c.get_logger("edge")


class Gateway:
    def __init__(self, data_dir: str, window_s: int):
        os.makedirs(data_dir, exist_ok=True)
        self.outbox = Outbox(os.path.join(data_dir, "outbox.sqlite"))
        self.alert_log = open(os.path.join(data_dir, "alerts.jsonl"), "a", buffering=1)
        self.window_s, self.trucks = window_s, {}
        for truck, alert in self.outbox.open_alerts().items():     # reprise après redémarrage
            self.trucks[truck] = TruckEdge(truck, window_s)
            self.trucks[truck].alert = alert
        self.lock, self.wake = threading.Lock(), threading.Event()
        self.inflight: set[int] = set()
        self.raw_count = self.raw_bytes = self.out_count = self.out_bytes = 0
        self.producer = Producer({
            "bootstrap.servers": c.KAFKA_BOOTSTRAP, "enable.idempotence": True,
            "acks": "all", "linger.ms": 5, "compression.type": "lz4",
            "message.timeout.ms": 15000, "log.connection.close": False,
        }, logger=c.get_logger("kafka"))

    def on_message(self, _client, _userdata, msg):
        self.raw_count += 1
        self.raw_bytes += len(msg.payload)
        try:
            m = json.loads(msg.payload)
            truck, m["ts_ms"] = str(m["truck_id"]), int(m["ts_ms"])
        except (ValueError, KeyError, TypeError):
            log.warning("mesure illisible ignorée sur %s", msg.topic)
            return
        with self.lock:
            state = self.trucks.setdefault(truck, TruckEdge(truck, self.window_s))
            aggregate, alert = state.process(m)
            if alert:
                self.outbox.save_alert(truck, state.alert)
        if alert:
            self.raise_alert(alert)
        if aggregate:
            self.send(c.TOPIC_TELEMETRY, aggregate)

    def raise_alert(self, alert: dict):
        """L'alerte est locale d'abord : elle ne dépend ni de Kafka ni du Cloud."""
        alert["edge_ts_ms"] = time.time_ns() // 1_000_000
        self.alert_log.write(json.dumps(alert) + "\n")
        log.warning("ALERTE %s %s %s T=%.2f°C", alert["status"], alert["kind"],
                    alert["truck_id"], alert["temperature"])
        self.send(c.TOPIC_ALERTS, alert)

    def send(self, topic: str, event: dict):
        event.setdefault("edge_ts_ms", time.time_ns() // 1_000_000)
        value = json.dumps(event)
        self.out_count += 1
        self.out_bytes += len(value)
        self.outbox.add(topic, event["truck_id"], value)
        self.wake.set()

    def forward_loop(self):
        while True:
            self.wake.wait(timeout=0.5)
            self.wake.clear()
            for row_id, topic, key, value in self.outbox.pending():
                if row_id in self.inflight:
                    continue
                self.inflight.add(row_id)
                try:
                    self.producer.produce(topic, value, key, on_delivery=self._delivered(row_id))
                except BufferError:
                    self.inflight.discard(row_id)
                    break
            self.producer.poll(0.02)

    def _delivered(self, row_id: int):
        def callback(err, _msg):
            if err is None:
                self.outbox.ack(row_id)
            self.inflight.discard(row_id)          # en cas d'échec : renvoyé au prochain tour
        return callback

    def housekeeping_loop(self):
        """Clôt les fenêtres des camions devenus muets et publie les statistiques."""
        last_log = time.time()
        while True:
            time.sleep(5)
            limit = time.time() * 1000 - 5000
            with self.lock:
                closed = [t.flush() for t in self.trucks.values()
                          if t.start is not None and t.start + t.window_ms < limit]
            for aggregate in filter(None, closed):
                self.send(c.TOPIC_TELEMETRY, aggregate)
            if time.time() - last_log >= 60:
                last_log = time.time()
                log.info("brut=%d msg / %.1f Ko | envoyé=%d msg / %.1f Ko | en attente=%d",
                         self.raw_count, self.raw_bytes / 1e3, self.out_count,
                         self.out_bytes / 1e3, len(self.outbox))


def main():
    gateway = Gateway(os.getenv("EDGE_DATA", "/data"), int(os.getenv("EDGE_WINDOW_S", "60")))
    for loop in (gateway.forward_loop, gateway.housekeeping_loop):
        threading.Thread(target=loop, daemon=True).start()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="edge")
    client.username_pw_set(c.MQTT_USER, c.MQTT_PASSWORD)

    def on_connect(cl, _u, _f, reason, _p):
        log.info("MQTT : %s", reason)
        cl.subscribe(c.MQTT_TELEMETRY_ALL, qos=1)

    client.on_connect, client.on_message = on_connect, gateway.on_message
    client.connect_async(c.MQTT_HOST, c.MQTT_PORT)
    client.loop_forever(retry_first_connection=True)


if __name__ == "__main__":
    main()
