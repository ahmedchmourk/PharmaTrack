"""Latence de bout en bout : capteur (MQTT) -> détection Edge -> Kafka -> consommateur.

Chaque sonde publie une mesure à 9 °C pour un camion fictif BENCH-xxxx. Spark
écarte ensuite ces identifiants par la règle « camion_inconnu ».
"""
import json
import time
import uuid

import numpy as np
import paho.mqtt.client as mqtt
from confluent_kafka import Consumer, TopicPartition

from pharmatrack.common import config as c

N = 200


def main():
    consumer = Consumer({"bootstrap.servers": c.KAFKA_BOOTSTRAP, "group.id": str(uuid.uuid4()),
                         "fetch.wait.max.ms": 5})
    parts = consumer.list_topics(c.TOPIC_ALERTS, timeout=10).topics[c.TOPIC_ALERTS].partitions
    consumer.assign([TopicPartition(c.TOPIC_ALERTS, p, consumer.get_watermark_offsets(
        TopicPartition(c.TOPIC_ALERTS, p))[1]) for p in parts])
    consumer.poll(0.5)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.username_pw_set(c.MQTT_USER, c.MQTT_PASSWORD)
    client.connect(c.MQTT_HOST, c.MQTT_PORT)
    client.loop_start()
    run, edge, total = uuid.uuid4().hex[:4], [], []
    for i in range(N):
        truck, sent = f"BENCH-{run}-{i}", time.time()
        client.publish(c.MQTT_TELEMETRY.format(truck=truck), json.dumps(
            {"truck_id": truck, "ts_ms": int(sent * 1000), "temperature": 9.0}))
        while time.time() - sent < 5:
            m = consumer.poll(0.1)
            if m and not m.error() and (event := json.loads(m.value()))["truck_id"] == truck:
                total.append((time.time() - sent) * 1000)
                edge.append(event["edge_ts_ms"] - event["sensor_ts_ms"])
                break
        time.sleep(0.03)
    client.loop_stop()

    def summary(x):
        return {f"p{q}_ms": round(float(np.percentile(x, q)), 1) for q in (50, 95, 99)}

    print("RESULT " + json.dumps({"sondes": N, "recues": len(total), "capteur_vers_alerte_edge": summary(edge),
                                  "capteur_vers_consommateur_kafka": summary(total)}))


if __name__ == "__main__":
    main()
