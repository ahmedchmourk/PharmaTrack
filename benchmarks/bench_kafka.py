"""Débit et latence Kafka (producteur -> broker -> consommateur), topic temporaire."""
import json
import time
import uuid

import numpy as np
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pharmatrack.common import config as c

PAYLOAD = json.dumps({"event_id": "BENCH-000-1700000000000", "truck_id": "BENCH-000", "temp_mean": 5.01,
                      "temp_min": 4.8, "temp_max": 5.2, "temp_std": 0.1, "humidity_mean": 52.1,
                      "vibration_mean": 0.31, "lat": 33.57, "lon": -7.59, "speed_kmh": 64.0,
                      "door_open_ratio": 0.0, "n_samples": 60, "n_rejected": 0, "pad": "x" * 60}).encode()


def run(topic: str, rate: int, seconds: float) -> dict:
    """Envoie `rate` messages/s pendant `seconds` ; rate=0 : débit maximal sur 300 000 messages."""
    total = int(rate * seconds) if rate else 300_000
    consumer = Consumer({"bootstrap.servers": c.KAFKA_BOOTSTRAP, "group.id": str(uuid.uuid4()),
                         "auto.offset.reset": "latest", "fetch.wait.max.ms": 10})
    ready = []
    consumer.subscribe([topic], on_assign=lambda cons, parts: ready.append(1))
    while not ready:
        consumer.poll(0.2)
    producer = Producer({"bootstrap.servers": c.KAFKA_BOOTSTRAP, "acks": "all", "enable.idempotence": True,
                         "linger.ms": 5, "compression.type": "lz4", "queue.buffering.max.messages": 1_000_000})
    # Une sonde doit revenir avant la mesure : on exclut le temps de connexion du consommateur
    warm = 0
    while not warm:
        for partition in range(4):
            producer.produce(topic, b"sonde", partition=partition)
        producer.flush()
        warm = len(consumer.consume(100, 0.5))
    while consumer.consume(100, 0.5):
        pass
    latencies, sent, start = [], 0, time.perf_counter()

    def drain(timeout):
        for m in consumer.consume(5000, timeout):
            if not m.error():
                latencies.append(time.time() - float(m.headers()[0][1]))

    while sent < total:
        target = min(total, int((time.perf_counter() - start) * rate) if rate else sent + 2000)
        now = repr(time.time()).encode()
        for _ in range(target - sent):
            producer.produce(topic, PAYLOAD, headers=[("t", now)])
        sent = target
        producer.poll(0)
        drain(0.001)
    deadline = time.time() + 30
    producer.flush(20)
    while len(latencies) < total and time.time() < deadline:
        drain(0.05)
    elapsed = time.perf_counter() - start
    consumer.close()
    ms = np.array(latencies) * 1000
    return {"debit_vise_msg_s": rate or "max", "messages": total, "recus": len(ms),
            "debit_mesure_msg_s": round(len(ms) / elapsed), "p50_ms": round(float(np.percentile(ms, 50)), 1),
            "p95_ms": round(float(np.percentile(ms, 95)), 1), "p99_ms": round(float(np.percentile(ms, 99)), 1)}


def main():
    admin, topic = AdminClient({"bootstrap.servers": c.KAFKA_BOOTSTRAP}), f"bench.{uuid.uuid4().hex[:8]}"
    admin.create_topics([NewTopic(topic, 4, 1)])[topic].result()
    time.sleep(1)
    try:
        run(topic, 200, 2)                                   # échauffement
        results = [run(topic, r, 8) for r in (100, 1000, 10_000)] + [run(topic, 0, 0)]
    finally:
        admin.delete_topics([topic])
    print("RESULT " + json.dumps(results))


if __name__ == "__main__":
    main()
