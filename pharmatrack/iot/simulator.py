"""A1 — Capteurs embarqués simulés : 1 message JSON par camion et par seconde (MQTT)."""
import json
import os
import time

import numpy as np
import paho.mqtt.client as mqtt

from ..common import config as c
from .physics import FleetSimulator, utc_now
from .scenarios import apply_command

log = c.get_logger("simulateur")


def main():
    sim = FleetSimulator(c.FLEET_SIZE, utc_now())
    rng = np.random.default_rng()
    pending: list[dict] = []
    every = float(os.getenv("DEMO_FAULT_EVERY_MIN", "0")) * 60

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="simulateur")
    client.username_pw_set(c.MQTT_USER, c.MQTT_PASSWORD)
    client.on_connect = lambda cl, *_: cl.subscribe(c.MQTT_COMMANDS, qos=1)

    def on_message(_cl, _u, msg):
        try:
            pending.append(json.loads(msg.payload))
        except ValueError:
            log.warning("commande illisible ignorée")

    client.on_message = on_message
    client.connect_async(c.MQTT_HOST, c.MQTT_PORT)
    client.loop_start()
    log.info("flotte de %d camions, 1 mesure/s", sim.size)

    next_fault, sent, tick = time.time() + every, 0, time.time()
    while True:
        now = utc_now()
        while pending:
            command = pending.pop(0)
            log.info("commande %s -> %s", command, "ok" if apply_command(sim, command, now.timestamp()) else "refusée")
        if every and time.time() >= next_fault:
            truck = str(rng.choice(sim.ids))
            apply_command(sim, {"truck_id": truck, "scenario": "rapide"}, now.timestamp())
            log.info("panne de démonstration sur %s", truck)
            next_fault = time.time() + every
        s = sim.step(now, 1.0)
        measured = s["temperature"] + rng.normal(0, 0.1, sim.size)
        glitch = rng.random(sim.size) < 0.001             # parasites électriques isolés
        measured = np.where(glitch, measured + rng.choice([-30, 30], sim.size), measured)
        for i, truck in enumerate(sim.ids):
            client.publish(c.MQTT_TELEMETRY.format(truck=truck), json.dumps({
                "truck_id": truck, "ts_ms": int(s["ts"] * 1000),
                "temperature": round(float(measured[i]), 3), "humidity": round(float(s["humidity"][i]), 1),
                "vibration": round(float(s["vibration"][i]), 4), "door_open": bool(s["door"][i]),
                "lat": round(float(s["lat"][i]), 5), "lon": round(float(s["lon"][i]), 5),
                "speed_kmh": round(float(s["speed"][i]), 1)}), qos=0)
        sent += sim.size
        if sent % (sim.size * 60) == 0:
            log.info("%d mesures publiées", sent)
        tick += 1.0
        time.sleep(max(0.0, tick - time.time()))


if __name__ == "__main__":
    main()
