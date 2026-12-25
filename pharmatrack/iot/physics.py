"""Modèle thermique simplifié d'une flotte de camions frigorifiques.

    dT/dt = k_iso·(Text − T) + k_porte·porte·(Text − T) − froid

Le froid est borné par la capacité du groupe, qui dépend de l'âge du frigo et de
la santé du compresseur (1 = sain, 0 = arrêté). Une panne dégrade la santé
progressivement ; elle augmente aussi les vibrations et l'instabilité thermique,
AVANT que le seuil de 8 °C soit franchi : c'est le signal que le modèle apprend.
Le même moteur produit l'historique (pas de 60 s) et le flux temps réel (1 s).
"""
from datetime import datetime, timedelta, timezone

import numpy as np

from ..common.config import SEED
from ..common.reference import CITIES, fleet, trips_for_day

K_ISO, K_DOOR, COOL_MAX, GAIN, SETPOINT = 1.2, 1.0, 48.0, 6.0, 5.0   # unités : 1/h et °C/h


def kinematics(size: int, now: datetime):
    """Position, vitesse, température extérieure et état 'vient d'arriver'."""
    lat, lon, speed, ambient, arrived = (np.zeros(size) for _ in range(5))
    hour = now.hour + now.minute / 60
    daily = 6.0 * np.sin((hour - 9) / 24 * 2 * np.pi)      # maximum vers 15 h
    for i, truck in enumerate(fleet(size)):
        a = b = truck["home_city"]
        frac = 0.0
        for trip in trips_for_day(i, now.date(), size):
            if now < trip["departure"]:
                break
            a, b = trip["origin"], trip["destination"]
            total = (trip["actual_arrival"] - trip["departure"]).total_seconds()
            elapsed = (now - trip["departure"]).total_seconds()
            frac = min(1.0, elapsed / total)
            speed[i] = 0.0 if frac >= 1 else trip["distance_km"] / (total / 3600)
            arrived[i] = float(0 <= elapsed - total < 1800)
        ca, cb = CITIES[a], CITIES[b]
        lat[i] = ca[0] + frac * (cb[0] - ca[0])
        lon[i] = ca[1] + frac * (cb[1] - ca[1])
        ambient[i] = ca[2] + frac * (cb[2] - ca[2]) + daily
    return lat, lon, speed, ambient, arrived


class FleetSimulator:
    def __init__(self, size: int, start: datetime, seed: int = SEED):
        self.rng = np.random.default_rng([seed, int(start.timestamp())])
        self.size = size
        self.ids = [t["truck_id"] for t in fleet(size)]
        self.age = np.array([t["fridge_age_years"] for t in fleet(size)])
        self.temp = np.full(size, SETPOINT) + self.rng.normal(0, 0.2, size)
        self.wobble = np.zeros(size)
        self.road = np.zeros(size)
        self.weather = np.zeros(size)
        self.door_left = np.zeros(size)            # secondes d'ouverture restantes
        self.fault_t0 = np.full(size, np.nan)      # début de panne (epoch s)
        self.fault_ramp = np.ones(size)
        self.fault_floor = np.ones(size)
        self.fault_end = np.full(size, np.inf)
        self.last_maintenance = start.timestamp() - self.rng.uniform(5, 120, size) * 86400
        self.initial_maintenance = self.last_maintenance.copy()
        self.repairs: list[dict] = []
        self._kin_at, self._kin = None, None

    # --- pannes ---------------------------------------------------------------
    def start_fault(self, i: int, ts: float, ramp_s: float, floor: float, hold_s: float):
        self.fault_t0[i], self.fault_ramp[i] = ts, max(ramp_s, 1.0)
        self.fault_floor[i], self.fault_end[i] = floor, ts + ramp_s + hold_s

    def repair(self, i: int, ts: float, kind: str = "Réparation compresseur"):
        self.fault_t0[i], self.fault_floor[i], self.fault_end[i] = np.nan, 1.0, np.inf
        self.last_maintenance[i] = ts
        self.repairs.append({"truck_id": self.ids[i], "ts": ts, "kind": kind})

    def health(self, ts: float) -> np.ndarray:
        progress = np.clip((ts - np.nan_to_num(self.fault_t0, nan=ts)) / self.fault_ramp, 0, 1)
        return 1.0 - progress * (1.0 - self.fault_floor)

    def _random_events(self, ts: float, dt: float, arrived: np.ndarray):
        idle = np.isnan(self.fault_t0)
        days = (ts - self.last_maintenance) / 86400
        hazard_h = 0.0025 * np.exp(0.16 * self.age) * (1 + days / 90)
        for i in np.flatnonzero(idle & (self.rng.random(self.size) < hazard_h * dt / 3600)):
            sudden = self.rng.random() < 0.15
            ramp = self.rng.uniform(300, 900) if sudden else self.rng.uniform(2, 8) * 3600
            self.start_fault(i, ts, ramp, self.rng.uniform(0.05, 0.75),
                             self.rng.uniform(1, 4) * 3600)
        for i in np.flatnonzero(~idle & (ts > self.fault_end)):
            self.repair(i, ts)
        opening = (arrived > 0) & (self.door_left <= 0) & (self.rng.random(self.size) < dt / 1200)
        self.door_left[opening] = self.rng.uniform(60, 540, int(opening.sum()))

    # --- un pas de simulation --------------------------------------------------
    def step(self, now: datetime, dt: float) -> dict:
        ts = now.timestamp()
        minute = int(ts // 10)
        if self._kin_at != minute:                 # la position évolue lentement
            self._kin_at, self._kin = minute, kinematics(self.size, now)
        lat, lon, speed, ambient, arrived = self._kin
        rng, n, h = self.rng, self.size, dt / 3600
        self._random_events(ts, dt, arrived)
        health = self.health(ts)
        door = self.door_left > 0
        self.door_left = np.maximum(0, self.door_left - dt)

        # Processus lents : météo (~12 h), route (~10 min), instabilité (~5 min)
        for name, tau, sigma in (("weather", 12.0, 2.5), ("road", 1 / 6, 0.08), ("wobble", 1 / 12, 1.0)):
            x, decay = getattr(self, name), np.exp(-h / tau)
            setattr(self, name, x * decay + sigma * np.sqrt(1 - decay**2) * rng.normal(size=n))
        ext = ambient + self.weather

        load = (K_ISO + K_DOOR * door) * (ext - self.temp)
        capacity = COOL_MAX * (1 - 0.018 * self.age) * health
        cooling = np.clip(K_ISO * (ext - self.temp) + GAIN * (self.temp - SETPOINT), 0, capacity)
        self.temp = self.temp + (load - cooling) * h

        instability = 0.08 + 0.45 * (1 - health)
        temperature = self.temp + instability * self.wobble
        moving = speed > 0
        vibration = np.abs(0.06 + 0.26 * moving + self.road * (0.3 + 0.7 * moving)
                           + 0.35 * (1 - health) + 0.004 * self.age)
        humidity = np.clip(55 + 1.2 * (ext - 20) * door + 2.5 * (temperature - SETPOINT), 15, 99)
        return {"ts": ts, "temperature": temperature, "humidity": humidity, "vibration": vibration,
                "lat": lat, "lon": lon, "speed": speed, "door": door.astype(float),
                "health": health}


def simulate_history(size: int, start: datetime, end: datetime):
    """Génère l'historique, jour par jour, au format des agrégats Edge (1 min)."""
    import pandas as pd
    sim = FleetSimulator(size, start)
    rng = np.random.default_rng([SEED, 7])
    now, rows, day = start, [], start.date()

    def flush():
        frame = pd.concat([pd.DataFrame(r) for r in rows], ignore_index=True)
        return _degrade(frame, rng)

    ids = np.array(sim.ids)
    while now < end:
        if now.date() != day:
            yield day, flush(), sim
            rows, day = [], now.date()
        s = sim.step(now, 60.0)
        ms = int(s["ts"] * 1000)
        noise = rng.normal(0, 0.012, size)
        std = np.abs(rng.normal(0.10, 0.008, size)) + 0.05 * (1 - s["health"])
        mean = s["temperature"] + noise
        rows.append({
            "event_id": [f"{t}-{ms}" for t in ids], "truck_id": ids,
            "window_start_ms": ms, "window_end_ms": ms + 60_000,
            "temp_mean": mean, "temp_min": mean - 2.3 * std, "temp_max": mean + 2.3 * std,
            "temp_std": std, "humidity_mean": s["humidity"], "vibration_mean": s["vibration"],
            "lat": s["lat"], "lon": s["lon"], "speed_kmh": s["speed"],
            "door_open_ratio": s["door"], "n_samples": 60, "n_rejected": 0,
            "edge_ts_ms": ms + 60_000,
        })
        now += timedelta(seconds=60)
    if rows:
        yield day, flush(), sim


def _degrade(df, rng):
    """Ajoute les défauts réels d'une transmission : pertes, valeurs nulles, doublons."""
    import pandas as pd
    df = df[rng.random(len(df)) > 0.004].reset_index(drop=True)
    df.loc[rng.random(len(df)) < 0.002, "temp_mean"] = np.nan
    df.loc[rng.random(len(df)) < 0.0008, ["temp_mean", "temp_max"]] = 85.0   # code erreur sonde
    duplicates = df[rng.random(len(df)) < 0.003]
    return pd.concat([df, duplicates], ignore_index=True)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
