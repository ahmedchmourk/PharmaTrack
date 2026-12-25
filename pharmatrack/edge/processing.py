"""A3 — Logique Edge pure (sans réseau) : filtrage, agrégation, détection."""
from collections import deque
from statistics import fmean, median, pstdev

from ..common.config import TEMP_CLOSE, TEMP_MAX, TEMP_MIN

SENSOR_RANGE = (-40.0, 60.0)
MAX_JUMP = 3.0          # écart maximal plausible à la médiane récente (°C)
CONFIRM = 3             # sauts consécutifs cohérents => changement réel, pas un parasite


class TruckEdge:
    """État local d'un camion : une fenêtre d'agrégation et une alerte ouverte au plus."""

    def __init__(self, truck_id: str, window_s: int = 60):
        self.truck_id, self.window_ms = truck_id, window_s * 1000
        self.recent, self.suspects = deque(maxlen=15), []
        self.samples, self.rejected, self.start = [], 0, None
        self.alert = None

    def is_valid(self, value) -> bool:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        if not SENSOR_RANGE[0] <= value <= SENSOR_RANGE[1]:
            return False
        if self.recent and abs(value - median(self.recent)) > MAX_JUMP:
            if self.suspects and abs(value - self.suspects[-1]) > MAX_JUMP:
                self.suspects = []
            self.suspects.append(value)
            if len(self.suspects) < CONFIRM:
                return False
            self.recent.clear()
        self.suspects = []
        self.recent.append(value)
        return True

    def process(self, m: dict):
        """Traite une mesure. Retourne (agrégat de la fenêtre close | None, alerte | None)."""
        start = m["ts_ms"] - m["ts_ms"] % self.window_ms
        if self.start is not None and start < self.start:
            return None, None                              # mesure en retard : fenêtre déjà émise
        aggregate = self.flush() if self.start is not None and start > self.start else None
        self.start = start
        if not self.is_valid(m.get("temperature")):
            self.rejected += 1
            return aggregate, None
        self.samples.append(m)
        return aggregate, self._detect(m)

    def _detect(self, m: dict):
        t, ts = m["temperature"], m["ts_ms"]
        base = {"truck_id": self.truck_id, "temperature": t, "sensor_ts_ms": ts,
                "lat": m.get("lat"), "lon": m.get("lon")}
        if self.alert is None:
            kind = "RUPTURE_CHAUD" if t > TEMP_MAX else "RISQUE_GEL" if t < TEMP_MIN else None
            if kind is None:
                return None
            self.alert = {"alert_id": f"{self.truck_id}-{ts}", "kind": kind, "opened": ts}
            return {**base, "alert_id": self.alert["alert_id"], "kind": kind,
                    "status": "OUVERTE", "duration_s": 0.0}
        closed = t < TEMP_CLOSE if self.alert["kind"] == "RUPTURE_CHAUD" else t > TEMP_MIN + 0.5
        if not closed:
            return None
        event = {**base, "alert_id": self.alert["alert_id"], "kind": self.alert["kind"],
                 "status": "CLOSE", "duration_s": (ts - self.alert["opened"]) / 1000}
        self.alert = None
        return event

    def flush(self):
        """Agrège la fenêtre courante : ~60 mesures brutes deviennent 1 message."""
        samples, rejected, start = self.samples, self.rejected, self.start
        self.samples, self.rejected = [], 0
        if not samples:
            return None
        temps = [s["temperature"] for s in samples]
        last = samples[-1]

        def mean(key):
            values = [s[key] for s in samples if isinstance(s.get(key), (int, float))]
            return round(fmean(values), 4) if values else None

        return {
            "event_id": f"{self.truck_id}-{start}", "truck_id": self.truck_id,
            "window_start_ms": start, "window_end_ms": start + self.window_ms,
            "temp_mean": round(fmean(temps), 4), "temp_min": min(temps), "temp_max": max(temps),
            "temp_std": round(pstdev(temps), 4), "humidity_mean": mean("humidity"),
            "vibration_mean": mean("vibration"), "lat": last.get("lat"), "lon": last.get("lon"),
            "speed_kmh": last.get("speed_kmh"), "door_open_ratio": mean("door_open"),
            "n_samples": len(samples), "n_rejected": rejected,
        }
