"""Données de référence : villes desservies, hôpitaux, flotte et plannings.

Tout est déterministe (graine fixe) : le simulateur temps réel et la base
Cassandra partagent donc exactement les mêmes trajets sans se parler.
"""
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from math import asin, cos, radians, sin, sqrt

import numpy as np

from .config import SEED

# ville: (latitude, longitude, température moyenne simulée en °C, établissement desservi)
CITIES = {
    "Casablanca": (33.573, -7.590, 24, "CHU Ibn Rochd"),
    "Rabat": (34.021, -6.842, 23, "CHU Ibn Sina"),
    "Fès": (34.033, -5.000, 27, "CHU Hassan II"),
    "Marrakech": (31.629, -7.981, 30, "CHU Mohammed VI"),
    "Tanger": (35.759, -5.834, 22, "CHU Mohammed VI Tanger"),
    "Agadir": (30.428, -9.598, 24, "CHU Souss-Massa"),
    "Meknès": (33.895, -5.547, 26, "Hôpital Mohammed V Meknès"),
    "Béni Mellal": (32.337, -6.350, 29, "Hôpital régional Béni Mellal"),
    "El Jadida": (33.231, -8.500, 23, "Hôpital Mohammed V El Jadida"),
    "Settat": (33.001, -7.617, 26, "Hôpital Hassan II Settat"),
}
HOMES = ["Casablanca", "Rabat", "Fès", "Marrakech", "Meknès"]
PRODUCTS = [("Vaccin grippe", 450_000), ("Insuline", 700_000), ("Vaccin ROR", 520_000),
            ("Vaccin hépatite B", 600_000), ("Anticorps monoclonaux", 2_400_000)]
MODELS = ["Carrier Vector 1550", "Thermo King SLXi", "Carrier Supra 850", "Thermo King T-800"]
SPEED_KMH = 65.0
MAX_LEG_KM = 330.0


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    a, b = radians(lat1), radians(lat2)
    h = sin((b - a) / 2) ** 2 + cos(a) * cos(b) * sin(radians(lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * asin(sqrt(h))


def road_km(a: str, b: str) -> float:
    return 1.25 * haversine_km(*CITIES[a][:2], *CITIES[b][:2])


def nearest_city(lat: float, lon: float):
    name = min(CITIES, key=lambda n: haversine_km(lat, lon, *CITIES[n][:2]))
    return name, haversine_km(lat, lon, *CITIES[name][:2])


@lru_cache
def fleet(size: int) -> tuple:
    rng = np.random.default_rng(SEED)
    return tuple({
        "truck_id": f"TRK-{i + 1:03d}",
        "home_city": HOMES[i % len(HOMES)],
        "fridge_model": MODELS[int(rng.integers(len(MODELS)))],
        "fridge_age_years": round(float(rng.uniform(0.5, 12)), 1),
        "capacity_kg": int(rng.choice([3500, 7500, 12000])),
    } for i in range(size))


@lru_cache(maxsize=8192)
def trips_for_day(truck_index: int, day: date, size: int) -> tuple:
    """Deux trajets par jour : dépôt -> hôpital, puis retour (sans chevauchement)."""
    truck = fleet(size)[truck_index]
    rng = np.random.default_rng([SEED, truck_index, day.toordinal()])
    home = truck["home_city"]
    choices = [n for n in CITIES if n != home and road_km(home, n) <= MAX_LEG_KM]
    dest = choices[int(rng.integers(len(choices)))]
    departure = (datetime.combine(day, datetime.min.time(), timezone.utc)
                 + timedelta(minutes=int(rng.integers(5 * 60, 9 * 60))))
    trips = []
    for leg, (a, b) in enumerate([(home, dest), (dest, home)], start=1):
        km = road_km(a, b)
        planned = timedelta(hours=km / SPEED_KMH)
        actual = planned * float(np.clip(rng.normal(1.06, 0.08), 0.92, 1.4))
        product, value = PRODUCTS[int(rng.integers(len(PRODUCTS)))]
        trips.append({
            "trip_id": f"{truck['truck_id']}-{day:%Y%m%d}-{leg}",
            "truck_id": truck["truck_id"], "origin": a, "destination": b,
            "hospital": CITIES[b][3], "product": product,
            "cargo_value_mad": int(value * rng.uniform(0.5, 1.5)),
            "distance_km": round(km, 1),
            "driver_name": f"Chauffeur {truck_index + 1:02d}",
            "departure": departure.replace(microsecond=0),
            "planned_arrival": (departure + planned).replace(microsecond=0),
            "actual_arrival": (departure + actual).replace(microsecond=0),
        })
        departure = departure + actual + timedelta(minutes=int(rng.integers(45, 120)))
    return tuple(trips)
