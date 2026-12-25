"""Simulateur : cohérence des trajets et comportement thermique."""
from datetime import date, datetime, timedelta, timezone

import numpy as np

from pharmatrack.common.reference import fleet, trips_for_day
from pharmatrack.iot.physics import FleetSimulator, simulate_history
from pharmatrack.iot.scenarios import apply_command

NOON = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)


def test_trips_are_deterministic_and_never_overlap():
    for i in range(len(fleet(20))):
        previous_end = None
        for d in range(60):
            day = date(2026, 1, 1) + timedelta(days=d)
            for trip in trips_for_day(i, day, 20):
                assert trip["departure"] < trip["actual_arrival"]
                assert trip["departure"].date() == day
                assert previous_end is None or trip["departure"] >= previous_end
                previous_end = max(trip["actual_arrival"], trip["planned_arrival"])


def run(sim, minutes, start=NOON):
    out = []
    for s in range(minutes * 6):
        out.append(sim.step(start + timedelta(seconds=10 * s), 10.0)["temperature"].copy())
    return np.array(out)


def test_healthy_fleet_stays_cold_and_critical_fault_breaks_the_chain():
    sim = FleetSimulator(6, NOON)
    sim._random_events = lambda *a: None
    assert run(sim, 60).max() < 8
    assert apply_command(sim, {"truck_id": "TRK-002", "scenario": "critique"},
                         (NOON + timedelta(hours=1)).timestamp())
    temps = run(sim, 14, NOON + timedelta(hours=1))
    assert temps[:, 1].max() > 8 and np.delete(temps, 1, axis=1).max() < 8


def test_unknown_commands_are_refused():
    sim = FleetSimulator(2, NOON)
    assert not apply_command(sim, {"truck_id": "X", "scenario": "rapide"}, 0)
    assert not apply_command(sim, {"truck_id": "TRK-001", "scenario": "rm -rf"}, 0)


def test_history_contains_breaches_and_transmission_defects():
    frames = [f for _, f, _ in simulate_history(20, NOON - timedelta(days=4), NOON)]
    import pandas as pd
    df = pd.concat(frames)
    rate = (df.temp_max.between(8, 80)).mean()
    assert 0.002 < rate < 0.12
    assert df.event_id.duplicated().any() and df.temp_mean.isna().any()
