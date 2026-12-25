"""Pannes injectables pendant une démonstration."""
from .physics import FleetSimulator

# scénario : (durée de dégradation s, santé finale, maintien s, ouverture de porte s)
SCENARIOS = {
    "lente": (2 * 3600, 0.10, 3600, 0),
    "rapide": (300, 0.05, 2400, 0),
    "critique": (1, 0.0, 900, 900),
    "porte": (0, 1.0, 0, 1200),
}


def apply_command(sim: FleetSimulator, command: dict, ts: float) -> bool:
    truck, scenario = command.get("truck_id"), command.get("scenario")
    if truck not in sim.ids:
        return False
    i = sim.ids.index(truck)
    if scenario == "reparer":
        sim.repair(i, ts)
        sim.door_left[i] = 0
        return True
    if scenario not in SCENARIOS:
        return False
    ramp, floor, hold, door = SCENARIOS[scenario]
    if floor < 1:
        sim.start_fault(i, ts, ramp, floor, hold)
    sim.door_left[i] = max(sim.door_left[i], door)
    return True
