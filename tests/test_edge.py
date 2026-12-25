"""Logique Edge : filtrage, agrégation, alertes, file d'attente."""
from pharmatrack.edge.outbox import Outbox
from pharmatrack.edge.processing import TruckEdge

T0 = 1_700_000_040_000       # multiple de 60 s


def msg(second, temperature, **extra):
    return {"truck_id": "TRK-001", "ts_ms": T0 + second * 1000, "temperature": temperature,
            "humidity": 50.0, "vibration": 0.3, "door_open": False, "lat": 33.5, "lon": -7.6,
            "speed_kmh": 60.0, **extra}


def test_sixty_readings_become_one_aggregate():
    edge = TruckEdge("TRK-001")
    out = [edge.process(msg(s, 5.0 + (s % 2) * 0.2))[0] for s in range(61)]
    assert [o for o in out if o] == [out[60]]
    assert out[60]["n_samples"] == 60 and out[60]["window_start_ms"] == T0
    assert abs(out[60]["temp_mean"] - 5.1) < 1e-6


def test_isolated_spike_is_rejected_without_alert():
    edge = TruckEdge("TRK-001")
    alerts = [edge.process(msg(s, 35.0 if s == 20 else 5.0))[1] for s in range(60)]
    assert not any(alerts)
    aggregate = edge.flush()
    assert aggregate["n_rejected"] == 1 and aggregate["temp_max"] == 5.0


def test_invalid_values_are_rejected():
    edge = TruckEdge("TRK-001")
    for s, bad in enumerate([None, "chaud", True, float("nan"), 999, -80]):
        assert edge.process(msg(s, bad)) == (None, None)
    assert edge.rejected == 6 and edge.flush() is None


def test_alert_on_first_reading_above_8_then_closed_with_hysteresis():
    edge = TruckEdge("TRK-001")
    temps = [7.0, 7.5, 8.0, 8.1, 8.4, 7.8, 7.6, 7.4, 7.0]
    alerts = [edge.process(msg(s, t))[1] for s, t in enumerate(temps)]
    assert [i for i, a in enumerate(alerts) if a] == [3, 7]
    assert alerts[3]["status"] == "OUVERTE" and alerts[3]["kind"] == "RUPTURE_CHAUD"
    assert alerts[7]["status"] == "CLOSE" and alerts[7]["duration_s"] == 4.0
    assert alerts[3]["alert_id"] == alerts[7]["alert_id"]


def test_sustained_jump_is_accepted_after_confirmation():
    edge = TruckEdge("TRK-001")
    for s in range(10):
        edge.process(msg(s, 5.0))
    alerts = [edge.process(msg(10 + s, 12.0))[1] for s in range(4)]
    assert [bool(a) for a in alerts] == [False, False, True, False]


def test_freezing_alert_and_late_message():
    edge = TruckEdge("TRK-001")
    assert edge.process(msg(70, 1.5))[1]["kind"] == "RISQUE_GEL"
    assert edge.process(msg(10, 20.0)) == (None, None)


def test_open_alert_is_restored_then_erased(tmp_path):
    path = str(tmp_path / "o.sqlite")
    Outbox(path).save_alert("TRK-001", {"alert_id": "a", "kind": "RUPTURE_CHAUD", "opened": T0})
    edge = TruckEdge("TRK-001")
    edge.alert = Outbox(path).open_alerts()["TRK-001"]
    assert edge.process(msg(5, 8.5))[1] is None                  # pas de seconde ouverture
    assert edge.process(msg(6, 7.0))[1]["alert_id"] == "a"
    Outbox(path).save_alert("TRK-001", None)
    assert Outbox(path).open_alerts() == {}


def test_outbox_survives_restart_and_forgets_only_acked(tmp_path):
    path = str(tmp_path / "o.sqlite")
    box = Outbox(path)
    first = box.add("t", "k", "1")
    box.add("t", "k", "2")
    box.ack(first)
    reopened = Outbox(path)
    assert [r[3] for r in reopened.pending()] == ["2"] and len(reopened) == 1
