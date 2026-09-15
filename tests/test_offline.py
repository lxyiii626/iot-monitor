"""Offline sweep: stale edges/devices marked offline; fresh ones stay online."""
from datetime import datetime, timezone
import cloud_services as cs


def test_offline_sweep_marks_stale():
    cs.edges["EGW-OLD"] = {"last_seen": "2000-01-01T00:00:00Z", "online": True}
    cs.registry[("EGW-OLD", "DEV-T01")] = {
        "edge_id": "EGW-OLD", "device_id": "DEV-T01",
        "last_seen": "2000-01-01T00:00:00Z", "online": True, "type": "temperature"}
    cs._sweep_once()
    assert cs.edges["EGW-OLD"]["online"] is False
    assert cs.registry[("EGW-OLD", "DEV-T01")]["online"] is False


def test_offline_sweep_keeps_fresh():
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    cs.edges["EGW-NEW"] = {"last_seen": now_iso, "online": True}
    cs._sweep_once()
    assert cs.edges["EGW-NEW"]["online"] is True
