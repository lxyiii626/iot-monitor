"""Cloud LLM analysis + first-seen model push (re-push / QoS0 coverage)."""
import json
import cloud_services as cs
import cloud_llm as cl
import config


def test_analyze_produces_model_with_alert_count():
    model = cl.analyze([{"edge_id": "E1", "alert_count": 5, "latest_temp": 35}])
    assert model["model_id"] == "cloud-heuristic-v1"
    assert "5" in model["rules"]["note"]


def test_should_push_logic():
    cl.analyze([])                        # seed a model so push is allowed
    assert cl.should_push("E1", force=True)
    cl.mark_pushed("E1")
    assert not cl.should_push("E1", force=False)   # within REPUSH_INTERVAL


def test_first_seen_edge_gets_model_pushed(make_msg, fake_client):
    cs.cmd_client = fake_client
    cl.analyze([])                 # seed a model
    cl.pushed.clear()
    # first telemetry from a brand-new edge -> model must be pushed once
    pts = [{"device_id": "DEV-T01", "metric": "temperature", "value": 25.0,
            "unit": "celsius", "ts": "2026-01-01T00:00:00Z"}]
    env = {"msg_type": "batch_telemetry", "edge_id": "EGW-NEW",
           "payload": {"points": pts}}
    cs.on_ingest_message(None, None, make_msg(config.t_edge_batch("EGW-NEW"), env))
    model_pubs = [t for t, _ in fake_client.pub if t == config.t_cloud_model("EGW-NEW")]
    assert len(model_pubs) == 1
    # second telemetry from same edge -> no duplicate push (already pushed)
    cs.on_ingest_message(None, None, make_msg(config.t_edge_batch("EGW-NEW"), env))
    model_pubs2 = [t for t, _ in fake_client.pub if t == config.t_cloud_model("EGW-NEW")]
    assert len(model_pubs2) == 1
