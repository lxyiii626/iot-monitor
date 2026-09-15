"""Cloud-side tests: composite keys, sampling timestamp, aggregation, pagination."""
import json
import cloud_services as cs
import config


def _batch_msg(make_msg, edge_id, points):
    env = {"msg_type": "batch_telemetry", "edge_id": edge_id,
           "payload": {"points": points}}
    return make_msg(config.t_edge_batch(edge_id), env)


def test_composite_keys_no_cross_talk(make_msg, app_client):
    # Two edges, identical device_id -> must NOT overwrite each other.
    pa = [{"device_id": "DEV-T01", "metric": "temperature", "value": 31.0,
           "unit": "celsius", "ts": "2026-01-01T00:00:00Z"}]
    pb = [{"device_id": "DEV-T01", "metric": "temperature", "value": 99.0,
           "unit": "celsius", "ts": "2026-01-01T00:00:00Z"}]
    cs.on_ingest_message(None, None, _batch_msg(make_msg, "EGW-A", pa))
    cs.on_ingest_message(None, None, _batch_msg(make_msg, "EGW-B", pb))

    assert cs.latest[("EGW-A", "DEV-T01", "temperature")]["value"] == 31.0
    assert cs.latest[("EGW-B", "DEV-T01", "temperature")]["value"] == 99.0
    assert cs.registry[("EGW-A", "DEV-T01")]["edge_id"] == "EGW-A"
    assert cs.registry[("EGW-B", "DEV-T01")]["edge_id"] == "EGW-B"

    # REST reflects the split, with edge_id in the key
    data = app_client.get("/api/latest").get_json()["metrics"]
    assert "EGW-A/DEV-T01/temperature" in data
    assert "EGW-B/DEV-T01/temperature" in data
    assert data["EGW-A/DEV-T01/temperature"]["value"] == 31.0


def test_sampling_timestamp_used(make_msg, app_client):
    # point ts is 60s before "now"; must be stored as-is, not arrival time.
    pts = [{"device_id": "DEV-T01", "metric": "temperature", "value": 25.0,
            "unit": "celsius", "ts": "2020-01-01T00:00:00Z"}]
    cs.on_ingest_message(None, None, _batch_msg(make_msg, "EGW-A", pts))
    rows = app_client.get("/api/telemetry?edge_id=EGW-A&limit=10").get_json()["data"]
    assert any(r["ts"] == "2020-01-01T00:00:00Z" for r in rows)


def test_aggregation_avg(make_msg, app_client):
    vals = [10.0, 20.0, 30.0]
    for i, v in enumerate(vals):
        pts = [{"device_id": "DEV-T01", "metric": "temperature", "value": v,
                "unit": "celsius", "ts": f"2026-01-01T00:0{i}:00Z"}]
        cs.on_ingest_message(None, None, _batch_msg(make_msg, "EGW-A", pts))
    res = app_client.get("/api/telemetry?edge_id=EGW-A&metric=temperature"
                         "&agg=avg&bucket=100000").get_json()
    assert res["agg"] == "avg"
    assert abs(res["data"][0]["value"] - 20.0) < 1e-6


def test_pagination_after_id(make_msg, app_client):
    # 5 rows with the SAME ts -> after_id must not drop any row.
    for _ in range(5):
        pts = [{"device_id": "DEV-T01", "metric": "temperature", "value": 12.0,
                "unit": "celsius", "ts": "2026-01-01T00:00:00Z"}]
        cs.on_ingest_message(None, None, _batch_msg(make_msg, "EGW-A", pts))
    first = app_client.get("/api/telemetry?edge_id=EGW-A&limit=2").get_json()
    assert len(first["data"]) == 2
    assert first["next_after_id"] is not None
    seen = {r["id"] for r in first["data"]}
    second = app_client.get(
        f"/api/telemetry?edge_id=EGW-A&after_id={first['next_after_id']}&limit=2").get_json()
    assert len(second["data"]) == 2
    assert not (seen & {r["id"] for r in second["data"]})   # no overlap


def test_edges_endpoint(make_msg, app_client):
    pts = [{"device_id": "DEV-T01", "metric": "temperature", "value": 25.0,
            "unit": "celsius", "ts": "2026-01-01T00:00:00Z"}]
    cs.on_ingest_message(None, None, _batch_msg(make_msg, "EGW-Z", pts))
    edges = app_client.get("/api/edges").get_json()["edges"]
    assert any(e["edge_id"] == "EGW-Z" for e in edges)


def test_model_request_repushes(make_msg, app_client, fake_client):
    # A restarted edge requests the current model on (re)connect; the cloud must
    # force-push it immediately (model re-push after restart — acceptance item 5).
    import cloud_llm
    cloud_llm.analyze([])               # seed a model so there is something to push
    prev = cs.cmd_client
    cs.cmd_client = fake_client
    try:
        env = {"msg_type": "model_request", "edge_id": "EGW-R", "payload": {}}
        cs.on_ingest_message(None, None, make_msg(config.t_edge_model_request("EGW-R"), env))
    finally:
        cs.cmd_client = prev
    topics = [t for (t, _) in fake_client.pub]
    assert config.t_cloud_model("EGW-R") in topics
    assert "EGW-R" in cloud_llm.pushed
