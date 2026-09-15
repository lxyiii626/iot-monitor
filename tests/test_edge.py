"""Edge-side behavioural tests: hot-reload threshold + model application."""
import json
import edge_gateway as eg
import config


def _alert_topics(fc):
    return [t for t, _ in fc.pub if "alert" in t]


def test_threshold_hot_update_behavioural(fake_client):
    # threshold = 40, temp = 35 -> below threshold, NO alert
    eg.runtime["temp_threshold"] = 40.0
    eg.prev_over = False
    eg.last_alert_ts = 0.0
    eg.state["DEV-T01"] = 35.0
    eg.temp_window[:] = [35.0, 35.0, 35.0]
    eg.check_anomaly(fake_client)
    assert not _alert_topics(fake_client), "should NOT alert when 35<40"

    # threshold = 30, temp = 35 -> crossing above, alert fires
    eg.runtime["temp_threshold"] = 30.0
    eg.prev_over = False
    eg.last_alert_ts = 0.0
    eg.state["DEV-T01"] = 35.0
    eg.check_anomaly(fake_client)
    assert _alert_topics(fake_client), "should alert when 35>30"


def test_model_changes_inference_output(fake_client):
    r1 = eg.edge_llm_infer([31, 32, 33], metric="temperature", threshold=30.0)
    assert r1["model"] == "edge-heuristic-llm-v1"

    # push a cloud model descriptor -> output must change observably
    eg.loaded_model["model_id"] = "M-CLOUD-1"
    eg.loaded_model["rules"] = {"note": "[RULE-X]"}
    r2 = eg.edge_llm_infer([31, 32, 33], metric="temperature", threshold=30.0)
    assert r2["model"] == "M-CLOUD-1"
    assert "[RULE-X]" in r2["result"]["root_cause"]
    assert r2["result"]["root_cause"] != r1["result"]["root_cause"]


def test_config_push_applies(fake_client):
    env = {"msg_type": "config", "payload": {"temp_threshold": 42.0}}
    msg = __import__("paho.mqtt.client", fromlist=["MQTTMessage"]).MQTTMessage(
        topic=config.t_cloud_config(config.EDGE_ID).encode())
    msg.payload = json.dumps(env).encode()
    eg.on_message(fake_client, None, msg)
    assert eg.runtime["temp_threshold"] == 42.0


def test_model_push_applies(fake_client):
    env = {"msg_type": "model", "payload": {"model_id": "M-X", "rules": {"note": "n"}}}
    msg = __import__("paho.mqtt.client", fromlist=["MQTTMessage"]).MQTTMessage(
        topic=config.t_cloud_model(config.EDGE_ID).encode())
    msg.payload = json.dumps(env).encode()
    eg.on_message(fake_client, None, msg)
    assert eg.loaded_model["model_id"] == "M-X"
