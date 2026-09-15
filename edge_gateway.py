"""
Edge Gateway

Runs on the edge node (here: localhost). Responsibilities:
  - Simulate environmental sensors (temperature / humidity / light) + a fan actuator.
  - Collect, normalise and aggregate readings into batch_telemetry (per framework).
  - Publish heartbeat periodically.
  - Subscribe to cloud commands, execute them on the actuator, and reply with cmdack.
  - Local anomaly detection (Edge LLM): when temperature crosses threshold, run a
    local inference that explains the anomaly and suggests a corrective command,
    then publish an alert + llm_result to the cloud.

If EDGE_LLM_BASE_URL points to an Ollama server, the Edge LLM calls the real
model; otherwise it uses a deterministic built-in heuristic so the demo runs
with zero external dependencies.
"""
import json
import logging
import os
import random
import threading
import time
import uuid

import paho.mqtt.client as mqtt

import config

logger = logging.getLogger("edge")

# Sensor catalogue simulated at this edge
SENSORS = [
    {"device_id": "DEV-T01", "metric": "temperature", "unit": "celsius", "base": 26.0, "jitter": 0.8, "min": -10, "max": 60},
    {"device_id": "DEV-H01", "metric": "humidity", "unit": "%RH", "base": 60.0, "jitter": 1.5, "min": 0, "max": 100},
    {"device_id": "DEV-L01", "metric": "light", "unit": "lux", "base": 420.0, "jitter": 25.0, "min": 0, "max": 2000},
]
ACTUATOR = {"device_id": "DEV-F01", "metric": "fan", "unit": "rpm"}

# Editable runtime state (device_id -> latest metric value)
state = {s["device_id"]: float(s["base"]) for s in SENSORS}
state_seq = {s["device_id"]: 0 for s in SENSORS}
actuator_state = {"speed": 0, "on": False}
temp_window = []  # rolling window for Edge LLM context

# Hot-reloadable config: updated by cloud /cloud/config/{edge_id} push, applied live.
runtime = {
    "temp_threshold": config.TEMP_ALERT_THRESHOLD,
    "batch_window": config.BATCH_WINDOW,
    "heartbeat_interval": config.HEARTBEAT_INTERVAL,
}
runtime_lock = threading.Lock()

# Currently loaded model descriptor (from cloud /cloud/model/{edge_id} push).
loaded_model = {"model_id": None, "rules": {}}
model_lock = threading.Lock()

# Anomaly alert hysteresis + cooldown (Step 4)
ALERT_COOLDOWN = 30.0
last_alert_ts = 0.0
prev_over = False


def _new_client():
    cid = f"edge-{config.EDGE_ID}-{uuid.uuid4().hex[:6]}"
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=mqtt.MQTTv311)
    return c


def _publish(c, topic, msg_type, payload, qos=1):
    """Crash-safe publish: never raises on a disconnected client (so a broker
    outage does not kill the edge loop — it simply skips until reconnected)."""
    if c is None or not c.is_connected():
        return False
    envelope = {
        "schema_version": "1.0",
        "trace_id": uuid.uuid4().hex,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "project": config.PROJECT,
        "edge_id": config.EDGE_ID,
        "device_id": payload.get("device_id", ""),
        "msg_type": msg_type,
        "payload": payload,
    }
    try:
        c.publish(topic, json.dumps(envelope), qos=qos)
        return True
    except Exception as e:
        logger.warning("publish failed (%s): %s", topic, e)
        return False


# ----------------------------------------------------------------------------
# Edge LLM (local inference)
# ----------------------------------------------------------------------------
def edge_llm_infer(values, metric="temperature", threshold=None):
    """Local LLM inference: anomaly explanation + recommendation.

    threshold must be passed explicitly (caller reads runtime["temp_threshold"]);
    the loaded model descriptor (from a cloud model push) is applied live.
    """
    if threshold is None:
        with runtime_lock:
            threshold = runtime["temp_threshold"]
    with model_lock:
        model_desc = dict(loaded_model)
    t0 = time.time()
    if config.EDGE_LLM_BASE_URL and config.EDGE_LLM_MODEL:
        try:
            import urllib.request
            prompt = (
                f"环境监控中，指标 {metric} 最近观测值 {values}，阈值为 {threshold}。"
                f"请简要判断异常原因并给出处理建议（中文，50字内）。"
            )
            body = json.dumps({
                "model": config.EDGE_LLM_MODEL,
                "prompt": prompt,
                "stream": True,
                "options": {"temperature": 0.3, "num_predict": 96},
            }).encode()
            req = urllib.request.Request(
                config.EDGE_LLM_BASE_URL.rstrip("/") + "/api/generate",
                data=body, headers={"Content-Type": "application/json"}, method="POST",
            )
            with urllib.request.urlopen(req, timeout=8) as r:
                resp = json.loads(r.read().decode())
            text = resp.get("response", "")
            model = config.EDGE_LLM_MODEL
        except Exception as e:  # fall back to heuristic if LLM unreachable
            logger.warning("Edge LLM call failed (%s); using heuristic", e)
            text, model = _heuristic(values, metric, threshold)
    else:
        text, model = _heuristic(values, metric, threshold)

    # Apply cloud-pushed model descriptor when present (live effect, testable).
    if model_desc.get("model_id"):
        model = model_desc["model_id"]
        note = (model_desc.get("rules") or {}).get("note", "")
        if note:
            text = f"{text} {note}"

    latest = values[-1] if values else 0.0
    return {
        "inference_id": "INF-" + uuid.uuid4().hex[:12],
        "task": "anomaly_explanation",
        "edge_id": config.EDGE_ID,
        "device_id": "DEV-T01",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "result": {
            "anomaly_score": round(min(1.0, (latest - threshold) / max(1.0, threshold * 0.3)), 3),
            "label": "温度超过阈值",
            "root_cause": text,
            "recommendation": "建议远程启动备用风机并通知运维人员现场检查。",
            "suggested_commands": [{"action": "fan_control", "params": {"speed": 100, "device_id": "DEV-F01"}}],
            "confidence": 0.85,
        },
        "latency_ms": int((time.time() - t0) * 1000),
        "model": model,
    }


def _heuristic(values, metric, threshold):
    latest = values[-1] if values else 0.0
    if any(v > threshold for v in values[-3:]):
        cause = (f"近期{metric}持续高于阈值{threshold}（当前{latest:.1f}），"
                 "可能为散热风扇故障、空调停机或现场热源增加所致。")
    else:
        cause = f"{metric}波动在正常范围（当前{latest:.1f}），未见明显异常。"
    return cause, "edge-heuristic-llm-v1"


# ----------------------------------------------------------------------------
# Simulation + publish loop
# ----------------------------------------------------------------------------
def simulate_step():
    """Advance sensor values (mean-reverting random walk) + occasional spike."""
    for s in SENSORS:
        cur = state[s["device_id"]]
        # Mean reversion toward the sensor baseline keeps values realistic over time.
        nxt = cur + random.uniform(-s["jitter"], s["jitter"]) + 0.05 * (s["base"] - cur)
        # small chance of a temperature spike to exercise the anomaly path
        if s["metric"] == "temperature" and random.random() < 0.03:
            with runtime_lock:
                th = runtime["temp_threshold"]
            nxt = random.uniform(th + 1, th + 6)
        nxt = max(s["min"], min(s["max"], nxt))
        state[s["device_id"]] = round(nxt, 2)
        state_seq[s["device_id"]] += 1


def publish_batch(client):
    points = []
    for s in SENSORS:
        points.append({
            "metric": s["metric"], "value": state[s["device_id"]],
            "unit": s["unit"], "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "seq": state_seq[s["device_id"]], "device_id": s["device_id"],
        })
    payload = {
        "device_id": "EDGE-AGG",
        "window_start": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "points": points,
    }
    _publish(client, config.t_edge_batch(), "batch_telemetry", payload)
    logger.info("published batch_telemetry: %s", {p["metric"]: p["value"] for p in points})


def publish_heartbeat(client):
    payload = {
        "device_id": config.EDGE_ID,
        "status": "online",
        "devices": [s["device_id"] for s in SENSORS] + [ACTUATOR["device_id"]],
        "cpu_load": round(random.uniform(5, 40), 1),
        "uptime_sec": int(time.time() - START),
    }
    _publish(client, config.t_edge_heartbeat(), "heartbeat", payload)
    logger.info("published heartbeat")


def check_anomaly(client):
    """Edge-local anomaly detection + Edge LLM explanation (with hysteresis + cooldown)."""
    global last_alert_ts, prev_over
    with runtime_lock:
        threshold = runtime["temp_threshold"]
    temp = state["DEV-T01"]
    temp_window.append(temp)
    if len(temp_window) > 30:
        temp_window.pop(0)
    over = temp > threshold
    now = time.time()
    # Alert only on a crossing (rising edge) after the cooldown window — avoids a
    # flood of identical alerts while temperature stays above threshold.
    if over and (not prev_over) and (now - last_alert_ts) >= ALERT_COOLDOWN and len(temp_window) >= 3:
        result = edge_llm_infer(temp_window[-6:], metric="temperature", threshold=threshold)
        # publish alert
        _publish(client, config.t_edge_alert(), "alert", {
            "device_id": "DEV-T01", "metric": "temperature", "value": temp,
            "level": "warning", "rule": f"temperature>{threshold}",
            "message": result["result"]["label"],
        })
        # publish llm_result
        _publish(client, config.t_edge_llm(), "llm_result", result)
        logger.warning("ANOMALY | temp=%.2f | LLM(%s): %s", temp, result["model"], result["result"]["root_cause"])
        last_alert_ts = now
    prev_over = over


def on_connect(client, userdata, flags, reason_code, properties=None):
    logger.info("connected to broker (rc=%s)", reason_code)
    client.subscribe(config.t_cloud_cmd_wildcard(), qos=1)
    client.subscribe(config.t_cloud_config(config.EDGE_ID), qos=1)
    client.subscribe(config.t_cloud_model(config.EDGE_ID), qos=1)
    # On every (re)connect, explicitly request the current cloud model so the edge
    # always converges to the latest model/threshold even after a restart. QoS0
    # model pushes can be missed, so the explicit request guarantees redelivery.
    _publish(client, config.t_edge_model_request(config.EDGE_ID), "model_request", {})


def on_disconnect(client, userdata, flags, reason_code, properties=None):
    # paho's loop_start() + reconnect_delay_set() already perform automatic
    # reconnection; no manual reconnect thread (avoids a disconnect/reconnect storm).
    logger.warning("broker disconnected (rc=%s)", reason_code)


def on_message(client, userdata, msg):
    topic = msg.topic
    try:
        env = json.loads(msg.payload.decode())
        p = env.get("payload", {})
    except Exception:
        logger.warning("bad command payload on %s", topic)
        return
    # Command from cloud -> execute on actuator
    if topic.startswith(f"{config.PROJECT}/cloud/cmd/"):
        action = topic.rsplit("/", 1)[-1]
        device_id = p.get("device_id") or (topic.split("/")[4] if len(topic.split("/")) > 4 else "")
        command_id = p.get("command_id", "CMD-UNKNOWN")
        logger.info("received command %s action=%s params=%s", command_id, action, p.get("params"))
        execute_command(action, p.get("params", {}))
        ack = {
            "command_id": command_id, "status": "success", "action": action,
            "device_id": device_id,
            "result": {"fan_speed": actuator_state["speed"], "on": actuator_state["on"]},
            "latency_ms": random.randint(20, 120),
        }
        try:
            if client.is_connected():
                client.publish(config.t_cmd_ack(config.EDGE_ID, device_id, command_id), json.dumps({
                    "schema_version": "1.0", "trace_id": uuid.uuid4().hex,
                    "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "project": config.PROJECT, "edge_id": config.EDGE_ID, "device_id": device_id,
                    "msg_type": "cmdack", "payload": ack,
                }), qos=1)
        except Exception as e:
            logger.warning("cmdack publish failed: %s", e)
        logger.info("sent cmdack for %s", command_id)
    elif topic == config.t_cloud_config(config.EDGE_ID):
        # Apply hot-reloadable config live (threshold / batch / heartbeat intervals).
        with runtime_lock:
            if "temp_threshold" in p:
                runtime["temp_threshold"] = float(p["temp_threshold"])
            if "batch_window" in p:
                runtime["batch_window"] = float(p["batch_window"])
            if "heartbeat_interval" in p:
                runtime["heartbeat_interval"] = float(p["heartbeat_interval"])
        logger.info("applied runtime config: %s",
                    {k: runtime[k] for k in ("temp_threshold", "batch_window", "heartbeat_interval")})
    elif topic == config.t_cloud_model(config.EDGE_ID):
        with model_lock:
            loaded_model["model_id"] = p.get("model_id", "cloud-heuristic-unknown")
            loaded_model["rules"] = p.get("rules", {})
        logger.info("applied model: %s (rules=%s)", loaded_model["model_id"], loaded_model["rules"])


def execute_command(action, params):
    if action == "fan_control":
        speed = int(params.get("speed", 0))
        actuator_state["speed"] = max(0, min(100, speed))
        actuator_state["on"] = actuator_state["speed"] > 0
        logger.info("actuator: fan speed set to %s", actuator_state["speed"])


def run_edge():
    global START
    START = time.time()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [edge] %(message)s")
    client = _new_client()
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(2, 30)
    client.connect(config.BROKER_HOST, config.BROKER_PORT, keepalive=30)
    client.loop_start()

    last_batch = last_heartbeat = last_anom = time.time()
    try:
        while True:
            simulate_step()
            now = time.time()
            with runtime_lock:
                batch_window = runtime["batch_window"]
                heartbeat_interval = runtime["heartbeat_interval"]
            if now - last_batch >= batch_window:
                publish_batch(client)
                last_batch = now
            if now - last_heartbeat >= heartbeat_interval:
                publish_heartbeat(client)
                last_heartbeat = now
            if now - last_anom >= 2.0:  # check anomaly every 2s
                check_anomaly(client)
                last_anom = now
            time.sleep(config.TELEMETRY_INTERVAL)
    except KeyboardInterrupt:
        pass
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    run_edge()
