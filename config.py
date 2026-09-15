"""
Central configuration for the MQTT cloud-edge monitoring system.
All values can be overridden by environment variables. Defaults are safe for a
localhost demo. No secrets are committed; production should inject MQTT/DB
credentials via environment and enable mTLS + ACL.
"""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(r"C:/Users/李向阳/AppData/Local/iot-monitor/data")
DATA_DIR.mkdir(parents=True, exist_ok=True)

# MQTT broker
BROKER_HOST = os.getenv("BROKER_HOST", "127.0.0.1")
BROKER_PORT = int(os.getenv("BROKER_PORT", "1883"))

# Namespace / identity
PROJECT = os.getenv("PROJECT", "env")
EDGE_ID = os.getenv("EDGE_ID", "EGW-001")

# Edge gateway behaviour
TELEMETRY_INTERVAL = float(os.getenv("TELEMETRY_INTERVAL", "1.0"))   # per-device publish period (s)
BATCH_WINDOW = float(os.getenv("BATCH_WINDOW", "5.0"))              # edge aggregation window (s)
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "15.0"))  # edge heartbeat period (s)
TEMP_ALERT_THRESHOLD = float(os.getenv("TEMP_ALERT_THRESHOLD", "30.0"))  # anomaly trigger (celsius)

# Cloud / web
WEB_HOST = os.getenv("WEB_HOST", "127.0.0.1")
WEB_PORT = int(os.getenv("WEB_PORT", "5080"))
DB_PATH = os.getenv("DB_PATH", str(DATA_DIR / "cloud.db"))

# Optional: local LLM endpoint (Ollama). If empty, edge uses a built-in heuristic LLM.
EDGE_LLM_BASE_URL = os.getenv("EDGE_LLM_BASE_URL", "")   # e.g. http://127.0.0.1:11434
EDGE_LLM_MODEL = os.getenv("EDGE_LLM_MODEL", "")

# MQTT topics (built from namespace)
def t_edge_batch(edge_id=EDGE_ID):
    return f"{PROJECT}/edge/{edge_id}/batch/telemetry"

def t_edge_heartbeat(edge_id=EDGE_ID):
    return f"{PROJECT}/edge/{edge_id}/heartbeat"

def t_edge_alert(edge_id=EDGE_ID):
    return f"{PROJECT}/edge/{edge_id}/alert/anomaly"

def t_edge_llm(edge_id=EDGE_ID):
    return f"{PROJECT}/edge/{edge_id}/llm/result"

def t_edge_model_request(edge_id=EDGE_ID):
    return f"{PROJECT}/edge/{edge_id}/model/request"

def t_cmd_down(edge_id, device_id, action):
    return f"{PROJECT}/cloud/cmd/{edge_id}/{device_id}/{action}"

def t_cmd_ack(edge_id, device_id, command_id):
    return f"{PROJECT}/edge/{edge_id}/device/{device_id}/cmdack/{command_id}"

def t_cmd_up_wildcard():
    return f"{PROJECT}/edge/+/device/+/cmdack/#"

def t_edge_wildcard():
    return f"{PROJECT}/edge/#"

def t_cloud_cmd_wildcard(edge_id=EDGE_ID):
    return f"{PROJECT}/cloud/cmd/{edge_id}/#"

def t_cloud_config(edge_id=EDGE_ID):
    return f"{PROJECT}/cloud/config/{edge_id}"

def t_cloud_model(edge_id=EDGE_ID):
    return f"{PROJECT}/cloud/model/{edge_id}"
