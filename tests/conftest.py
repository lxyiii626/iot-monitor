"""
Pytest fixtures for the cloud-edge monitoring system.

Isolation: environment (DB_PATH / BROKER_PORT / WEB_PORT / EDGE_ID) is set BEFORE
importing cloud_services, so the module connects to a throwaway SQLite DB and never
touches the real data/cloud.db or the running instance's ports.
"""
import os
import sys
import pathlib
import tempfile
import json

import pytest

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent

_TMP = tempfile.mkdtemp(prefix="iot_test_")
os.environ["DB_PATH"] = str(pathlib.Path(_TMP) / "test.db")
os.environ["BROKER_PORT"] = "18983"
os.environ["WEB_PORT"] = "15980"
os.environ["EDGE_ID"] = "EGW-TEST"

sys.path.insert(0, str(ROOT))

import config                              # noqa: E402  (env already set)
import cloud_services                      # noqa: E402
import edge_gateway                         # noqa: E402
import cloud_llm                           # noqa: E402
import paho.mqtt.client as mqtt             # noqa: E402

cloud_services.init_db()   # create tables in the isolated test DB


@pytest.fixture(autouse=True)
def reset_state():
    cloud_services.latest.clear()
    cloud_services.registry.clear()
    cloud_services.edges.clear()
    cloud_services.alert_counts.clear()
    cloud_services.commands_state.clear()
    with cloud_services.DB_LOCK:
        cloud_services.db.execute("DELETE FROM telemetry")
        cloud_services.db.execute("DELETE FROM llm_results")
        cloud_services.db.execute("DELETE FROM commands")
        cloud_services.db.commit()
    cloud_llm.pushed.clear()
    cloud_llm.current_model["model"] = None
    cloud_llm.current_model["model_id"] = None
    edge_gateway.loaded_model["model_id"] = None
    edge_gateway.loaded_model["rules"] = {}
    edge_gateway.prev_over = False
    edge_gateway.last_alert_ts = 0.0
    yield
    cloud_services.latest.clear()
    cloud_services.registry.clear()
    cloud_services.edges.clear()
    cloud_services.alert_counts.clear()
    cloud_services.commands_state.clear()
    with cloud_services.DB_LOCK:
        cloud_services.db.execute("DELETE FROM telemetry")
        cloud_services.db.execute("DELETE FROM llm_results")
        cloud_services.db.execute("DELETE FROM commands")
        cloud_services.db.commit()
    cloud_llm.pushed.clear()


@pytest.fixture
def app_client():
    return cloud_services.app.test_client()


@pytest.fixture
def make_msg():
    def _make(topic, env):
        m = mqtt.MQTTMessage(topic=topic.encode())
        m.payload = json.dumps(env).encode()
        return m
    return _make


class FakeClient:
    def __init__(self):
        self.pub = []

    def is_connected(self):
        return True

    def publish(self, topic, payload, qos=1):
        self.pub.append((topic, payload))
        return 0


@pytest.fixture
def fake_client():
    return FakeClient()
