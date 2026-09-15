"""
Cloud-side cross-edge analysis (heuristic, no external LLM).

Produces a "model" descriptor + optional config suggestion from the global state
of all edges, and keeps per-edge push bookkeeping so the cloud can:
  - push the current model to a freshly (re)started edge (first-seen补推),
  - re-push periodically so an edge that missed a QoS0 push still converges.

The cloud publishes via the cloud->edge model/config topics; cloud_services.py
owns the MQTT publish + the analysis loop and calls into these pure helpers.
"""
import threading
import time

# In-memory analysis state
current_model = {"model_id": None, "model": None}
pushed = {}          # edge_id -> last_push_ts (seconds)
lock = threading.Lock()

ANALYZE_INTERVAL = 60.0   # how often to re-run global analysis
REPUSH_INTERVAL = 300.0   # re-push the same model at most this often per edge


def analyze(edges_summary):
    """Heuristic cross-edge analysis.

    edges_summary: list of dicts {edge_id, alert_count, latest_temp}
    Returns a model descriptor (dict with model_id/rules/trained_at).
    """
    total_alerts = sum(e.get("alert_count", 0) for e in edges_summary)
    noisy = [e["edge_id"] for e in edges_summary if e.get("alert_count", 0) >= 3]
    if total_alerts == 0:
        note = "全局平稳，无需额外关注。"
    else:
        note = "全局共 %d 条告警" % total_alerts
        if noisy:
            note += "，重点巡检: " + ",".join(noisy)
    model = {
        "model_id": "cloud-heuristic-v1",
        "rules": {"note": note, "anomaly_sensitivity": 1.0},
        "trained_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    with lock:
        current_model["model"] = model
        current_model["model_id"] = model["model_id"]
    return model


def get_current_model():
    with lock:
        return current_model["model"]


def mark_pushed(edge_id):
    with lock:
        pushed[edge_id] = time.time()


def should_push(edge_id, force=False):
    """Decide whether to push the current model to an edge."""
    model = get_current_model()
    if not model:
        return False
    if force:
        return True
    with lock:
        last = pushed.get(edge_id, 0)
    return (time.time() - last) >= REPUSH_INTERVAL
