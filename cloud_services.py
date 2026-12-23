"""
Cloud Services

Runs in the cloud (here: localhost). Responsibilities:
  - Ingestion: subscribe to env/edge/# and persist telemetry to SQLite TSDB.
  - Device/Edge Registry: track last_seen and online status.
  - Command Service: REST API to issue commands; publish to cloud->edge topic;
    update command state from cmdack messages.
  - Monitoring Dashboard: Flask + ECharts, real-time push via SSE.

SQLite stands in for the production TSDB (InfluxDB/TDengine/IoTDB) so the
system runs with zero native installs; the ingestion interface is unchanged.
"""
import collections
import json
import logging
import queue
import sqlite3
import threading
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

from flask import Flask, Response, request, jsonify, send_from_directory
import paho.mqtt.client as mqtt

import config
import cloud_llm

logger = logging.getLogger("cloud")

DB_LOCK = threading.Lock()
db = sqlite3.connect(config.DB_PATH, check_same_thread=False)

# In-memory state (mirrors DB for fast dashboard queries)
latest = {}                       # (edge_id, device_id, metric) -> {value, unit, ts}
registry = {}                     # (edge_id, device_id) -> {edge_id, device_id, last_seen, online, type}
edges = {}                        # edge_id -> {last_seen, online}
alert_counts = {}                 # edge_id -> count of alerts received (for cloud LLM)
commands_state = {}               # command_id -> dict
sse_subscribers = []              # list of queue.Queue for SSE fan-out
sse_lock = threading.Lock()
STATE_LOCK = threading.Lock()     # guards registry/latest/edges (ingest + Flask + sweep threads)

# AI chat assistant: in-process conversation history (last 20 messages = 10 rounds).
# Process memory only — no DB, no multi-session, cleared on restart.
chat_history = collections.deque(maxlen=20)


def init_db():
    with DB_LOCK:
        db.execute("""CREATE TABLE IF NOT EXISTS telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT, edge_id TEXT, device_id TEXT, metric TEXT, value REAL, unit TEXT)""")
        db.execute("""CREATE TABLE IF NOT EXISTS commands (
            command_id TEXT PRIMARY KEY, edge_id TEXT, device_id TEXT, action TEXT,
            params TEXT, status TEXT, requester TEXT, created_at TEXT, updated_at TEXT, result TEXT)""")
        db.execute("""CREATE TABLE IF NOT EXISTS llm_results (
            id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, edge_id TEXT, inference_id TEXT,
            model_id TEXT, result_json TEXT)""")
        db.commit()


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def broadcast(event: dict):
    with sse_lock:
        for q in list(sse_subscribers):
            try:
                q.put_nowait(event)
            except Exception:
                pass


def _parse_ts(ts):
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


def offline_sweep():
    """Mark edges/devices offline once their last_seen grows stale."""
    while True:
        time.sleep(10)
        _sweep_once()


def _sweep_once():
    threshold = config.HEARTBEAT_INTERVAL * 3
    now = datetime.now(timezone.utc)
    with STATE_LOCK:
        for eid, info in edges.items():
            last = _parse_ts(info.get("last_seen"))
            if last and (now - last).total_seconds() > threshold:
                info["online"] = False
        for (eid, dev), info in registry.items():
            last = _parse_ts(info.get("last_seen"))
            if last and (now - last).total_seconds() > threshold:
                info["online"] = False


def push_model_to(edge_id, force=False):
    """Push the current cloud model descriptor to an edge (cloud->model topic).

    QoS0 has no retain, so on a restarted edge the first push may be missed; the
    first-seen trigger (force=True) plus the periodic re-push cover that gap.
    """
    if not cloud_llm.should_push(edge_id, force=force):
        return
    model = cloud_llm.get_current_model()
    if not model:
        return
    envelope = {
        "schema_version": "1.0", "trace_id": uuid.uuid4().hex,
        "timestamp": now_iso(), "project": config.PROJECT, "edge_id": edge_id,
        "device_id": "", "msg_type": "model", "payload": model,
    }
    if _safe_publish(cmd_client, config.t_cloud_model(edge_id), envelope, qos=1):
        cloud_llm.mark_pushed(edge_id)
        logger.info("pushed model %s -> edge %s", model["model_id"], edge_id)


def cloud_analyze_loop():
    """Periodically run cross-edge analysis and (re)push the model to all edges."""
    while True:
        time.sleep(cloud_llm.ANALYZE_INTERVAL)
        try:
            with STATE_LOCK:
                summary = [{"edge_id": eid,
                            "alert_count": alert_counts.get(eid, 0),
                            "latest_temp": latest.get((eid, "DEV-T01", "temperature"), {}).get("value")}
                           for eid in edges]
            cloud_llm.analyze(summary)
            for eid in list(edges.keys()):
                push_model_to(eid, force=False)
        except Exception:
            pass


def _new_client(prefix):
    c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                    client_id=f"{prefix}-{uuid.uuid4().hex[:6]}", protocol=mqtt.MQTTv311)
    return c


def _on_disconnect(client, userdata, flags, reason_code, properties=None):
    # paho's loop_start() + reconnect_delay_set() already perform automatic
    # reconnection; do NOT spawn a manual reconnect thread here (it conflicts
    # with paho's own reconnect and causes a 10-15s disconnect/reconnect storm).
    logger.warning("broker disconnected (rc=%s)", reason_code)


def _safe_publish(c, topic, envelope, qos=1):
    """Crash-safe publish: never raises if the broker is momentarily down, so a
    broker outage cannot kill the cloud process — it simply skips the publish and
    the background reconnect loop resumes delivery once the broker is back."""
    if c is None or not c.is_connected():
        logger.warning("publish skipped (broker down): %s", topic)
        return False
    try:
        c.publish(topic, json.dumps(envelope), qos=qos)
        return True
    except Exception as e:
        logger.warning("publish failed (%s): %s", topic, e)
        return False


# ----------------------------------------------------------------------------
# Ingestion + command ack handling
# ----------------------------------------------------------------------------
def on_ingest_connect(client, userdata, flags, rc, props=None):
    logger.info("ingest client connected rc=%s", rc)
    client.subscribe(config.t_edge_wildcard(), qos=1)


def on_ingest_message(client, userdata, msg):
    try:
        env = json.loads(msg.payload.decode())
    except Exception:
        return
    mtype = env.get("msg_type")
    p = env.get("payload", {})
    edge_id = env.get("edge_id", config.EDGE_ID)
    topic = msg.topic

    if mtype == "batch_telemetry":
        with DB_LOCK:
            for pt in p.get("points", []):
                dev = pt.get("device_id")
                metric = pt.get("metric")
                value = float(pt.get("value"))
                unit = pt.get("unit", "")
                # Use the sensor's sampling timestamp (not arrival time) so historical
                # range/bucketing aggregates reflect the real measurement timeline.
                ts = pt.get("ts") or now_iso()
                db.execute("INSERT INTO telemetry (ts,edge_id,device_id,metric,value,unit) VALUES (?,?,?,?,?,?)",
                           (ts, edge_id, dev, metric, value, unit))
                with STATE_LOCK:
                    latest[(edge_id, dev, metric)] = {"value": value, "unit": unit, "ts": ts}
                    reg = registry.setdefault((edge_id, dev),
                                             {"edge_id": edge_id, "device_id": dev, "type": metric, "online": True})
                    reg["last_seen"] = ts
                    reg["type"] = metric
                    edges[edge_id] = {"last_seen": ts, "online": True}
            db.commit()
        if edge_id not in cloud_llm.pushed:
            push_model_to(edge_id, force=True)
        broadcast({"type": "telemetry", "edge_id": edge_id, "ts": now_iso(),
                   "points": {f"{edge_id}/{pt['device_id']}/{pt['metric']}": pt.get("value") for pt in p.get("points", [])}})

    elif mtype == "heartbeat":
        ts = now_iso()
        with STATE_LOCK:
            for dev in p.get("devices", []):
                reg = registry.setdefault((edge_id, dev),
                                         {"edge_id": edge_id, "device_id": dev, "type": "?", "online": True})
                reg["last_seen"] = ts
                reg["online"] = True
            edges[edge_id] = {"last_seen": ts, "online": True}
        if edge_id not in cloud_llm.pushed:
            push_model_to(edge_id, force=True)
        broadcast({"type": "heartbeat", "edge_id": edge_id, "ts": ts, "status": p.get("status")})

    elif mtype == "model_request":
        # Edge (re)connected and explicitly asked for the latest model. Always push
        # (force=True) so a restarted edge restores loaded_model immediately, without
        # waiting for the periodic re-push or relying on the first-seen bookkeeping.
        push_model_to(edge_id, force=True)

    elif mtype == "alert":
        logger.warning("ALERT from edge: %s", p)
        alert_counts[edge_id] = alert_counts.get(edge_id, 0) + 1
        broadcast({"type": "alert", "edge_id": edge_id, "ts": now_iso(), "alert": p})

    elif mtype == "llm_result":
        logger.info("Edge LLM result: %s", p.get("label"))
        with DB_LOCK:
            db.execute("INSERT INTO llm_results (ts,edge_id,inference_id,model_id,result_json) VALUES (?,?,?,?,?)",
                       (now_iso(), edge_id, p.get("inference_id", ""), p.get("model", ""),
                        json.dumps(p, ensure_ascii=False)))
            db.commit()
        broadcast({"type": "llm_result", "edge_id": edge_id, "ts": now_iso(), "result": p})


def on_cmd_connect(client, userdata, flags, rc, props=None):
    logger.info("command client connected rc=%s", rc)
    client.subscribe(config.t_cmd_up_wildcard(), qos=1)


def on_cmd_message(client, userdata, msg):
    try:
        env = json.loads(msg.payload.decode())
        p = env.get("payload", {})
    except Exception:
        return
    if env.get("msg_type") == "cmdack":
        cid = p.get("command_id")
        ts = now_iso()
        with DB_LOCK:
            db.execute("UPDATE commands SET status=?, updated_at=?, result=? WHERE command_id=?",
                       (p.get("status", "unknown"), ts, json.dumps(p.get("result", {})), cid))
            db.commit()
        commands_state[cid] = commands_state.get(cid, {})
        commands_state[cid].update({"status": p.get("status"), "updated_at": ts, "result": p.get("result")})
        logger.info("cmdack: %s -> %s", cid, p.get("status"))
        broadcast({"type": "cmdack", "command_id": cid, "status": p.get("status"), "ts": ts})


# ----------------------------------------------------------------------------
# Flask app: REST API + dashboard + SSE
# ----------------------------------------------------------------------------
app = Flask(__name__, static_folder=str(config.BASE_DIR / "static"), static_url_path="/static")


@app.route("/")
def index():
    return send_from_directory(config.BASE_DIR, "dashboard.html")


@app.route("/api/devices")
def api_devices():
    edge_filter = request.args.get("edge_id")
    out = []
    with STATE_LOCK:
        for (eid, dev), info in registry.items():
            if edge_filter and eid != edge_filter:
                continue
            out.append({k: v for k, v in info.items()})
    return jsonify({"devices": out, "count": len(out)})


@app.route("/api/telemetry")
def api_telemetry():
    dev = request.args.get("device")
    metric = request.args.get("metric")
    edge_id = request.args.get("edge_id")
    start = request.args.get("start")
    end = request.args.get("end")
    agg = request.args.get("agg", "raw")            # avg | min | max | raw
    try:
        bucket = int(request.args.get("bucket", "0"))   # seconds; 0 = no bucketing
    except ValueError:
        bucket = 0
    try:
        after_id = int(request.args.get("after_id", "0"))
    except ValueError:
        after_id = 0
    try:
        limit = int(request.args.get("limit", "500"))
    except ValueError:
        limit = 500

    conds, params = [], []
    if edge_id:
        conds.append("edge_id=?"); params.append(edge_id)
    if dev:
        conds.append("device_id=?"); params.append(dev)
    if metric:
        conds.append("metric=?"); params.append(metric)
    if start:
        conds.append("ts>=?"); params.append(start)
    if end:
        conds.append("ts<=?"); params.append(end)
    if after_id:
        conds.append("id>?"); params.append(after_id)
    where = (" WHERE " + " AND ".join(conds)) if conds else ""

    with DB_LOCK:
        if agg in ("avg", "min", "max") and bucket > 0:
            # Bucket by unix-second floor (never arithmetic on the TEXT ts) then aggregate.
            sql = (f"SELECT (CAST(strftime('%s', ts) AS INTEGER) / {int(bucket)}) * {int(bucket)} AS bucket_sec, "
                   f"{agg}(value) AS v, COUNT(*) AS n "
                   f"FROM telemetry{where} GROUP BY bucket_sec ORDER BY bucket_sec ASC LIMIT ?")
            rows = db.execute(sql, (*params, limit)).fetchall()
            data = [{"bucket_sec": r[0], "value": r[1], "count": r[2]} for r in rows]
            next_after = None
        elif agg in ("avg", "min", "max"):
            sql = f"SELECT {agg}(value) FROM telemetry{where}"
            rows = db.execute(sql, params).fetchall()
            data = [{"value": rows[0][0] if rows else None}]
            next_after = None
        else:
            sql = (f"SELECT id, ts, edge_id, device_id, metric, value, unit FROM telemetry{where} "
                   f"ORDER BY id ASC LIMIT ?")
            rows = db.execute(sql, (*params, limit + 1)).fetchall()
            data = [{"id": r[0], "ts": r[1], "edge_id": r[2], "device_id": r[3],
                     "metric": r[4], "value": r[5], "unit": r[6]} for r in rows[:limit]]
            next_after = data[-1]["id"] if len(rows) > limit and data else None
    return jsonify({"data": data, "next_after_id": next_after, "agg": agg})


@app.route("/api/latest")
def api_latest():
    edge_filter = request.args.get("edge_id")
    with STATE_LOCK:
        metrics = {f"{eid}/{dev}/{metric}": v for (eid, dev, metric), v in latest.items()
                   if not edge_filter or eid == edge_filter}
    return jsonify({"metrics": metrics})


@app.route("/api/edges")
def api_edges():
    with STATE_LOCK:
        out = [{"edge_id": eid, **info} for eid, info in edges.items()]
    return jsonify({"edges": out, "count": len(out)})


@app.route("/api/commands", methods=["GET", "POST"])
def api_commands():
    if request.method == "POST":
        body = request.get_json(force=True, silent=True) or {}
        edge_id = body.get("edge_id", config.EDGE_ID)
        device_id = body.get("device_id")
        action = body.get("action")
        params = body.get("params", {})
        if not device_id or not action:
            return jsonify({"error": "device_id and action are required"}), 400
        command_id = "CMD-" + uuid.uuid4().hex[:10].upper()
        ts = now_iso()
        topic = config.t_cmd_down(edge_id, device_id, action)
        payload = {
            "command_id": command_id, "action": action, "params": params,
            "ttl_sec": 60, "requester": body.get("requester", "dashboard"),
        }
        envelope = {
            "schema_version": "1.0", "trace_id": uuid.uuid4().hex,
            "timestamp": ts, "project": config.PROJECT, "edge_id": edge_id,
            "device_id": device_id, "msg_type": "command", "payload": payload,
        }
        _safe_publish(cmd_client, topic, envelope, qos=1)
        with DB_LOCK:
            db.execute("INSERT INTO commands VALUES (?,?,?,?,?,?,?,?,?,?)",
                       (command_id, edge_id, device_id, action, json.dumps(params),
                        "PENDING", body.get("requester", "dashboard"), ts, ts, ""))
            db.commit()
        commands_state[command_id] = {"command_id": command_id, "edge_id": edge_id,
                                       "device_id": device_id, "action": action,
                                       "params": params, "status": "PENDING", "created_at": ts}
        logger.info("issued command %s -> %s/%s", command_id, device_id, action)
        return jsonify({"command_id": command_id, "status": "PENDING"}), 201
    # GET: list commands
    with DB_LOCK:
        rows = db.execute("SELECT command_id,edge_id,device_id,action,status,created_at,updated_at,result FROM commands ORDER BY created_at DESC LIMIT 50").fetchall()
    return jsonify([dict(zip(["command_id", "edge_id", "device_id", "action", "status", "created_at", "updated_at", "result"], r)) for r in rows])


@app.route("/api/commands/<command_id>")
def api_command_status(command_id):
    return jsonify(commands_state.get(command_id, {"command_id": command_id, "status": "unknown"}))


@app.route("/api/health")
def api_health():
    with STATE_LOCK:
        devices_registered = len(registry)
        devices_online = sum(1 for d in registry.values() if d.get("online"))
        edges_state = {eid: info.get("online") for eid, info in edges.items()}
    return jsonify({"status": "ok", "devices_registered": devices_registered,
                    "devices_online": devices_online, "telemetry_points": len(latest),
                    "edges": edges_state})


@app.route("/stream")
def stream():
    q = queue.Queue(maxsize=200)
    with sse_lock:
        sse_subscribers.append(q)

    def gen():
        yield ": connected\n\n"
        while True:
            try:
                event = q.get(timeout=15)
                yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
            except queue.Empty:
                yield ": keepalive\n\n"
    return Response(gen(), mimetype="text/event-stream")


# ----------------------------------------------------------------------------
# AI chat assistant (cloud-side)
# ----------------------------------------------------------------------------
CHAT_SYSTEM_PROMPT = (
    "你是环境监测系统的 AI 助手，用简体中文回答，简洁清楚，不超过 300 字。"
    "请区分两类问题：\n"
    "1) 本系统数据类问题（温度、湿度、光照、告警、设备状态、趋势等）：必须严格依据下方『数据快照』作答；"
    "如果快照里没有相关信息，直接说不知道，不要编造。\n"
    "2) 通用问题（穿衣、出行、生活建议、概念解释、常识问答等）：正常回答即可；"
    "若结合快照里的当前数据能让建议更贴合（例如根据当前温度推荐穿什么、判断是否适合户外活动），可以自然地引用，"
    "但不要为了凑数据而硬塞无关读数。\n"
    "无论哪类问题，都不要编造快照之外的数值。"
)


def build_chat_snapshot():
    """Compact data snapshot for the prompt: latest readings + last-10min stats + alert counts.
    Deliberately NOT the full telemetry history — just these three parts."""
    with STATE_LOCK:
        latest_items = [f"{eid}/{dev}/{metric}={v.get('value')}{v.get('unit', '')}"
                        for (eid, dev, metric), v in latest.items()]
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with DB_LOCK:
        rows = db.execute(
            "SELECT metric, AVG(value), MIN(value), MAX(value) FROM telemetry WHERE ts>=? GROUP BY metric",
            (cutoff,)).fetchall()
    agg = [f"{r[0]}: 近10分钟 均值={round(r[1], 2)} 最小={round(r[2], 2)} 最大={round(r[3], 2)}"
           for r in rows]
    with STATE_LOCK:
        alert_items = [f"{eid}: {c} 次" for eid, c in alert_counts.items()]
    parts = [
        "最新读数:\n" + ("\n".join(latest_items) if latest_items else "(暂无)"),
        "近10分钟统计:\n" + ("\n".join(agg) if agg else "(暂无)"),
        "各边缘告警计数:\n" + ("\n".join(alert_items) if alert_items else "(暂无)"),
    ]
    return "\n\n".join(parts)


def chat_llm(messages):
    """Call an OpenAI-compatible /chat/completions endpoint (Ollama serves the same).
    Mirrors edge_gateway.edge_llm_infer: stdlib urllib only, 60s timeout, no requests."""
    base = config.LLM_BASE_URL.rstrip("/")
    url = base + "/chat/completions"
    payload = {"model": config.LLM_MODEL or "local-model",
               "messages": messages, "stream": False, "temperature": 0.3}
    data = json.dumps(payload).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if config.LLM_API_KEY:
        headers["Authorization"] = "Bearer " + config.LLM_API_KEY
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        resp = json.loads(r.read().decode("utf-8"))
    return resp["choices"][0]["message"]["content"].strip()


def chat_local_rule(question):
    """Rule-based fallback answer from current readings + threshold. Used when no LLM is
    configured or the LLM call fails. Returns a short Chinese sentence grounded in real data."""
    q = (question or "")
    ql = q.lower()
    thr = config.TEMP_ALERT_THRESHOLD
    with STATE_LOCK:
        lk = dict(latest)
        ac = dict(alert_counts)

    def vals(metric):
        return [((eid, dev), v) for (eid, dev, m), v in lk.items() if m == metric]

    if ("温度" in q) or ("temperature" in ql):
        items = vals("temperature")
        if not items:
            return "暂时没有收到温度遥测数据。"
        lines = [f"{eid}/{dev}={v['value']}{v.get('unit', '')}" for (eid, dev), v in items]
        return "当前温度读数：\n" + "\n".join(lines) + f"\n（告警阈值为 {thr}°C）"
    if ("湿度" in q) or ("humidity" in ql):
        items = vals("humidity")
        if not items:
            return "暂时没有收到湿度遥测数据。"
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
        with DB_LOCK:
            rows = db.execute(
                "SELECT device_id, AVG(value), MIN(value), MAX(value) FROM telemetry "
                "WHERE metric='humidity' AND ts>=? GROUP BY device_id", (cutoff,)).fetchall()
        if rows:
            st = "\n".join(f"{r[0]}: 均值{round(r[1], 1)} 最小{round(r[2], 1)} 最大{round(r[3], 1)} %RH"
                          for r in rows)
            return "最近10分钟湿度：\n" + st
        return "暂无近10分钟湿度统计数据。"
    if ("光照" in q) or ("light" in ql):
        items = vals("light")
        if not items:
            return "暂时没有收到光照遥测数据。"
        lines = [f"{eid}/{dev}={v['value']}{v.get('unit', '')}" for (eid, dev), v in items]
        return "当前光照读数：\n" + "\n".join(lines)
    if ("报警" in q) or ("告警" in q) or ("alert" in ql) or ("为什么" in q):
        if not ac:
            return "目前没有收到任何告警。"
        lines = [f"{eid}: {c} 次" for eid, c in ac.items()]
        over = [f"{eid}/{dev}={v['value']}{v.get('unit', '')}"
                for (eid, dev), v in vals("temperature") if v["value"] > thr]
        extra = ("\n超过阈值(>%s°C)的温度点：\n" % thr + "\n".join(over)) if over \
            else "\n当前温度均在阈值内。"
        return "各边缘告警计数：\n" + "\n".join(lines) + extra
    # Generic fallback: the question did not match any data keyword above.
    if not config.LLM_BASE_URL:
        # No model configured -> be explicit that only data questions are supported,
        # still surface current readings, and suggest example questions.
        if not lk:
            return ("当前未接入大模型，我只能回答环境数据类问题。\n"
                    "目前也还没有收到任何遥测数据，请确认边缘网关已启动并正常上报。\n"
                    "你可以试着问我：\"现在温度多少\"、\"为什么报警\"。")
        lines = [f"{eid}/{dev}/{m}={v['value']}{v.get('unit', '')}" for (eid, dev, m), v in lk.items()]
        return ("当前未接入大模型，我只能回答环境数据类问题。以下是当前最新读数：\n"
                + "\n".join(lines)
                + "\n你可以试着问我：\"现在温度多少\"、\"为什么报警\"。")
    # Model configured but we landed here (e.g. LLM call failed) -> just show readings.
    if not lk:
        return "暂时没有收到任何遥测数据，请确认边缘网关已启动并正常上报。"
    lines = [f"{eid}/{dev}/{m}={v['value']}{v.get('unit', '')}" for (eid, dev, m), v in lk.items()]
    return "当前最新读数：\n" + "\n".join(lines)


@app.route("/api/chat", methods=["POST"])
def api_chat():
    body = request.get_json(force=True, silent=True) or {}
    question = (body.get("question") or "").strip()
    if not question:
        return jsonify({"error": "question is required"}), 400

    answer, model = "", "local-rule"
    if config.LLM_BASE_URL:
        try:
            snapshot = build_chat_snapshot()
            messages = [
                {"role": "system", "content": CHAT_SYSTEM_PROMPT + "\n\n当前数据快照：\n" + snapshot},
                *list(chat_history),
                {"role": "user", "content": question},
            ]
            answer = chat_llm(messages)
            model = config.LLM_MODEL or "local-model"
        except Exception as e:
            logger.warning("chat LLM failed (%s); falling back to local rule", e)
            answer = chat_local_rule(question)
            model = "local-rule"
    else:
        answer = chat_local_rule(question)
        model = "local-rule"

    chat_history.append({"role": "user", "content": question})
    chat_history.append({"role": "assistant", "content": answer})
    return jsonify({"answer": answer, "model": model, "ts": now_iso()})


# ----------------------------------------------------------------------------
# Bootstrap
# ----------------------------------------------------------------------------
ingest_client = None
cmd_client = None


def run_cloud():
    global ingest_client, cmd_client
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [cloud] %(message)s")
    init_db()
    threading.Thread(target=offline_sweep, daemon=True).start()
    cloud_llm.analyze([])  # seed an initial model so first-seen edges get one
    threading.Thread(target=cloud_analyze_loop, daemon=True).start()

    ingest_client = _new_client("cloud-ingest")
    ingest_client.on_connect = on_ingest_connect
    ingest_client.on_disconnect = _on_disconnect
    ingest_client.on_message = on_ingest_message
    ingest_client.reconnect_delay_set(2, 30)
    ingest_client.connect(config.BROKER_HOST, config.BROKER_PORT, keepalive=30)
    ingest_client.loop_start()

    cmd_client = _new_client("cloud-cmd")
    cmd_client.on_connect = on_cmd_connect
    cmd_client.on_disconnect = _on_disconnect
    cmd_client.on_message = on_cmd_message
    cmd_client.reconnect_delay_set(2, 30)
    cmd_client.loop_start()
    cmd_client.connect_async(config.BROKER_HOST, config.BROKER_PORT, keepalive=30)

    logger.info("cloud REST API + dashboard on http://%s:%s", config.WEB_HOST, config.WEB_PORT)
    app.run(host=config.WEB_HOST, port=config.WEB_PORT, threaded=True, use_reloader=False)


if __name__ == "__main__":
    run_cloud()
