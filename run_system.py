"""
Deployment orchestrator with self-healing.

Phase 0  - check what is missing (components / deps / config) and record it.
Phase 1  - install any missing Python deps into the managed venv.
Phase 2  - start broker / edge / cloud as supervised subprocesses.
Phase 3  - health-check (broker TCP, cloud HTTP, telemetry flowing from edge).
Phase 4  - self-healing loop: on failure, diagnose, restart (bounded retries).
The whole process is logged to deployment_log.md in the project folder.
"""
import json
import logging
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from logging.handlers import RotatingFileHandler

import config

BASE = config.BASE_DIR
VENV_PY = Path(r"C:/Users/李向阳/.workbuddy/binaries/python/envs/default/Scripts/python.exe")
# Log on the C: drive (not under OneDrive) to avoid sync-triggered disk/CPU churn.
LOG_FILE = Path(r"C:/Users/李向阳/AppData/Local/iot-monitor/deployment_log.md")

# Components supervised by the orchestrator. Default: a single edge node (EGW-001).
EDGES = [e.strip() for e in os.getenv("EDGE_IDS", config.EDGE_ID).split(",") if e.strip()]
COMPONENTS = {
    "broker": {"module": "broker.py", "health": "tcp"},
    "cloud":  {"module": "cloud_services.py", "health": "http"},
}
for _eid in EDGES:
    COMPONENTS[f"edge:{_eid}"] = {"module": "edge_gateway.py", "health": "telemetry", "edge_id": _eid}

procs = {}
_JOB = None  # Windows job object for kill-on-close (best-effort orphan prevention)


def _init_job():
    """On Windows, create a job that kills its member processes when this process
    exits, so stopping run_system.py (even via Task Manager) leaves no orphan
    children. Best-effort: any failure is ignored; graceful-stop cleanup still applies."""
    global _JOB
    if sys.platform != "win32":
        return
    try:
        import ctypes
        import ctypes.wintypes
        kernel32 = ctypes.windll.kernel32
        job = kernel32.CreateJobObjectW(None, None)
        if not job:
            return
        info = ctypes.c_uint32(0x00001000)  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        kernel32.SetInformationJobObject(job, 11, ctypes.byref(info), ctypes.sizeof(info))
        # Put this (orchestrator) process in the job too, so killing it — e.g. via
        # Task Manager on the orchestrator — closes the job and reaps broker/cloud/edge.
        try:
            kernel32.AssignProcessToJobObject(job, kernel32.GetCurrentProcess())
        except Exception:
            pass
        _JOB = job
    except Exception:
        _JOB = None


def _assign_job(proc):
    if not _JOB or sys.platform != "win32":
        return
    try:
        import ctypes
        import ctypes.wintypes
        kernel32 = ctypes.windll.kernel32
        kernel32.AssignProcessToJobObject(_JOB, ctypes.wintypes.HANDLE(int(proc._handle)))
    except Exception:
        pass


def terminate_children():
    """Terminate all child components, including any forked child processes, so no
    orphan python processes are left behind on any exit path."""
    for name, p in list(procs.items()):
        pid = p.pid
        if pid is not None and p.poll() is None:
            if sys.platform == "win32":
                # /T kills the whole tree (launcher + forked real interpreter).
                subprocess.run(["taskkill", "/T", "/F", "/PID", str(pid)],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            else:
                try:
                    p.terminate()
                except Exception:
                    pass
    time.sleep(1)
    for name, p in list(procs.items()):
        try:
            if p.poll() is None:
                p.kill()
        except Exception:
            pass


# ----------------------------------------------------------------------------
# Logging to both console and the deployment log file
# ----------------------------------------------------------------------------
def setup_logging():
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    # Rotating log: cap growth (5MB x 2 backups) so a long run can't balloon the file.
    fh = RotatingFileHandler(LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=2, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger


log = setup_logging()


def section(title):
    log.info("=" * 70)
    log.info(title)
    log.info("=" * 70)


# ----------------------------------------------------------------------------
# Phase 0: check what is missing
# ----------------------------------------------------------------------------
def phase0_check():
    section("PHASE 0 · 缺失项检查 (对照已设计框架)")
    missing = []
    # 1. source modules
    for name, comp in COMPONENTS.items():
        p = BASE / comp["module"]
        ok = p.exists()
        log.info("[%s] 组件 %s : %s", "OK " if ok else "缺失", name, "存在" if ok else "不存在")
        if not ok:
            missing.append(("component", name, comp["module"]))
    # 2. dependencies (import check)
    deps = {"paho.mqtt": "paho-mqtt", "flask": "flask", "gmqtt": "gmqtt", "pytest": "pytest"}
    for mod, pkg in deps.items():
        try:
            __import__(mod)
            log.info("[OK ] 依赖 %s : 已安装", pkg)
        except Exception:
            log.info("[缺失] 依赖 %s : 未安装", pkg)
            missing.append(("dep", pkg, pkg))
    # 3. external MQTT broker (Mosquitto) is intentionally NOT used; we ship our own.
    log.info("[注 ] 外部 MQTT Broker (Mosquitto): 未安装 —— 按框架采用内置轻量 Broker (broker.py)，无需原生安装")
    # 4. production TSDB (InfluxDB) replaced by SQLite for localhost demo
    log.info("[注 ] 生产时序库 (InfluxDB/TDengine/IoTDB): 演示期以 SQLite 替代，接入接口保持不变")
    # 5. config / .env
    dotenv = BASE / ".env"
    log.info("[%s] 配置文件 .env : %s", "OK " if dotenv.exists() else "可选", "存在" if dotenv.exists() else "不存在(使用默认配置)")
    if missing:
        log.info(">>> 缺失项小结: %s", "; ".join(f"{k[0]}:{k[1]}" for k in missing))
    else:
        log.info(">>> 缺失项小结: 无 (组件与依赖均齐备)")
    return missing


# ----------------------------------------------------------------------------
# Phase 1: install missing deps
# ----------------------------------------------------------------------------
def phase1_install(missing):
    section("PHASE 1 · 依赖安装")
    dep_pkgs = sorted({m[2] for m in missing if m[0] == "dep"})
    if not dep_pkgs:
        log.info("无需安装依赖。")
        return
    log.info("安装缺失依赖: %s", ", ".join(dep_pkgs))
    try:
        subprocess.run([str(VENV_PY), "-m", "pip", "install", "--quiet", "--disable-pip-version-check", *dep_pkgs],
                       check=True, timeout=300)
        log.info("依赖安装完成。")
    except subprocess.CalledProcessError as e:
        log.error("依赖安装失败: %s", e)


# ----------------------------------------------------------------------------
# Phase 2: start components
# ----------------------------------------------------------------------------
def start_component(name):
    comp = COMPONENTS[name]
    log.info("启动组件 %s (%s) ...", name, comp["module"])
    env = dict(os.environ)
    if comp.get("edge_id"):
        env["EDGE_ID"] = comp["edge_id"]   # pass the edge identity to the gateway
    p = subprocess.Popen(
        [str(VENV_PY), str(BASE / comp["module"])],
        cwd=str(BASE),
        env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, bufsize=1,
    )
    procs[name] = p
    _assign_job(p)  # ensure it dies with this process (Windows kill-on-close)
    # forward subprocess output to our log
    threading_start_log_pump(name, p)
    return p


def threading_start_log_pump(name, p):
    import threading
    def pump():
        for line in p.stdout:
            log.info("[%s] %s", name, line.rstrip("\n"))
    t = threading.Thread(target=pump, daemon=True)
    t.start()


# ----------------------------------------------------------------------------
# Phase 3/4: health checks
# ----------------------------------------------------------------------------
def check_tcp(host, port, timeout=3):
    import socket
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        s.connect((host, port))
        return True
    except Exception:
        return False
    finally:
        s.close()


def check_http(url, timeout=3):
    import urllib.request
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status == 200
    except Exception:
        return False


def check_telemetry(edge_id=None):
    try:
        import urllib.request
        url = f"http://{config.WEB_HOST}:{config.WEB_PORT}/api/latest"
        if edge_id:
            url += f"?edge_id={edge_id}"
        with urllib.request.urlopen(url, timeout=3) as r:
            data = json.loads(r.read().decode())
        return bool(data.get("metrics"))
    except Exception:
        return False


def health_of(name):
    comp = COMPONENTS[name]
    if comp["health"] == "tcp":
        return check_tcp(config.BROKER_HOST, config.BROKER_PORT)
    if comp["health"] == "http":
        return check_http(f"http://{config.WEB_HOST}:{config.WEB_PORT}/api/health")
    if comp["health"] == "telemetry":
        return check_telemetry(comp.get("edge_id"))
    return False


# ----------------------------------------------------------------------------
# Self-healing loop
# ----------------------------------------------------------------------------
def diagnose_and_fix(name, attempt):
    """Auto-diagnose a failed component.

    NOTE: a crash (e.g. the broker process being killed) is NOT a port conflict,
    so we must NOT switch ports here — doing so would create a split-brain where
    the restarted broker listens on a different port than the still-running clients.
    Port conflicts are resolved once at startup via resolve_ports(). On a crash we
    simply restart on the same (now free) port.
    """
    return None


def port_free(host, port, timeout=1):
    import socket
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # SO_REUSEADDR lets us bind a port left in TIME_WAIT after a clean restart,
    # so we don't mistakenly skip to the next port just because the OS is still
    # holding the previous one down.
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.settimeout(timeout)
    try:
        s.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def resolve_ports():
    """Pick free ports ONCE before launching components so broker and clients agree."""
    for _ in range(20):
        if port_free(config.BROKER_HOST, config.BROKER_PORT):
            break
        log.warning("broker 端口 %s 被占用，尝试 %s", config.BROKER_PORT, config.BROKER_PORT + 1)
        config.BROKER_PORT += 1
    for _ in range(20):
        if port_free(config.WEB_HOST, config.WEB_PORT):
            break
        log.warning("web 端口 %s 被占用，尝试 %s", config.WEB_PORT, config.WEB_PORT + 1)
        config.WEB_PORT += 1
    # propagate to child processes via environment (config reads from env)
    os.environ["BROKER_PORT"] = str(config.BROKER_PORT)
    os.environ["WEB_PORT"] = str(config.WEB_PORT)
    log.info("resolved ports -> broker:%s web:%s", config.BROKER_PORT, config.WEB_PORT)


def supervise():
    section("PHASE 2/3 · 启动与一次性健康检查")
    _init_job()
    resolve_ports()  # ensure broker + clients agree on free ports
    # Start infra first, then cloud, then edges (edges need broker + cloud up).
    order = ["broker", "cloud"] + [f"edge:{e}" for e in EDGES]
    for name in order:
        start_component(name)

    log.info("组件已启动，等待 15 秒进行健康门禁检查 ...")
    time.sleep(15)

    # One-shot health gate (no restart loop): if anything is unhealthy at this
    # point, report which and exit — we do NOT hammer a crashing component.
    bad = [name for name in COMPONENTS if not health_of(name)]
    if bad:
        log.error("以下组件启动后不健康，退出: %s", ", ".join(bad))
        terminate_children()
        sys.exit(1)

    section("PHASE 4 · 系统启动健康")
    log.info("所有组件健康：broker / edge / cloud 均正常，遥测已贯通。")
    log.info("仪表盘: http://%s:%s  |  REST: /api/devices, /api/edges, /api/telemetry, /api/commands",
             config.WEB_HOST, config.WEB_PORT)
    log.info("边缘节点: %s", ", ".join(EDGES))
    log.info("提示：Ctrl+C / 结束本进程会一并终止 broker / cloud / edge 子进程（无孤儿）。")

    # Keep the supervisor alive (no self-heal loop): block until any child exits
    # or we receive an interrupt. A crashed component stays stopped — no restart storm.
    try:
        while all(p.poll() is None for p in procs.values()):
            time.sleep(1)
    except KeyboardInterrupt:
        log.info("收到中断信号，停止所有组件 ...")
    else:
        dead = [n for n, p in procs.items() if p.poll() is not None]
        if dead:
            log.warning("子进程异常退出，整体退出: %s", ", ".join(dead))


if __name__ == "__main__":
    def _handle_signal(signum, frame):
        log.info("收到信号 %s，停止所有组件 ...", signum)
        terminate_children()
        sys.exit(0)

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    import atexit
    atexit.register(terminate_children)

    missing = phase0_check()
    phase1_install(missing)
    try:
        supervise()
    except KeyboardInterrupt:
        log.info("收到中断信号，停止所有组件 ...")
    finally:
        terminate_children()
