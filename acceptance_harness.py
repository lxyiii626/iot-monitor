"""
10-minute acceptance harness for the MQTT cloud-edge monitoring system.

Self-contained:
  1. launch run_system.py (managed venv python)
  2. wait for startup, then sample every 30s for 600s:
       - process-tree working-set memory (MB)
       - deployment_log.md size (bytes)
       - count of "broker disconnected" lines in the log
       - /api/health status
       - /api/latest has real-time metrics
       - periodic fan_control command -> cmdack status
  3. terminate the whole process tree (taskkill /T /F)
  4. verify no orphan python processes remain
  5. write _acceptance.json + print summary

Acceptance criteria being measured:
  - memory < 600MB
  - deployment_log.md growth < 300KB over 10 min, located on C: drive
  - dashboard real-time data + fan_control receives cmdack
  - no orphan processes after main process exits
  - no periodic "broker disconnected (rc=Keep alive timeout)" lines
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

IOT = r"D:\OneDrive\Desktop\环境监测系统\iot-monitor"
PY = r"C:\Users\李向阳\.workbuddy\binaries\python\envs\default\Scripts\python.exe"
RUN = os.path.join(IOT, "run_system.py")
WEB = "http://127.0.0.1:5080"
LOG = r"C:\Users\李向阳\AppData\Local\iot-monitor\deployment_log.md"
OUT = os.path.join(IOT, "_acceptance.json")

DURATION = 600      # 10 minutes
INTERVAL = 30       # sample every 30s
STARTUP_WAIT = 20   # wait for components to come up


def mem_mb():
    """Sum WorkingSet of the 4 system components (exclude this harness)."""
    ps = (
        "$procs = Get-CimInstance Win32_Process | Where-Object { "
        "$_.Name -like 'python*' -and ("
        "$_.CommandLine -like '*run_system.py*' -or "
        "$_.CommandLine -like '*broker.py*' -or "
        "$_.CommandLine -like '*cloud_services.py*' -or "
        "$_.CommandLine -like '*edge_gateway.py*') }; "
        "$total = 0; foreach ($p in $procs) { $total += $p.WorkingSetSize }; "
        "[math]::Round($total/1MB, 1)"
    )
    try:
        out = subprocess.run(["powershell", "-NoProfile", "-Command", ps],
                             capture_output=True, text=True, timeout=15).stdout.strip()
        return float(out)
    except Exception:
        return -1.0


def log_size():
    try:
        return os.path.getsize(LOG)
    except Exception:
        return -1


def count_disconnects():
    try:
        with open(LOG, encoding="utf-8", errors="ignore") as f:
            return f.read().count("broker disconnected")
    except Exception:
        return -1


def get_json(path):
    with urllib.request.urlopen(WEB + path, timeout=4) as r:
        return json.loads(r.read().decode())


def issue_fan():
    try:
        req = urllib.request.Request(
            WEB + "/api/commands",
            data=json.dumps({"device_id": "DEV-F01", "action": "fan_control",
                             "params": {"speed": 100}}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=4) as r:
            cmd = json.loads(r.read().decode())
        cid = cmd.get("command_id")
        if not cid:
            return "NO_CID"
        for _ in range(10):
            c = get_json("/api/commands/" + cid)
            if c.get("status") in ("success", "failed"):
                return c.get("status")
            time.sleep(1)
        return "ACK_TIMEOUT"
    except Exception as e:
        return "ERR:" + str(e)[:40]


def main():
    print("launching run_system.py ...", flush=True)
    proc = subprocess.Popen(
        [PY, RUN], cwd=IOT,
        stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    print("run_system pid =", proc.pid, flush=True)
    time.sleep(STARTUP_WAIT)

    samples = []
    start = time.time()
    fan_tick = 0
    while time.time() - start < DURATION:
        elapsed = round(time.time() - start, 1)
        s = {"t": elapsed, "mem_mb": mem_mb(), "log_bytes": log_size(),
             "disconnects": count_disconnects()}
        try:
            s["health"] = get_json("/api/health").get("status")
        except Exception as e:
            s["health"] = "ERR:" + str(e)[:40]
        try:
            s["has_metrics"] = bool(get_json("/api/latest").get("metrics"))
        except Exception as e:
            s["has_metrics"] = "ERR:" + str(e)[:40]
        # issue a fan command every 60s to verify cmdack repeatedly
        if fan_tick % 2 == 0:
            s["cmdack"] = issue_fan()
        else:
            s["cmdack"] = "skip"
        fan_tick += 1
        samples.append(s)
        print("sample t=%s mem=%s log=%s disc=%s health=%s metrics=%s cmdack=%s"
              % (s["t"], s["mem_mb"], s["log_bytes"], s["disconnects"],
                 s["health"], s["has_metrics"], s["cmdack"]), flush=True)
        time.sleep(INTERVAL)

    # final snapshot
    final_mem = mem_mb()
    final_log = log_size()
    total_disc = count_disconnects()

    # terminate the whole tree
    print("terminating process tree ...", flush=True)
    subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2)
    try:
        proc.kill()
    except Exception:
        pass
    time.sleep(1)

    # orphan check
    ps2 = ("$procs = Get-CimInstance Win32_Process | Where-Object { "
           "$_.Name -like 'python*' -and ("
           "$_.CommandLine -like '*run_system.py*' -or "
           "$_.CommandLine -like '*broker.py*' -or "
           "$_.CommandLine -like '*cloud_services.py*' -or "
           "$_.CommandLine -like '*edge_gateway.py*') }; "
           "if ($procs) { $procs | ForEach-Object { $_.ProcessId } -join ',' } else { 'ALL CLEAR' }")
    orphans = subprocess.run(["powershell", "-NoProfile", "-Command", ps2],
                             capture_output=True, text=True, timeout=15).stdout.strip()

    mem_vals = [x["mem_mb"] for x in samples if x["mem_mb"] > 0]
    result = {
        "duration_s": round(time.time() - start, 1),
        "log_path": LOG,
        "log_on_c_drive": LOG.lower().startswith("c:"),
        "start_log_bytes": samples[0]["log_bytes"] if samples else -1,
        "final_log_bytes": final_log,
        "log_growth_bytes": (final_log - samples[0]["log_bytes"]) if samples and samples[0]["log_bytes"] >= 0 and final_log >= 0 else -1,
        "max_mem_mb": max(mem_vals) if mem_vals else -1,
        "min_mem_mb": min(mem_vals) if mem_vals else -1,
        "final_mem_mb": final_mem,
        "total_disconnects": total_disc,
        "disconnect_deltas": [samples[i]["disconnects"] - samples[i-1]["disconnects"]
                              for i in range(1, len(samples))],
        "all_health_ok": all(s.get("health") == "ok" for s in samples),
        "all_metrics_ok": all(s.get("has_metrics") is True for s in samples),
        "cmdack_results": [s.get("cmdack") for s in samples if s.get("cmdack") not in (None, "skip")],
        "orphans_after_stop": orphans,
        "samples": samples,
    }
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print("ACCEPTANCE DONE", flush=True)
    print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
