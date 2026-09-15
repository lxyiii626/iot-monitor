import json, time, urllib.request, sys

BASE = "http://127.0.0.1:5080"

def get(path):
    with urllib.request.urlopen(BASE + path, timeout=4) as r:
        return json.loads(r.read().decode())

print("== waiting for telemetry to flow (edge -> broker -> cloud) ==")
ok = False
for i in range(40):
    try:
        d = get("/api/latest")
        if d.get("metrics"):
            ok = True
            print("telemetry OK after ~%ds:" % (i+1), json.dumps(d["metrics"], ensure_ascii=False))
            break
    except Exception as e:
        pass
    time.sleep(1)
if not ok:
    print("TELEMETRY_FAIL")

print("== issuing a command (fan_control on DEV-F01) ==")
try:
    req = urllib.request.Request(BASE + "/api/commands",
        data=json.dumps({"device_id":"DEV-F01","action":"fan_control","params":{"speed":100}}).encode(),
        headers={"Content-Type":"application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=4) as r:
        cmd = json.loads(r.read().decode())
    cid = cmd.get("command_id")
    print("command issued:", cid, cmd.get("status"))
    # wait for ack
    acked = None
    for i in range(10):
        c = get("/api/commands/" + cid)
        if c.get("status") in ("success","failed"):
            acked = c.get("status")
            break
        time.sleep(1)
    print("command ack status:", acked)
except Exception as e:
    print("COMMAND_FAIL", repr(e))

print("== health ==")
print(get("/api/health"))
