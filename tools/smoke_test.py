#!/usr/bin/env python3
"""Smoke test: create a project from every template, run it in batch mode with a
small population, and report status, volumes and errors.

  python3 tools/smoke_test.py [base_url] [users] [--kafka]
"""
import json, sys, time, urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1].startswith("http") else "http://localhost:8080"
USERS = int(next((a for a in sys.argv[1:] if a.isdigit()), 300))
KAFKA = "--kafka" in sys.argv

def call(method, path, body=None):
    req = urllib.request.Request(BASE + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read() or "null")

ok = True
for t in call("GET", "/api/templates"):
    p = call("POST", f"/api/projects/from-template/{t['id']}")
    p["settings"]["users"] = USERS
    p["settings"]["kafka"]["enabled"] = KAFKA
    p["settings"]["faults"]["enabled"] = True
    p = call("PUT", f"/api/projects/{p['id']}", p)
    a = call("POST", "/api/validate", p)
    errs = [i["message"] for i in a["issues"] if i["level"] == "error"]
    if errs:
        print(f"✗ {t['id']}: invalid: {errs}"); ok = False; continue
    r = call("POST", "/api/runs", {"project_id": p["id"]})
    t0 = time.time()
    while True:
        s = call("GET", f"/api/runs/{r['id']}")
        if s["status"] not in ("running", "starting", "stopping", "paused"):
            break
        if time.time() - t0 > 300:
            print(f"✗ {t['id']}: still running after 300s"); ok = False; break
        time.sleep(0.5)
    logs = call("GET", f"/api/runs/{r['id']}/logs")
    errors = [l["message"][:160] for l in logs if l["level"] == "error" and (KAFKA or "Kafka is disabled" not in l["message"])]
    files = call("GET", f"/api/runs/{r['id']}/files")
    mark = "✓" if s["status"] == "completed" and not errors else "✗"
    if mark == "✗": ok = False
    print(f"{mark} {t['id']:<20} {s['status']:<10} {s['elapsed_secs']:6.1f}s  generated={s['generated']:>9,} delivered={s['written']:>9,} failed={s['failed']:>7,} files={len(files)}")
    for e in errors[:5]:
        print("     error:", e)
sys.exit(0 if ok else 1)
