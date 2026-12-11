"""Adds PostgreSQL and DuckDB destinations to the e-commerce template's
`orders` and `page_views` streams, runs it, and checks the tables.

  python3 tools/db_test.py [base_url]
"""
import json, sys, time, urllib.request

BASE = next((a for a in sys.argv[1:] if a.startswith("http")), "http://localhost:8080")

def call(method, path, body=None):
    req = urllib.request.Request(BASE + path, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"content-type": "application/json"})
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read() or "null")

p = call("POST", "/api/projects/from-template/01-ecommerce")
s = p["settings"]
s["users"] = 200
s["kafka"]["enabled"] = False
s["postgres"]["enabled"] = True
s["duckdb"]["enabled"] = True
s["faults"]["enabled"] = True
wf = p["workflow"]
feeds = {e["target"]: e for e in wf["edges"]}
# drop Kafka sinks so failures do not hide database errors
kafka = {n["id"] for n in wf["nodes"] if n["data"]["kind"] == "kafka_sink"}
wf["nodes"] = [n for n in wf["nodes"] if n["id"] not in kafka]
wf["edges"] = [e for e in wf["edges"] if e["target"] not in kafka]
for table in ("orders", "page_views"):
    feed = feeds["k_" + table]
    sid, handle = feed["source"], feed.get("sourceHandle") or "out"
    for kind in ("postgres_sink", "duckdb_sink"):
        nid = f"{kind}_{table}"
        wf["nodes"].append({"id": nid, "type": "sim", "position": {"x": 1600, "y": 0},
                            "data": {"kind": kind, "label": f"{kind.split('_')[0]} {table}", "config": {"table": table}}})
        wf["edges"].append({"id": f"e_{nid}", "source": sid, "target": nid, "sourceHandle": handle, "targetHandle": "in"})
p = call("PUT", f"/api/projects/{p['id']}", p)
a = call("POST", "/api/validate", p)
print("issues:", [i["message"] for i in a["issues"] if i["level"] == "error"])
r = call("POST", "/api/runs", {"project_id": p["id"]})
while call("GET", f"/api/runs/{r['id']}")["status"] in ("running", "starting", "stopping"):
    time.sleep(0.5)
sm = call("GET", f"/api/runs/{r['id']}")
print("status", sm["status"], "generated", sm["generated"], "written", sm["written"], "failed", sm["failed"])
for l in call("GET", f"/api/runs/{r['id']}/logs"):
    if l["level"] != "info" or "schema" in l["message"].lower():
        print(" ", l["level"], l["message"][:200])
for q in ["select count(*) as n from orders", "select count(*) as n from page_views"]:
    res = call("POST", "/api/query", {"run_id": r["id"], "target": "duckdb", "sql": q})
    print("duckdb:", q, "->", json.dumps(res)[:300])
