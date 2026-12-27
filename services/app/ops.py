"""Metrics, dashboard and ops tools, built from the shared log stream."""
import os, json, time, redis
from collections import Counter
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse

r = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
app = FastAPI(title="Ops service")
IST = timezone(timedelta(hours=5, minutes=30))

def logs(start, end):
    return [e for _, e in r.xrange("logs", int(start * 1000), int(end * 1000))]

def summary():
    rows = {}
    for e in logs(time.time() - 300, time.time()):
        rows.setdefault(e["service"], []).append(e)
    out = {}
    for name, es in sorted(rows.items()):
        ms = sorted(float(e["ms"]) for e in es)
        out[name] = {"requests": len(es), "rate_per_s": round(len(es) / 300, 2),
                     "errors_5xx": sum(int(e["status"]) >= 500 for e in es),
                     "rejected_4xx": sum(400 <= int(e["status"]) < 500 for e in es),
                     "p95_ms": ms[int(0.95 * (len(ms) - 1))]}
    return out

def explain(service="checkout", at=""):
    """What failed within 2 minutes of a time (HH:MM, IST, today)."""
    now = datetime.now(IST)
    try:
        h, m = map(int, at.split(":"))
        now = now.replace(hour=h, minute=m, second=0)
    except ValueError:
        pass
    t = now.timestamp()
    es = [e for e in logs(t - 120, t + 120) if e["service"] == service]
    bad = [e for e in es if int(e["status"]) >= 400]
    causes = Counter((e["status"], e["path"].rsplit("/", 1)[0], e["error"]) for e in bad)
    top = [{"status": s, "path": p, "error": err, "count": n} for (s, p, err), n in causes.most_common(5)]
    text = f"{service}: {len(bad)} failed of {len(es)} requests around {now:%H:%M} IST."
    if top:
        text += f" Main cause: HTTP {top[0]['status']} '{top[0]['error']}' on {top[0]['path']}."
    return {"answer": text, "causes": top, "sample_request_ids": [e["request_id"] for e in bad[-5:]]}

def trace(request_id):
    return [e for e in logs(time.time() - 3600, time.time()) if e["request_id"] == request_id]

@app.get("/api/ops/explain")
def explain_api(service: str = "checkout", at: str = ""):
    return explain(service, at)

@app.get("/api/ops/trace/{request_id}")
def trace_api(request_id: str):
    return trace(request_id)

@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    return "".join(f'app_{k}_5m{{service="{s}"}} {v}\n' for s, d in summary().items() for k, v in d.items())

@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    head = ["service", "requests", "rate_per_s", "errors_5xx", "rejected_4xx", "p95_ms"]
    body = "".join("<tr>" + "".join(f"<td>{v}</td>" for v in [s, *d.values()]) + "</tr>"
                   for s, d in summary().items())
    return ('<meta http-equiv="refresh" content="5"><h2>Blinkut: last 5 minutes</h2>'
            '<table border="1" cellpadding="8"><tr>' + "".join(f"<th>{h}</th>" for h in head)
            + "</tr>" + body + "</table>")

def tool(name, desc, *args):
    return {"name": name, "description": desc, "inputSchema": {"type": "object",
            "properties": {a: {"type": "string"} for a in args}}}

TOOLS = [tool("explain_errors", "Why did a service fail around HH:MM IST?", "service", "at"),
         tool("trace_request", "All log lines for a request id", "request_id"),
         tool("red_metrics", "Rate, errors, duration per service")]

@app.post("/mcp")
async def mcp(request: Request):
    msg = await request.json()
    if "id" not in msg:
        return Response(status_code=202)
    method, p = msg.get("method"), msg.get("params") or {}
    if method == "initialize":
        result = {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "blinkut-ops", "version": "1.0"}}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        funcs = {"explain_errors": explain, "trace_request": trace, "red_metrics": summary}
        data = funcs[p["name"]](**p.get("arguments", {}))
        result = {"content": [{"type": "text", "text": json.dumps(data)}]}
    else:
        return {"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32601, "message": "unknown method"}}
    return {"jsonrpc": "2.0", "id": msg["id"], "result": result}
