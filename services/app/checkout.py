"""Checkout saga: reserve -> pay -> confirm, with compensation."""
import os, json, time, uuid, hmac, hashlib, threading, urllib.request, urllib.error
from contextlib import asynccontextmanager
import obs
from fastapi import FastAPI, Header, HTTPException, Request
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from pydantic import BaseModel

SECRET = os.environ["WEBHOOK_SECRET"].encode()
KEY = os.environ["INTERNAL_KEY"]
TIMEOUT = int(os.getenv("PAYMENT_TIMEOUT", "60"))
pool = ConnectionPool(os.environ["DATABASE_URL"], min_size=2, max_size=20, open=False)
SCHEMA = """CREATE TABLE IF NOT EXISTS orders(
  id text PRIMARY KEY, reservation_id text UNIQUE NOT NULL, user_id text NOT NULL,
  idem_key text NOT NULL, status text NOT NULL, created_at timestamptz DEFAULT now(),
  UNIQUE (user_id, idem_key));"""

def call(url, method="GET", body=None, headers=None):
    req = urllib.request.Request(url, json.dumps(body).encode() if body else None,
        {"Content-Type": "application/json", "X-Internal-Key": KEY, "X-Request-ID": obs.rid.get(), **(headers or {})}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=3) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, None
    except OSError:
        return 503, None

def move(oid, old, new):
    """State change that happens at most once; the event is written with it."""
    with pool.connection() as conn:
        row = conn.execute("UPDATE orders SET status=%s WHERE id=%s AND status=%s "
            "RETURNING reservation_id", (new, oid, old)).fetchone()
        if row:
            conn.execute("INSERT INTO outbox(topic, key, payload) VALUES (%s,%s,%s)",
                (f"order.{new.lower()}", oid, Jsonb({"order_id": oid, "reservation_id": row[0]})))
    return row[0] if row else None

def confirm(oid, rid):
    code, _ = call(f"http://inventory:8000/internal/reservations/{rid}/confirm", "POST")
    if code == 200:
        move(oid, "PAID", "CONFIRMED")
    elif code == 409:  # paid, but the hold expired: compensate with a refund
        move(oid, "PAID", "REFUND_REQUIRED")

def fail(oid):
    rid = move(oid, "PENDING_PAYMENT", "FAILED")
    if rid:  # compensation; if this call is lost, the TTL returns the stock
        call(f"http://inventory:8000/internal/reservations/{rid}/release", "POST")

def sweep():
    while True:
        try:
            with pool.connection() as conn:
                paid = conn.execute("SELECT id, reservation_id FROM orders WHERE status='PAID'").fetchall()
                late = conn.execute("SELECT id FROM orders WHERE status='PENDING_PAYMENT' AND "
                    "created_at < now() - make_interval(secs => %s)", (TIMEOUT,)).fetchall()
            for oid, rid in paid:
                confirm(oid, rid)
            for (oid,) in late:
                fail(oid)
        except Exception as e:
            print("sweep error:", e, flush=True)
        time.sleep(3)

@asynccontextmanager
async def lifespan(app):
    pool.open(wait=True)
    with pool.connection() as conn:
        conn.execute(SCHEMA)
    threading.Thread(target=sweep, daemon=True).start()
    yield

app = FastAPI(title="Checkout service", lifespan=lifespan)
obs.install(app, "checkout")

class Checkout(BaseModel):
    reservation_id: str

def user_of(auth):
    code, data = call("http://inventory:8000/internal/whoami", headers={"Authorization": auth or ""})
    if code != 200:
        raise HTTPException(401 if code == 401 else 503, "auth failed")
    return data["user_id"]

def find(where, args):
    with pool.connection() as conn:
        row = conn.execute("SELECT id, status, reservation_id, user_id FROM orders WHERE " + where, args).fetchone()
    return row and dict(zip(("id", "status", "reservation_id", "user_id"), row))

@app.post("/api/checkout")
def checkout(body: Checkout, authorization: str = Header(None), idempotency_key: str = Header(...)):
    user = user_of(authorization)
    order = find("user_id=%s AND idem_key=%s", (user, idempotency_key))
    if not order:
        code, res = call(f"http://inventory:8000/internal/reservations/{body.reservation_id}")
        if code != 200 or res["user_id"] != user or res["status"] != "HELD":
            raise HTTPException(409, "reservation not available")
        with pool.connection() as conn:
            conn.execute("INSERT INTO orders(id, reservation_id, user_id, idem_key, status) VALUES "
                "(%s,%s,%s,%s,'PENDING_PAYMENT') ON CONFLICT DO NOTHING",
                (str(uuid.uuid4()), body.reservation_id, user, idempotency_key))
        order = find("user_id=%s AND idem_key=%s", (user, idempotency_key))
        if not order:
            raise HTTPException(409, "reservation already checked out")
    if order["reservation_id"] != body.reservation_id:
        raise HTTPException(422, "key reused with a different request")
    if order["status"] == "PENDING_PAYMENT":  # payment provider dedupes by order_id
        call("http://payment:8000/pay", "POST", {"order_id": order["id"]})
    return order

@app.post("/api/payments/webhook")
async def webhook(request: Request, x_signature: str = Header("")):
    raw = await request.body()
    parts = dict(p.split("=", 1) for p in x_signature.split(",") if "=" in p)
    t = parts.get("t", "")
    good = hmac.new(SECRET, t.encode() + b"." + raw, hashlib.sha256).hexdigest()
    if not (t.isdigit() and abs(time.time() - int(t)) < 300
            and hmac.compare_digest(good.encode(), parts.get("v1", "").encode())):
        raise HTTPException(401, "bad signature")
    data = json.loads(raw)
    oid, result = data.get("order_id"), data.get("status")
    if result == "failed":
        fail(oid)
    elif result == "succeeded":
        rid = move(oid, "PENDING_PAYMENT", "PAID")
        if rid:
            confirm(oid, rid)
        else:
            move(oid, "FAILED", "REFUND_REQUIRED")
    return {"received": True}

@app.get("/api/orders/{oid}")
def get_order(oid: str, authorization: str = Header(None)):
    order = find("id=%s AND user_id=%s", (oid, user_of(authorization)))
    if not order:
        raise HTTPException(404, "not found")
    return order
