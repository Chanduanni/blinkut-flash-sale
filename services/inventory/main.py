"""Inventory service: source of truth for stock and reservations."""
import os, threading, time, uuid, secrets
from contextlib import asynccontextmanager

import obs
from fastapi import FastAPI, Header, HTTPException
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

TTL = int(os.getenv("RESERVATION_TTL", "120"))
INTERNAL_KEY = os.getenv("INTERNAL_KEY", "")
EVAL_ENABLED = os.getenv("EVAL_ENABLED", "false") == "true"
pool = ConnectionPool(os.environ["DATABASE_URL"], min_size=2, max_size=20, open=False)

SCHEMA = """
CREATE TABLE IF NOT EXISTS stock(
  store_id text, product_id text, available int NOT NULL CHECK (available >= 0),
  PRIMARY KEY (store_id, product_id));
CREATE TABLE IF NOT EXISTS users(id text PRIMARY KEY, token text UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS reservations(
  id text PRIMARY KEY, store_id text, product_id text, user_id text, qty int NOT NULL,
  status text NOT NULL, expires_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS outbox(
  id bigserial PRIMARY KEY, topic text, key text, payload jsonb,
  published boolean NOT NULL DEFAULT false, created_at timestamptz DEFAULT now());
"""

def emit(conn, topic, store, product, rid, qty, available):
    """Write the event in the SAME transaction as the stock change (outbox)."""
    conn.execute("INSERT INTO outbox(topic, key, payload) VALUES (%s, %s, %s)",
        (topic, f"{store}:{product}", Jsonb({"reservation_id": rid, "store_id": store,
         "product_id": product, "qty": qty, "available": available})))

def give_back(rid, new_status, only_expired=False):
    """HELD -> RELEASED or EXPIRED. Stock is returned at most once."""
    extra = " AND expires_at <= now()" if only_expired else ""
    with pool.connection() as conn:
        row = conn.execute("UPDATE reservations SET status=%s WHERE id=%s AND status='HELD'"
            + extra + " RETURNING store_id, product_id, qty", (new_status, rid)).fetchone()
        if not row:
            return False
        store, product, qty = row
        left = conn.execute("UPDATE stock SET available=available+%s WHERE store_id=%s AND "
            "product_id=%s RETURNING available", (qty, store, product)).fetchone()[0]
        emit(conn, "inventory.released", store, product, rid, qty, left)
    return True

def expire_loop():
    while True:
        try:
            with pool.connection() as conn:
                ids = conn.execute("SELECT id FROM reservations WHERE status='HELD' "
                                   "AND expires_at <= now() LIMIT 500").fetchall()
            for (rid,) in ids:
                give_back(rid, "EXPIRED", only_expired=True)
        except Exception as e:
            print("expiry error:", e, flush=True)
        time.sleep(2)

@asynccontextmanager
async def lifespan(app):
    pool.open(wait=True)
    with pool.connection() as conn:
        conn.execute(SCHEMA)
    threading.Thread(target=expire_loop, daemon=True).start()
    yield
    pool.close()

app = FastAPI(title="Inventory service", lifespan=lifespan)
obs.install(app, "inventory")

class Setup(BaseModel):
    store_id: str
    product_id: str
    stock: int = Field(ge=0)
    users: int = Field(ge=0, le=10000)

class Reserve(BaseModel):
    store_id: str
    product_id: str
    qty: int = Field(gt=0, le=10)

def user_of(authorization):
    token = (authorization or "").removeprefix("Bearer ")
    with pool.connection() as conn:
        row = conn.execute("SELECT id FROM users WHERE token=%s", (token,)).fetchone()
    if not row:
        raise HTTPException(401, "invalid token")
    return row[0]

def internal(key):
    if not INTERNAL_KEY or not secrets.compare_digest((key or "").encode(), INTERNAL_KEY.encode()):
        raise HTTPException(403, "forbidden")

@app.get("/health")
def health():
    return {"ok": True}

@app.post("/api/eval/setup")
def setup(body: Setup):
    if not EVAL_ENABLED:
        raise HTTPException(404)
    users = [{"id": str(uuid.uuid4()), "token": secrets.token_urlsafe(24)} for _ in range(body.users)]
    with pool.connection() as conn:
        conn.execute("DELETE FROM reservations WHERE store_id=%s AND product_id=%s",
                     (body.store_id, body.product_id))
        conn.execute("INSERT INTO stock VALUES (%s,%s,%s) ON CONFLICT (store_id, product_id) "
                     "DO UPDATE SET available=EXCLUDED.available",
                     (body.store_id, body.product_id, body.stock))
        emit(conn, "inventory.stocked", body.store_id, body.product_id, None, body.stock, body.stock)
        for u in users:
            conn.execute("INSERT INTO users VALUES (%s,%s)", (u["id"], u["token"]))
    return {"users": users}

@app.post("/api/cart/reserve")
def reserve(body: Reserve, authorization: str = Header(None)):
    user = user_of(authorization)
    rid = str(uuid.uuid4())
    with pool.connection() as conn:  # one transaction
        # Check and decrement in ONE statement: the row lock prevents oversell.
        row = conn.execute("UPDATE stock SET available=available-%s WHERE store_id=%s AND "
            "product_id=%s AND available>=%s RETURNING available",
            (body.qty, body.store_id, body.product_id, body.qty)).fetchone()
        if not row:
            raise HTTPException(409, "sold out")
        conn.execute("INSERT INTO reservations VALUES (%s,%s,%s,%s,%s,'HELD', "
            "now() + make_interval(secs => %s))",
            (rid, body.store_id, body.product_id, user, body.qty, TTL))
        emit(conn, "inventory.reserved", body.store_id, body.product_id, rid, body.qty, row[0])
    return {"reservation_id": rid}

@app.post("/internal/reservations/{rid}/confirm")
def confirm(rid: str, x_internal_key: str = Header(None)):
    internal(x_internal_key)
    with pool.connection() as conn:
        row = conn.execute("UPDATE reservations SET status='CONFIRMED' WHERE id=%s AND "
            "status='HELD' AND expires_at>now() RETURNING store_id, product_id, qty", (rid,)).fetchone()
        if row:
            emit(conn, "inventory.confirmed", row[0], row[1], rid, row[2], None)
            return {"status": "CONFIRMED"}
        cur = conn.execute("SELECT status FROM reservations WHERE id=%s", (rid,)).fetchone()
    if cur and cur[0] == "CONFIRMED":
        return {"status": "CONFIRMED"}  # idempotent retry
    raise HTTPException(409, "reservation not active")

@app.post("/internal/reservations/{rid}/release")
def release(rid: str, x_internal_key: str = Header(None)):
    internal(x_internal_key)
    return {"released": give_back(rid, "RELEASED")}

@app.get("/internal/whoami")
def whoami(authorization: str = Header(None), x_internal_key: str = Header(None)):
    internal(x_internal_key)
    return {"user_id": user_of(authorization)}

@app.get("/internal/reservations/{rid}")
def get_reservation(rid: str, x_internal_key: str = Header(None)):
    internal(x_internal_key)
    with pool.connection() as conn:
        row = conn.execute("SELECT user_id, status FROM reservations WHERE id=%s", (rid,)).fetchone()
    if not row:
        raise HTTPException(404, "unknown reservation")
    return {"user_id": row[0], "status": row[1]}
