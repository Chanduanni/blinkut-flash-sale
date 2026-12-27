"""Outbox relay + consumer (read model, notifications). `python worker.py replay` rebuilds."""
import os, sys, json, time, threading, psycopg, redis

r = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)

def relay():
    while True:
        try:
            with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
                while True:
                    with db.transaction():
                        rows = db.execute("SELECT id, topic, key, payload FROM outbox WHERE NOT "
                            "published ORDER BY id LIMIT 200 FOR UPDATE SKIP LOCKED").fetchall()
                        for i, topic, key, payload in rows:
                            r.xadd("events", {"id": i, "topic": topic, "key": key,
                                              "payload": json.dumps(payload)})
                            db.execute("UPDATE outbox SET published=true WHERE id=%s", (i,))
                    if not rows:
                        time.sleep(0.3)
        except Exception as e:
            print("relay error:", e, flush=True)
            time.sleep(2)

def apply(e):
    """Safe to run twice: older or repeated event ids are ignored."""
    p = json.loads(e["payload"])
    if e["topic"].startswith("inventory.") and p.get("available") is not None:
        if int(e["id"]) > int(r.hget("seen", e["key"]) or 0):
            pipe = r.pipeline()  # both writes or neither
            pipe.hset(f"stock:{p['store_id']}", p["product_id"], p["available"])
            pipe.hset("seen", e["key"], e["id"])
            pipe.execute()
    elif e["topic"] == "order.confirmed" and r.set(f"notified:{p['order_id']}", 1, nx=True):
        print(f"NOTIFY order {p['order_id']} confirmed", flush=True)

def consume():
    try:
        r.xgroup_create("events", "workers", id="0", mkstream=True)
    except redis.ResponseError:
        pass
    last = "0"  # first finish anything left unacknowledged by a crash
    while True:
        batch = r.xreadgroup("workers", "w1", {"events": last}, count=100, block=2000)
        messages = batch[0][1] if batch else []
        if last == "0" and not messages:
            last = ">"
        for mid, e in messages:
            apply(e)
            r.xack("events", "workers", mid)

if __name__ == "__main__":
    if sys.argv[1:] == ["replay"]:
        stale = list(r.scan_iter("stock:*")) + ["seen"]
        r.delete(*stale)
        events = r.xrange("events")
        for _, e in events:
            apply(e)
        print("replayed", len(events))
    else:
        threading.Thread(target=relay, daemon=True).start()
        consume()
