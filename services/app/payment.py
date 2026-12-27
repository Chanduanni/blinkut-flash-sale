"""Mock payment provider: delayed, signed, sometimes failing and duplicated webhooks."""
import os, json, time, uuid, hmac, hashlib, random, threading, urllib.request
import obs
from fastapi import FastAPI
from pydantic import BaseModel

SECRET = os.environ["WEBHOOK_SECRET"].encode()
FAIL_RATE = float(os.getenv("PAYMENT_FAIL_RATE", "0.1"))
app = FastAPI(title="Mock payment")
obs.install(app, "payment")
seen = set()
lock = threading.Lock()

class Pay(BaseModel):
    order_id: str

def send(order_id, cid):
    time.sleep(random.uniform(1, 4))
    raw = json.dumps({"event_id": str(uuid.uuid4()), "order_id": order_id,
                      "status": "failed" if random.random() < FAIL_RATE else "succeeded"}).encode()
    for _ in range(random.choice([1, 2])):  # duplicates on purpose
        t = str(int(time.time()))
        sig = hmac.new(SECRET, t.encode() + b"." + raw, hashlib.sha256).hexdigest()
        try:
            urllib.request.urlopen(urllib.request.Request("http://checkout:8000/api/payments/webhook",
                raw, {"X-Signature": f"t={t},v1={sig}", "X-Request-ID": cid}), timeout=10)
        except OSError as e:
            print("webhook failed:", e, flush=True)

@app.post("/pay")
def pay(body: Pay):
    with lock:
        new = body.order_id not in seen
        seen.add(body.order_id)
    if new:
        threading.Thread(target=send, args=(body.order_id, obs.rid.get()), daemon=True).start()
    return {"accepted": True}
