import json, time, uuid, urllib.request

def req(path, body=None, headers=None):
    r = urllib.request.Request("http://gateway" + path, json.dumps(body).encode() if body else None,
                               {"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(r, timeout=20) as res:
        return json.load(res)

item = {"store_id": "s2", "product_id": "p1"}
user = req("/api/eval/setup", {**item, "stock": 5, "users": 1})["users"][0]
auth = {"Authorization": "Bearer " + user["token"]}
rid = req("/api/cart/reserve", {**item, "qty": 1}, auth)["reservation_id"]
h = {**auth, "Idempotency-Key": str(uuid.uuid4())}
a = req("/api/checkout", {"reservation_id": rid}, h)
b = req("/api/checkout", {"reservation_id": rid}, h)
print("same order on retry:", a["id"] == b["id"])
for _ in range(20):
    time.sleep(1)
    status = req("/api/orders/" + a["id"], headers=auth)["status"]
    if status in ("CONFIRMED", "FAILED"):
        break
print("final status:", status)
print("catalog:", req("/api/stores/s2/products"))
