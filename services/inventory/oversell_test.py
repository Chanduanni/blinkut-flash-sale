"""200 buyers fight for 10 units. Exactly 10 must win."""
import json, urllib.request, urllib.error
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

def post(path, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request("http://localhost:8000" + path, json.dumps(body).encode(), headers)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, None

item = {"store_id": "s1", "product_id": "p1"}
users = post("/api/eval/setup", {**item, "stock": 10, "users": 200})[1]["users"]
with ThreadPoolExecutor(200) as ex:
    codes = Counter(ex.map(lambda u: post("/api/cart/reserve", {**item, "qty": 1}, u["token"])[0], users))
print(dict(codes))
print("PASS" if codes[200] == 10 and codes[409] == 190 else "FAIL")
