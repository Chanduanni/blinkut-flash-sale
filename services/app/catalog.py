"""Read model (CQRS): served only from Redis, so it stays up if inventory is slow."""
import os, redis
import obs
from fastapi import FastAPI

r = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
app = FastAPI(title="Catalog service")
obs.install(app, "catalog")

@app.get("/api/stores/{store_id}/products")
def products(store_id: str):
    items = r.hgetall(f"stock:{store_id}")
    return {"store_id": store_id,
            "products": [{"product_id": p, "available": int(n)} for p, n in items.items()]}
