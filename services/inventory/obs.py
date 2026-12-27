"""JSON logs with correlation ids, also kept in a Redis stream for metrics."""
import os, json, time, uuid, contextvars, redis
from fastapi.exception_handlers import http_exception_handler
from starlette.exceptions import HTTPException

rid = contextvars.ContextVar("rid", default="-")
r = redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"),
                   socket_timeout=0.2, socket_connect_timeout=0.2)

def install(app, service):
    @app.exception_handler(HTTPException)
    async def remember(request, exc):
        request.state.error = str(exc.detail)
        return await http_exception_handler(request, exc)

    @app.middleware("http")
    async def log(request, call_next):
        cid = request.headers.get("x-request-id") or uuid.uuid4().hex
        rid.set(cid)
        start, status, error = time.time(), 500, ""
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Request-ID"] = cid
            return response
        except Exception as e:
            error = type(e).__name__
            raise
        finally:
            if request.url.path != "/health":
                entry = {"service": service, "request_id": cid, "method": request.method,
                         "path": request.url.path, "status": status,
                         "ms": round((time.time() - start) * 1000, 1),
                         "error": error or getattr(request.state, "error", "")}
                print(json.dumps(entry), flush=True)
                try:
                    r.xadd("logs", entry, maxlen=50000, approximate=True)
                except Exception:
                    pass
