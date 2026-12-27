# Blinkut Flash Sale

Zero-oversell inventory for a flash sale: FastAPI services, PostgreSQL, Redis Streams, nginx.

## Run locally
    docker compose up -d --build
Gateway: http://localhost:8000. Settings are listed in `.env.example`; copy it to `.env` to override the local defaults.

## Test
    docker compose exec inventory python oversell_test.py
    docker compose exec checkout python e2e_test.py
    k6 run -e BASE=http://localhost:8000 loadtest/flash.js

## Test logins
`POST /api/eval/setup` with `{"store_id","product_id","stock","users"}` returns user ids and tokens.
Send `Authorization: Bearer <token>`.

## Load test results
k6 against the deployment (t3.small): 6002 requests, 196 req/s, p95 281 ms, 0% errors, 100 reservations for 100 units, oversell 0.

## Feature status
| Item | Status |
|---|---|
| Reserve / confirm / release with TTL, no oversell | Done, concurrency tested locally |
| Checkout saga, signed webhook, idempotency, compensation | Done; success and retry path tested, failure paths not tested |
| Outbox, idempotent consumer, read model | Done |
| Replay (`docker compose exec worker python worker.py replay`) | Written, not tested |
| Rate limit (429 with Retry-After) | Done (per IP, at the gateway) |
| OpenAPI (`/openapi/*.json`), event schemas | Done |
| Load test script | Done, run against the live deployment |
| Waiting room, backpressure | Not done |
| Correlation IDs, JSON logs, RED metrics (`/metrics`), dashboard (`/dashboard`) | Done |
| Ops tools: `/api/ops/explain`, minimal MCP endpoint `/mcp` | Done, rule-based (no LLM); not tried with an MCP client |
| Dead-letter queue, chaos test, bonus items | Not done |

## AI usage log
| Tool | Used for |
|---|---|
| Claude (Anthropic) | Wrote the service code, Docker Compose, tests, load test and these documents; guided setup and deployment |
| Me | Installed the tools, ran the services and tests, pushed to GitHub, deployed to AWS |

## Observability
- `/dashboard` and `/metrics`: rate, errors and p95 per service, last 5 minutes.
- `/api/ops/explain?service=checkout&at=20:03` (IST, today): failures around that minute.
- `/api/ops/trace/<X-Request-ID>`: one request across services.
