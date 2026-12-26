# Tomato Live

Order dispatch and live delivery tracking backend, built with **FastAPI, PostgreSQL and Redis**.

**Live API:** https://api-production-43488b02.up.railway.app · [API docs](https://api-production-43488b02.up.railway.app/docs) · [Health](https://api-production-43488b02.up.railway.app/health)

## Features
- JWT authentication with customer, restaurant, rider and admin roles
- Idempotent order creation and a strict order state machine
- HMAC-signed, duplicate-safe payment webhooks
- Rider GPS ingestion with Redis GEO, ignoring stale and out-of-order pings
- Asynchronous dispatch with 30-second offers and capacity limits
- Live tracking over Server-Sent Events with reconnect and approximate ETA
- Order support answers grounded in real data, with 7 delay classifications

## Architecture
A modular monolith: one codebase, run as an API process and background workers.

```mermaid
flowchart LR
  C[Clients] --> A[FastAPI API]
  A --> P[(PostgreSQL)]
  A <--> R[(Redis)]
  O[Outbox worker] --> P
  O --> R
  R --> D[Dispatch worker]
  D --> P
  E[Expiry worker] --> P
```

PostgreSQL holds the business truth. Redis holds rider positions, dispatch streams and live events. When an order becomes `READY`, the status change and its event are committed together, and workers dispatch it afterwards.

```
app/
  api/  services/  models/  schemas/  core/
  infrastructure/  workers/  utils/
alembic/   database migrations
scripts/   simulator and database checks
tests/     automated tests
docs/      design documents
```

## Quick start
Requires Docker with Compose.

```bash
git clone https://github.com/niteshbam/Tomato-live-delivery.git
cd Tomato-live-delivery
docker compose up --build -d
curl http://localhost:8000/health
```

This starts PostgreSQL (host port **5433**), Redis, the API and three workers. Database migrations run automatically. API docs are at http://localhost:8000/docs.

The credentials in `docker-compose.yml` are for local development only.

## Configuration
All settings are listed in `.env.example`. The main ones:

| Variable | Purpose | Default in Compose |
|---|---|---|
| `JWT_SECRET` | signs login tokens | development value |
| `PAYMENT_WEBHOOK_SECRET` | verifies webhooks | development value |
| `ENABLE_EVAL_ENDPOINTS` | allows creating test users | `false` |
| `ORDER_CREATE_STATUS` | initial order status | `PENDING_PAYMENT` |
| `AI_API_KEY` | optional AI wording for support | empty |

Set them in your shell before `docker compose up` to override the defaults.

## API
| Method | Path |
|---|---|
| POST | `/api/orders` |
| GET | `/api/orders/{id}` |
| POST | `/api/orders/{id}/status` |
| GET | `/api/orders/{id}/track` |
| POST | `/api/riders/{id}/location` |
| GET | `/api/riders/{id}/offers` |
| POST | `/api/riders/{id}/offers/{offerId}/accept` |
| POST | `/api/payments/webhook` |
| POST | `/api/support/ask` |
| POST | `/api/eval/actors` |

Errors use one format:
```json
{"error": {"code": "ERROR_CODE", "message": "...", "details": {}}}
```

**Payment webhook:** send `{"provider_event_id", "order_id", "status"}` with the header `X-Signature: t=<unix seconds>,v1=<hex>`, where the signature is HMAC-SHA256 of `<t>.<raw body>`.

**Live tracking:** send the bearer token with a fetch-based SSE reader, because the browser's `EventSource` cannot set headers. To resume, send `Last-Event-ID`.

**Support:** without an AI key, or if the provider fails, the endpoint returns a plain answer built from the order data.

## Testing
Python 3.12 or newer, with the Compose stack running:

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
docker compose exec postgres createdb -U tomato tomato_test   # first time only
export TEST_DATABASE_URL=postgresql+asyncpg://tomato:tomato_dev@localhost:5433/tomato_test
python -m pytest -q
ruff check .
```
In PowerShell, use `$env:TEST_DATABASE_URL="..."` instead of `export`.

## Simulation
The simulator drives orders from payment to delivery with moving riders, duplicate requests, expired offers and live tracking. Start the stack with `ENABLE_EVAL_ENDPOINTS=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`, then run:

```bash
python scripts/simulate.py --base-url http://localhost:8000 --riders 100 --orders 200 --webhook-secret whsec_aiopen_r2_test
docker compose exec -T postgres psql -U tomato -d tomato < scripts/checks.sql
```
PowerShell: `Get-Content scripts/checks.sql | docker compose exec -T postgres psql -U tomato -d tomato`

On a fresh database, the first six queries in `checks.sql` should return no rows. The last reports dispatch latency.

| Run | Result |
|---|---|
| Local, 100 riders, 200 orders | PASS |
| Railway, 10 riders, 10 orders, run from India | 10 delivered, 0 errors, PASS |

In the Railway run, rider ping p95 was 5.8 s at the client. Sampled successful pings took 23–66 ms on the server. At least one request was abandoned after 27 s (HTTP 499); the cause is not yet known.

## Deployment
Hosted on Railway in US West with PostgreSQL, Redis, and two services from this repository:

| Service | Start command |
|---|---|
| API | `uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 2` |
| Workers | `bash -c "python -m app.workers.outbox_worker & python -m app.workers.dispatch_worker & python -m app.workers.expiry_worker & wait -n; exit 1"` |

The API runs `alembic upgrade head` before each deployment and uses `/health` as its healthcheck. Use new secrets for any deployment.

## Known limits
- Item prices come from the client, as there is no menu table. Not suitable for real payments.
- ETA uses straight-line distance and ignores roads and traffic.
- There is no registration or login endpoint; test tokens come from the eval endpoint.
- An order with no rider after 10 attempts stays `EXHAUSTED`.
- A cancelled paid order is not refunded automatically.

## Design documents
| Document | Covers |
|---|---|
| [Architecture](docs/architecture.md) | topology, layout, ownership |
| [Invariants](docs/invariants.md) | correctness rules |
| [State machines](docs/state_machines.md) | order, payment, dispatch, cancellation |
| [ADR-001](docs/adr/ADR-001.md) | decisions and trade-offs |
| [Database schema](docs/database_schema.md) | tables, keys, indexes |
| [ER diagram](docs/er_diagram.md) | relationships |
| [Dispatch design](docs/dispatch_design.md) | events, locking, Redis |
| [API spec](docs/api_spec.md) | authentication, endpoints, errors, webhook |
| [Tracking design](docs/tracking_design.md) | SSE and ETA |
| [Test plan](docs/test_plan.md) | concurrency and idempotency |
