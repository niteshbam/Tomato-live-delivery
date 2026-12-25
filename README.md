# Tomato Live

Order dispatch and live tracking backend built with FastAPI, PostgreSQL and Redis.

**Status:** Phase 6, Task 5 — Deterministic customer support with safe AI fallback established.

## Project layout

```text
app/
  api/            HTTP routers
  core/           configuration, security, errors and middleware
  infrastructure/ database and Redis integrations
  models/         SQLAlchemy ORM models
  schemas/        Pydantic request and response schemas
  services/       business rules and transactions
  workers/        background worker entry points
  utils/          pure helper functions
alembic/          database migration configuration and revisions
tests/            automated tests
```

The implementation follows the design documents in [`docs/`](docs/).

## Local development

Create a virtual environment and install the project with its development tools:

```bash
python -m venv .venv
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

Runtime configuration is defined in `app/core/config.py` and `.env.example`.

## Automated testing

Tests use `TEST_DATABASE_URL` and the non-zero `TEST_REDIS_URL` database. The
test fixtures reject unsafe database targets, run Alembic migrations before the
test session, and roll back database changes after each test:

```bash
pytest
```

For Docker-backed verification, create the test database once and run the
migrations before executing the suite:

```bash
docker compose up --build -d
docker compose exec postgres createdb -U tomato tomato_test
docker compose exec api alembic upgrade head
export TEST_DATABASE_URL=postgresql+asyncpg://tomato:YOUR_DB_PASSWORD@localhost:5432/tomato_test
python -m pytest -q
ruff check .
```

In PowerShell, set the test database URL with
`$env:TEST_DATABASE_URL="postgresql+asyncpg://tomato:YOUR_DB_PASSWORD@localhost:5432/tomato_test"`.

### Rider location load check

With evaluation endpoints enabled, the Phase 3 location load check provisions 100
riders and sends one location ping from each rider every 5 seconds. It reports
request count, errors and p95 latency; the target rate is about 20 requests per
second.

```bash
ENABLE_EVAL_ENDPOINTS=true DATABASE_URL=postgresql+asyncpg://tomato:tomato_dev@postgres:5432/tomato_test \
REDIS_URL=redis://redis:6379/15 python scripts/phase3_load_check.py
```

## Container development

Start the API, PostgreSQL, Redis and all three background workers:

```bash
docker-compose up --build
```

The API is available at `http://localhost:8000`. PostgreSQL and Redis use named
Docker volumes for local persistence. Run the migration once after starting the
services; workers will log database errors until the tables exist:

```bash
docker-compose exec api alembic upgrade head
```

### Live tracking

`GET /api/orders/{order_id}/track` returns Server-Sent Events with durable order
status replay, transient rider locations and straight-line approximate ETAs. The
ETA is not road- or traffic-aware, and becomes `null` when the rider has no
location or the latest location is older than 60 seconds. Browser `EventSource`
cannot send the required `Authorization` header, so browser clients should use a
fetch-based SSE reader that sends the bearer token explicitly.

### Customer support

`POST /api/support/ask` answers questions about an order owned by the authenticated
customer. The application gathers status, payment, dispatch, rider location, ETA,
timeline and delay facts before optionally calling the configured AI provider. The
provider only words those facts; it cannot choose which records to read or set the
delay classification. With no `AI_API_KEY`, an 8-second timeout, or any provider
failure, the API returns a deterministic fallback answer with HTTP 200.

The credentials in `docker-compose.yml` are for local development only. Replace
them through environment overrides for any shared or deployed environment.

| Document | Covers |
|---|---|
| [Architecture](docs/architecture.md) | Topology, layout, ownership (tasks 1–2) |
| [Invariants](docs/invariants.md) | 10 correctness rules (task 3) |
| [State machines](docs/state_machines.md) | Order, payment, dispatch, cancellation (4, 20) |
| [ADR-001](docs/adr/ADR-001.md) | Decisions and trade-offs (22) |
| [Database schema](docs/database_schema.md) | DDL, keys, indexes (6–9) |
| [ER diagram](docs/er_diagram.md) | Relationships (11) |
| [Dispatch design](docs/dispatch_design.md) | Events, locking, Redis (5, 10, 21) |
| [API spec](docs/api_spec.md) | Auth, endpoints, errors, webhook (12–16) |
| [Tracking design](docs/tracking_design.md) | SSE and ETA (17) |
| [Test plan](docs/test_plan.md) | Concurrency and idempotency (18–19) |
