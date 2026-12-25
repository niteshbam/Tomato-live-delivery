# Architecture

A modular monolith: one codebase and image, run as separate processes.

```mermaid
flowchart LR
  C[Clients] --> A[FastAPI x N]
  A --> P[(PostgreSQL)]
  A <--> R[(Redis)]
  O[outbox_worker] --> P
  O -->|XADD / PUBLISH| R
  R -->|XREADGROUP| D[dispatch_worker x N]
  D --> P
  D -->|GEOSEARCH| R
  E[expiry_worker] --> P
```

No shared state lives in process memory, so any API instance can serve any request. SSE fan-out uses Redis Pub/Sub.

## Layout
```
app/
  api/            auth orders restaurants riders payments tracking support evaluation
  core/           security exceptions middleware logging
  models/  schemas/
  services/       auth order payment dispatch location tracking support
  workers/        dispatch_worker expiry_worker outbox_worker
  infrastructure/ database redis queue ai_provider
  utils/          geo eta
```

## Stack
Python 3.12, FastAPI (>= 0.135 for `fastapi.sse`), SQLAlchemy 2.0.x async with asyncpg, Alembic, Pydantic v2, redis-py asyncio, Pytest, httpx, PostgreSQL 16+, Redis 7+, Docker Compose. Exact versions are pinned in Phase 1.

## Dependency rules
`api`, `workers` → `services` → `models`, `infrastructure`, `utils`. `core` is shared and imports no feature code.

| Module | Owns | Must not |
|---|---|---|
| api | HTTP parsing, auth dependencies | run SQL or Redis commands, hold business rules |
| services | rules, transactions, ownership checks | return HTTP responses |
| workers | loops and stream consumption | duplicate service logic |
| models | ORM, constraints | do network I/O |
| schemas | request/response shapes | touch the database |
| core | security, errors, logging | hold feature rules |
| infrastructure | clients and engines | change domain state |
| utils | pure functions | do I/O |

## Primary writers
| Writer | PostgreSQL | Redis |
|---|---|---|
| auth_service (includes eval actors) | users, customers, restaurants, riders (profile) | — |
| order_service | orders (create, status), order_items, idempotency_keys | — |
| payment_service | payments, payment_events | — |
| dispatch_service | rider_offers, assignments, riders.active_reservations | — |
| location_service | riders.last_seen_at | riders:geo, rider:meta:* |
| events module in services | order_events, outbox_events | — |
| outbox_worker | outbox_events.published_at | dispatch:events, tracking:order:* |
| dispatch_worker | — | dispatch:dlq |

`tracking_service` and `support_service` only read. Changes to another service's table go through that service inside the caller's transaction: cancel, delivery and payment call `dispatch_service` to release capacity. `order_service` changes order status, and `order_service` or `dispatch_service` may change `dispatch_status` while holding the order row lock, including when dispatch or payment asks.
