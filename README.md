# Tomato Live

Order dispatch and live tracking backend (FastAPI, PostgreSQL, Redis).

**Status:** Phase 0 (design) written. No application code yet.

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
