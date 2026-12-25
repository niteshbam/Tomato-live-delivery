# Phase 4: Dispatch Engine and Workers

Estimate: 4–5 days. Five tasks, in order. Follow `docs/dispatch_design.md`, `docs/state_machines.md`, `docs/api_spec.md` and ADR-001.

## Rules for every task
- Lock order: **orders → payments → rider_offers → assignments → riders**. One transaction never holds two orders, and offer creation and accept hold at most one rider.
- PostgreSQL decides capacity and offer state. Redis only suggests candidates.
- Only `dispatch_service` changes offers, assignments and reservations. Only `order_service` changes `dispatch_status`.
- Each state change writes `order_events` and an outbox `OrderStatusChanged` row in the same transaction.
- Workers only loop, call services and acknowledge. No business rules in workers.
- Write tests with each task, on real PostgreSQL and Redis, with a separate session per concurrent actor.

## Task 1: Outbox worker
**Build** `app/workers/outbox_worker.py`.
- Claim `published_at IS NULL AND available_at <= now()`, ordered by id, `FOR UPDATE SKIP LOCKED`, limit 50. Poll every 500 ms.
- Route by type. Your code already writes three kinds besides retries:
  - `OrderReady`, `OrderDispatchRetry`: `XADD dispatch:events` (fields `event_id`, `event_type`, `order_id`; trim to about 100000).
  - `OrderStatusChanged`: `PUBLISH tracking:order:{order_id}`.
  - `PAYMENT_REFUND_NEEDED`: log a warning.
- Set `published_at` only after the Redis call succeeds. On Redis failure, leave the row and back off.

**Done when:** two workers never claim the same row at once; a Redis outage loses nothing; a crash after publishing only causes a repeat.

## Task 2: Offer creation service
**Build** `create_offer(order_id, candidates)` in `dispatch_service`. No streams yet.
1. Lock the order. Return if it is not `READY`, paid and `SEARCHING`.
2. Skip riders that already have an offer row for this order.
3. Reserve with one conditional update: `active_reservations + 1 WHERE id = :r AND is_online AND active_reservations < capacity RETURNING id`.
4. Insert a `PENDING` offer expiring at `clock_timestamp() + 30 s`, and set `OFFERED`.
5. No rider: increment `dispatch_attempts`. Below 10, add `OrderDispatchRetry` with `available_at = now() + 15 s`; otherwise set `EXHAUSTED`.

**Done when:** 10 concurrent calls for one order make 1 offer; 5 orders against a capacity-2 rider leave reservations at 2.

## Task 3: Dispatch worker
**Build** `app/workers/dispatch_worker.py`.
- Group `dispatchers` on `dispatch:events`, created with `MKSTREAM`; ignore `BUSYGROUP`. Give each process a unique consumer name.
- `XREADGROUP` with `BLOCK 2000`. It must stay below your 5 s Redis socket timeout, or idle reads will raise errors.
- For each event: get restaurant coordinates, call `find_nearby_riders(..., stale_after_seconds=settings.rider_stale_after_seconds)`, then `create_offer`.
- `XACK` only after the database commit.
- `XAUTOCLAIM` entries idle over 30 s. After 5 deliveries, copy to `dispatch:dlq` and acknowledge.

**Done when:** `READY` produces an offer within a few seconds; duplicate and stale events do nothing; a message abandoned by a killed worker is reclaimed.

## Task 4: Rider offer endpoints
**Build** both required endpoints. Your draft omitted them.
- `GET /api/riders/{id}/offers` returns `{"offers":[{"offer_id":"...","order_id":"..."}]}`, unexpired `PENDING` only.
- `POST /api/riders/{id}/offers/{offerId}/accept`:
  1. Read `order_id` without a lock, filtered by offer and rider (404 `OFFER_NOT_FOUND`).
  2. Lock the order, then the offer.
  3. Expired by `clock_timestamp()`: 409 `OFFER_EXPIRED`. Not pending: 409 `OFFER_NOT_PENDING`.
  4. Require the order to be `READY` and `OFFERED`.
  5. Mark `ACCEPTED`, create the `ACTIVE` assignment, set `ASSIGNED`. **Do not increment reservations again.**

No reject endpoint is required, so do not build one.

**Done when:** another rider gets 403; two concurrent accepts give one 200 and one 409; a late accept fails with the expiry worker stopped.

## Task 5: Expiry, recovery and integration
**Expiry** (`expiry_worker.py`, every 1 s):
- Select expired candidates **without locks**. Then, one transaction each: lock the order with `SKIP LOCKED`, update the offer only if still `PENDING` and expired, release the reservation, set `SEARCHING`, add `OrderDispatchRetry`.
- Locking offers first, as your project's workflow document suggests, can deadlock against accept and cancel.

**Reconciler** (every 30 s): for `READY` + `SEARCHING` orders unchanged for 60 s with no unpublished dispatch row, add a retry. Ignore unpublished rows of other types.

**Integration**
- Replace the placeholder in Compose with three worker services. Remove the `workers` profile so `docker compose up` starts them, with `restart: unless-stopped`.
- Handle `SIGTERM`, and log event, order and rider ids.
- Test accept against expiry, and cancel against accept and offer creation.
- Test that cancel and delivery still release exactly once.
- Run the full flow: `READY` → offer → timeout → next rider → accept → picked up → delivered.

## Exit gate
- [ ] No duplicate active assignments.
- [ ] Reservations always within 0 and capacity.
- [ ] No late acceptance.
- [ ] Unaccepted offers move to the next rider.
- [ ] All earlier tests pass.

```bash
docker compose up --build -d
docker compose exec api alembic upgrade head
docker compose ps
python -m pytest -q
ruff check .
```

**Test tip:** riders seeded by the eval endpoint turn stale after 60 s, so tests and demos must keep sending pings.

## Checkpoints
Commit after each task. Send the project for review after Task 2 and after Task 5.
