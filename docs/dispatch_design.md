# Dispatch design

## Flow
```mermaid
sequenceDiagram
  API->>PG: order READY + order_events + outbox (one commit)
  outbox_worker->>PG: claim unpublished (SKIP LOCKED)
  outbox_worker->>Redis: XADD dispatch:events
  outbox_worker->>PG: set published_at, commit
  dispatch_worker->>Redis: XREADGROUP
  dispatch_worker->>PG: create offer
  dispatch_worker->>Redis: XACK
```

- Stream `dispatch:events`, group `dispatchers`, dead letters `dispatch:dlq`.
- Events: `OrderReady`, `OrderDispatchRetry` go to the stream. `OrderStatusChanged` is published to `tracking:order:{id}`.
- Outbox claim: `published_at IS NULL AND available_at <= now()`, batch 50, poll every 500 ms. A crash after XADD republishes; that is safe.
- `XAUTOCLAIM` after 30 s idle (Redis 7 also returns deleted ids). After 5 deliveries, move to the DLQ and XACK.
- A consumer does nothing unless the order is READY, paid and SEARCHING, so duplicates are harmless.
- **Reconciler** (in expiry_worker, every 30 s): for READY + SEARCHING orders unchanged for 60 s with no unpublished outbox row, insert `OrderDispatchRetry`. This covers DLQ drops and Redis losing published entries.

## Locking
READ COMMITTED with row locks. Order: **orders → payments → rider_offers → assignments → riders**. No transaction locks two riders or two orders.

### Create offer
Search Redis first, outside the transaction.
```sql
BEGIN;
SELECT * FROM orders WHERE id=:o FOR UPDATE;   -- require READY, SUCCEEDED, SEARCHING
-- for each nearby rider with no rider_offers row for this order:
UPDATE riders SET active_reservations = active_reservations + 1
 WHERE id=:r AND is_online AND active_reservations < capacity RETURNING id;
-- on the first row returned:
INSERT INTO rider_offers(order_id,rider_id,expires_at)
 VALUES (:o,:r, clock_timestamp() + interval '30 seconds');
UPDATE orders SET dispatch_status='OFFERED', updated_at=now() WHERE id=:o;
-- order_events + outbox OrderStatusChanged
COMMIT;
```
No candidate: increment `dispatch_attempts`. Below 10, insert a retry with `available_at = now() + 15 s`; otherwise set EXHAUSTED.

### Accept
```sql
BEGIN;
-- order_id was read without a lock, filtered by offer id AND rider id
SELECT * FROM orders WHERE id=:o FOR UPDATE;          -- require READY, OFFERED
SELECT *, expires_at > clock_timestamp() AS live
  FROM rider_offers WHERE id=:f AND rider_id=:r FOR UPDATE;  -- require PENDING and live
UPDATE rider_offers SET status='ACCEPTED', responded_at=clock_timestamp() WHERE id=:f;
INSERT INTO assignments(order_id,rider_id,offer_id) VALUES (:o,:r,:f);
UPDATE orders SET dispatch_status='ASSIGNED', updated_at=now() WHERE id=:o;
-- events; reservation count unchanged
COMMIT;
```
`clock_timestamp()` is used because `now()` is the transaction start and can be stale after waiting for a lock. Check the offer before the order state so the error code is right: expired → `OFFER_EXPIRED`, otherwise `OFFER_NOT_PENDING`.

### Expire
Find candidates without locks, then handle each in its own transaction. Locking offers first would break the lock order.
```sql
SELECT id, order_id FROM rider_offers
 WHERE status='PENDING' AND expires_at <= now() ORDER BY expires_at LIMIT 50;
BEGIN;
SELECT id FROM orders WHERE id=:o FOR UPDATE SKIP LOCKED;   -- skip if none
UPDATE rider_offers SET status='EXPIRED', responded_at=now()
 WHERE id=:f AND status='PENDING' AND expires_at <= now() RETURNING rider_id;
-- only if a row returned:
UPDATE riders SET active_reservations = active_reservations - 1 WHERE id=:r;
UPDATE orders SET dispatch_status='SEARCHING', updated_at=now()
 WHERE id=:o AND status='READY' AND dispatch_status='OFFERED';
-- events + outbox OrderDispatchRetry
COMMIT;
```
Reject (reserved, no endpoint) is the same with `REJECTED`.

### Cancel and deliver
Lock the order, then change the PENDING offer (cancel only) or ACTIVE assignment with `... WHERE status=... RETURNING rider_id`, and decrement that rider only if a row returned.

A `23505` unique violation here is a bug signal: roll back, log, and return 409.

## Redis and PostgreSQL
PostgreSQL holds all business truth. Redis holds rebuildable or transient data.

| Key | Type | Content | Lifetime | After Redis loss |
|---|---|---|---|---|
| `riders:geo` | GEO | rider positions | members filtered by freshness | next ping |
| `rider:meta:{id}` | hash | lat, lng, last_seen, seq, recorded_at, speed | TTL 120 s | next ping |
| `rider:offline:{id}` | string marker | blocks pings after rider is set offline | until online | online transition |
| `dispatch:events`, `dispatch:dlq` | stream | jobs | trimmed to about 100k | reconciler |
| `tracking:order:{id}` | Pub/Sub | live events | none | SSE reads order_events |

Nearby search: `GEOSEARCH` within 5 km, ascending, `COUNT 50`, then pipeline the meta hashes and drop `last_seen` older than 60 s (server receipt time). If all 50 are unusable, search once more with `COUNT 200`.

PostgreSQL down: the API fails closed with 503. Redis down: pings and dispatch fail with 503 or retry; orders and webhooks still commit.

## Idempotent order creation
In one transaction, first `INSERT INTO idempotency_keys(customer_id,key,request_hash) ... ON CONFLICT DO NOTHING`. A concurrent duplicate waits on the primary key until the first commits. If nothing was inserted, read the row: same hash replays the stored response, different hash returns 409. Otherwise create the order and fill in the response before commit.
