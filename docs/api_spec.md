# API specification

## Auth
JWT HS256 (`JWT_SECRET`), claims `sub, role, profile_id, iat, exp`, sent as `Authorization: Bearer`. The 10 required endpoints include no login, so tokens come from `/api/eval/actors`.

Order access (read and track): owning customer, owning restaurant, assigned rider, admin. Others get 403.

## Endpoints
| Endpoint | Who | OK | Errors | Tables / Redis |
|---|---|---|---|---|
| POST /api/orders | customer | 201 | 400, 401, 403, 404, 409, 422 | orders, items, payments, keys, events |
| GET /api/orders/{id} | order access | 200 | 401, 403, 404 | orders and children |
| POST /api/orders/{id}/status | per state machine | 200 | 401, 403, 404, 409, 422 | orders, offers, assignments, riders, events, outbox |
| GET /api/orders/{id}/track | order access | 200 SSE | 401, 403, 404 | events / Pub/Sub |
| POST /api/riders/{id}/location | that rider | 200 | 401, 403, 422, 503 | assignments / GEO, meta, Pub/Sub |
| GET /api/riders/{id}/offers | that rider | 200 | 401, 403 | rider_offers |
| POST /api/riders/{id}/offers/{offerId}/accept | that rider | 200 | 401, 403, 404, 409 | offers, orders, assignments |
| POST /api/payments/webhook | signature | 200 | 401, 404, 409, 422 | payments, events, orders |
| POST /api/support/ask | owning customer | 200 | 401, 403, 404, 422 | reads / meta |
| POST /api/eval/actors | env flag, no token | 201 | 404 when disabled, 422 | users and profiles / GEO, meta |
| GET /health | public | 200 | 503 | ping both |
| GET /docs | public | 200 | — | — |

Enable eval endpoints only in evaluation environments: they mint tokens without authentication.

## Schemas
**Create order** (header `Idempotency-Key` required)
```json
{"restaurant_id":"<uuid>","items":[{"name":"Paneer roll","quantity":2,"unit_price":120.00}],
 "delivery_location":{"lat":28.63,"lng":79.80},"delivery_address":null}
```
```json
{"id":"<uuid>","status":"PENDING_PAYMENT","total":240.00}
```
Items are non-empty, quantity > 0, price >= 0 with two decimals. `request_hash` is SHA-256 of the validated body serialized with sorted keys.

**Get order** → `id, status, payment_status, dispatch_status, total, restaurant_id, items[], delivery_location, assignment {rider_id,status} | null, created_at, updated_at`

**Status** `{"status":"CANCELLED","cancel_reason":"out of stock"}` → `{"id":"<uuid>","status":"CANCELLED"}`

**Location** `{"lat":28.63,"lng":79.80,"seq":41,"recorded_at":"2026-12-22T10:00:00Z","speed":5.1}` (`seq`, `recorded_at`, `speed` optional) → `{"accepted":true}`. Lat -90..90, lng -180..180; because Redis GEO is limited to ±85.05112878 latitude, values beyond that are 422. A stale or repeated ping returns 200 `{"accepted":false}`. Compare `seq` when both have it, else `recorded_at`, else receipt time; the compare-and-write is one Lua script. `recorded_at` more than 30 s ahead is 422. A lower `seq` with a `recorded_at` over 60 s newer counts as a device restart.

**Offers** → `{"offers":[{"offer_id":"<uuid>","order_id":"<uuid>"}]}` (PENDING and unexpired only)

**Accept** → `{"assignment_id":"<uuid>","order_id":"<uuid>","status":"ACTIVE"}`

**Support** (owning customer only) `{"order_id":"<uuid>","question":"Where is my food?"}` → `{"answer":"...","delay_reason":"UNKNOWN","evidence":{}}`. The question is limited to 1–500 characters. The application reads all deterministic facts first, closes the database session, and may send only sanitized facts plus the question to the configured AI provider. No API key, timeout or provider error returns a deterministic HTTP 200 fallback answer.

Delay codes: RESTAURANT_PREPARATION_DELAY, NO_RIDER_AVAILABLE, RIDER_ASSIGNMENT_DELAY, RIDER_MOVEMENT_DELAY, LOCATION_DATA_UNAVAILABLE, TRAFFIC_OR_ROUTING_DELAY, UNKNOWN. `evidence` and `delay_reason` always come from application rules, never from the model.

**Eval actors** `{"riders":100,"restaurants":10,"customers":50,"near":{"lat":28.63,"lng":79.80},"rider_capacity":2}` → `{"riders":[{"id":"","token":"","capacity":2}],"restaurants":[{"id":"","token":""}],"customers":[{"id":"","token":""}]}`. Riders are created online with a seeded position.

## Errors
All errors: `{"error":{"code":"...","message":"...","details":{}}}`. Validation errors map to this envelope; unhandled errors return `INTERNAL_ERROR` without a stack trace.

| Code | HTTP |
|---|---|
| BAD_REQUEST, IDEMPOTENCY_KEY_REQUIRED | 400 |
| UNAUTHORIZED, INVALID_WEBHOOK_SIGNATURE | 401 |
| FORBIDDEN | 403 |
| NOT_FOUND, ORDER_NOT_FOUND, OFFER_NOT_FOUND | 404 |
| INVALID_ORDER_TRANSITION, ORDER_NOT_PAID, IDEMPOTENCY_KEY_CONFLICT, OFFER_EXPIRED, OFFER_NOT_PENDING, PAYMENT_OUT_OF_ORDER | 409 |
| VALIDATION_ERROR, INVALID_COORDINATES, CANCEL_REASON_REQUIRED | 422 |
| INTERNAL_ERROR | 500 |
| SERVICE_UNAVAILABLE | 503 |

## Payment webhook
Header `X-Signature: t=<unix seconds>,v1=<hex>`. Signed bytes: `t + "." + raw_body`, HMAC-SHA256 with `PAYMENT_WEBHOOK_SECRET`.
```json
{"provider_event_id":"evt_1","order_id":"<uuid>","status":"SUCCEEDED"}
```
1. Read raw bytes. Missing header, missing `t` or `v1`, or non-numeric `t` → 401.
2. Compare with `hmac.compare_digest` → 401 on mismatch.
3. `|now - t| > WEBHOOK_TOLERANCE_SECONDS` (300) → 401.
4. Parse JSON (422 if invalid). Lock order, then payment (404 if absent).
5. Insert into `payment_events` with `ON CONFLICT DO NOTHING`; if nothing inserted, return 200 with no effects.
6. Apply the transition and commit. A rejected transition rolls back the event row too.

Test vector: secret `test_secret`, t `1700000000`, body `{"a":1}` → signature `f5a131af104d1c1624551668e089377efc5317cc715258c10d2c12d6cf67cb4e`.
