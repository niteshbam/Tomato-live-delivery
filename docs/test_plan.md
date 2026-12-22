# Test plan

Runs against real PostgreSQL and Redis, with separate sessions per concurrent actor.

## Concurrency
| ID | Setup / action | Expected |
|---|---|---|
| C1 | 10 workers consume one OrderReady | 1 PENDING offer; reservations +1; after accept, 1 ACTIVE assignment |
| C2 | rider capacity 2, 5 orders dispatch at once | reservations = 2 |
| C3 | accept races expiry at the deadline | one winner; assignment + count 1, or none + count 0 |
| C4 | accept after expiry with worker stopped | 409 OFFER_EXPIRED |
| C5 | two accepts of one offer | one 200, one 409 |
| C6 | cancel races accept, and offer creation | CANCELLED; no PENDING offer or ACTIVE assignment; count 0 |
| C7 | kill worker before XADD, after XADD, before XACK | eventually dispatched, no duplicates |
| C8 | offer times out | next eligible rider offered; previous not repeated |

## Idempotency
| ID | Action | Expected |
|---|---|---|
| I1 | same key and body, sequential | same response, 1 order |
| I2 | 5 concurrent, same key | 1 order, same response |
| I3 | same key, different body | 409 IDEMPOTENCY_KEY_CONFLICT |
| I4 | two customers, same key string | 2 orders |
| I5 | same webhook event, sequential and concurrent | 200, applied once |
| I6 | READY twice | second 409; one OrderReady row |
| I7 | duplicate or older GPS ping | accepted false; position unchanged |

## Rules
| ID | Action | Expected |
|---|---|---|
| S1 | progress an unpaid order | 409 ORDER_NOT_PAID |
| S2 | every disallowed transition | 409 |
| L1 | rider silent 61 s | not offered |
| A1 | another customer's order (get, track, support) | 403 |
