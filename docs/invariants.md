# System invariants

| # | Invariant | Enforcement | Failure prevented | Tests |
|---|---|---|---|---|
| 1 | One active assignment per order | partial unique index `uq_assignments_active_order`; order row lock | two riders on one order | C1, C5 |
| 2 | One order per (customer, idempotency key) | unique `(customer_id, key)`; `ON CONFLICT` | duplicate orders | I1–I4 |
| 3 | 0 <= reservations <= capacity | `CHECK`; atomic conditional `UPDATE` | overbooking, negative counts | C2, C6 |
| 4 | Expired offers cannot be accepted | check against database clock after locking | late acceptance | C3, C4 |
| 5 | Unpaid orders cannot progress | service guard under order lock; `CHECK ck_paid_lifecycle` | free food | S1 |
| 6 | Illegal transitions rejected | transition table under order lock; `CHECK` on values | corrupt lifecycle | S2 |
| 7 | Riders silent > 60 s get no offers | Redis `last_seen` filter in dispatch | offers to offline riders | L1 |
| 8 | Customers see only their own orders | ownership check in services | data leak | A1 |
| 9 | A webhook event applies once | primary key on `provider_event_id` | double payment effects | I5 |
| 10 | Committed events are not lost | transactional outbox, at-least-once, reconciler | order stuck undispatched | C7 |

Invariants 6, 7 and 8 cannot be expressed fully as database constraints, so they rest on locked service logic and tests.
