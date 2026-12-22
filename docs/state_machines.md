# State machines

Order status, payment status and dispatch status are separate columns. Every order transition locks the order row and writes `order_events`.

## Order
| From | To | Actor | Guard | Side effects | Terminal |
|---|---|---|---|---|---|
| (new) | PENDING_PAYMENT | customer | valid items | payment PENDING | no |
| PENDING_PAYMENT | PLACED | webhook | payment SUCCEEDED | — | no |
| PLACED | ACCEPTED | owning restaurant | paid | — | no |
| ACCEPTED | READY | owning restaurant | paid | dispatch SEARCHING, outbox OrderReady | no |
| READY | PICKED_UP | assigned rider | paid, ACTIVE assignment | — | no |
| PICKED_UP | DELIVERED | assigned rider | ACTIVE assignment (a late refund does not block) | assignment COMPLETED, release capacity | yes |
| see below | CANCELLED | see below | see below | cleanup | yes |

Every other transition is `409 INVALID_ORDER_TRANSITION`, including PLACED → DELIVERED, PENDING_PAYMENT → READY, DELIVERED → CANCELLED and repeating the current status.

## Payment
| From | To | Actor | Side effects |
|---|---|---|---|
| PENDING | SUCCEEDED | webhook | PENDING_PAYMENT → PLACED |
| PENDING | FAILED | webhook | order → CANCELLED |
| SUCCEEDED | REFUNDED | webhook | cancel order if before PICKED_UP; otherwise record only |

FAILED and REFUNDED are terminal. SUCCEEDED arriving for a cancelled order is recorded, the order stays CANCELLED, and `payment.refund_needed` is logged. REFUNDED arriving while PENDING returns 409 so the provider retries. Other stale events are stored and ignored.

## Dispatch
| From | To | Trigger |
|---|---|---|
| NOT_STARTED | SEARCHING | order becomes READY |
| SEARCHING | OFFERED | offer created |
| OFFERED | ASSIGNED | offer accepted |
| OFFERED | SEARCHING | offer EXPIRED or REJECTED |
| SEARCHING | EXHAUSTED | 10 attempts found no rider |
| any | NOT_STARTED | order cancelled |

ACCEPTED, EXPIRED and REJECTED are offer statuses, not stored dispatch states: acceptance moves straight to ASSIGNED in one transaction. No required endpoint rejects an offer, so REJECTED is reserved.

Offer statuses: PENDING, ACCEPTED, EXPIRED, REJECTED, CANCELLED. Assignment statuses: ACTIVE, COMPLETED, CANCELLED.

## Cancellation
| Order status | Customer | Restaurant | Admin |
|---|---|---|---|
| PENDING_PAYMENT, PLACED | yes | yes, reason | yes, reason |
| ACCEPTED, READY | no | yes, reason | yes, reason |
| PICKED_UP | no | no | yes, reason |
| DELIVERED, CANCELLED | no | no | no |

The system also cancels on payment failure or refund.

## Capacity release (same transaction as the state change)
| Event | Row change | Reservations |
|---|---|---|
| cancel with PENDING offer | offer CANCELLED | -1 |
| cancel with ACTIVE assignment | assignment CANCELLED | -1 |
| offer expired or rejected | offer EXPIRED / REJECTED | -1 |
| delivered | assignment COMPLETED, `completed_at` set | -1 |

Release only when the row actually leaves PENDING or ACTIVE, so it happens once. An ACCEPTED offer keeps its status on cancel; its assignment carries the release.

A cancelled paid order is not refunded by this service (there is no provider API in scope). The refund arrives as a webhook.
