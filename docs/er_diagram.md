# ER diagram

```mermaid
erDiagram
  users ||--o| customers : "user_id"
  users ||--o| restaurants : "user_id"
  users ||--o| riders : "user_id"
  users |o--o{ order_events : "actor_id"
  customers ||--o{ orders : "customer_id"
  customers ||--o{ idempotency_keys : "customer_id"
  restaurants ||--o{ orders : "restaurant_id"
  orders ||--o{ order_items : "order_id"
  orders ||--o{ payments : "order_id"
  payments ||--o{ payment_events : "payment_id"
  orders |o--o{ idempotency_keys : "order_id"
  orders ||--o{ rider_offers : "order_id"
  riders ||--o{ rider_offers : "rider_id"
  rider_offers ||--o| assignments : "offer_id"
  orders ||--o{ assignments : "order_id"
  riders ||--o{ assignments : "rider_id"
  orders ||--o{ outbox_events : "order_id"
  orders ||--o{ order_events : "order_id"
```

Columns are defined once, in [database_schema.md](database_schema.md).
