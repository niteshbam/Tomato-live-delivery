# Database schema

Money is `NUMERIC(10,2)`, time is `TIMESTAMPTZ` (UTC), states are `TEXT` + `CHECK`. Entities use UUIDs; event tables use `BIGSERIAL` for ordering. Columns are NOT NULL unless marked `NULL`. Deletes are RESTRICT except owned children.

| Table | Purpose | Retention |
|---|---|---|
| users | login identity and role | kept |
| customers, restaurants, riders | role profiles | kept |
| orders, order_items | order and lines | kept |
| payments, payment_events | payment state, webhook dedupe | kept (audit) |
| idempotency_keys | replay order creation | 24 h minimum |
| rider_offers, assignments | dispatch history | kept |
| outbox_events | reliable publishing | prune published after 7 days |
| order_events | timeline and SSE replay | kept, append-only |

Batching and surge tables are future extensions.

```sql
CREATE TABLE users (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL CHECK (role IN ('CUSTOMER','RESTAURANT','RIDER','ADMIN')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE customers (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id UUID NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
  name TEXT NOT NULL
);
CREATE TABLE restaurants (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id UUID NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  lat DOUBLE PRECISION NOT NULL CHECK (lat BETWEEN -90 AND 90),
  lng DOUBLE PRECISION NOT NULL CHECK (lng BETWEEN -180 AND 180)
);
CREATE TABLE riders (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id UUID NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
  capacity INT NOT NULL DEFAULT 1 CHECK (capacity > 0),
  active_reservations INT NOT NULL DEFAULT 0,
  is_online BOOLEAN NOT NULL DEFAULT false,
  last_seen_at TIMESTAMPTZ NULL,
  CONSTRAINT ck_capacity CHECK (active_reservations >= 0 AND active_reservations <= capacity)
);
CREATE TABLE orders (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  customer_id UUID NOT NULL REFERENCES customers(id),
  restaurant_id UUID NOT NULL REFERENCES restaurants(id),
  status TEXT NOT NULL DEFAULT 'PENDING_PAYMENT' CHECK (status IN
    ('PENDING_PAYMENT','PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN
    ('PENDING','SUCCEEDED','FAILED','REFUNDED')),
  dispatch_status TEXT NOT NULL DEFAULT 'NOT_STARTED' CHECK (dispatch_status IN
    ('NOT_STARTED','SEARCHING','OFFERED','ASSIGNED','EXHAUSTED')),
  dispatch_attempts INT NOT NULL DEFAULT 0 CHECK (dispatch_attempts >= 0),
  total NUMERIC(10,2) NOT NULL CHECK (total >= 0),
  delivery_lat DOUBLE PRECISION NOT NULL CHECK (delivery_lat BETWEEN -90 AND 90),
  delivery_lng DOUBLE PRECISION NOT NULL CHECK (delivery_lng BETWEEN -180 AND 180),
  delivery_address TEXT NULL,
  cancel_reason TEXT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT ck_paid_lifecycle CHECK (
    status NOT IN ('ACCEPTED','READY','PICKED_UP') OR payment_status = 'SUCCEEDED'
    OR (status = 'PICKED_UP' AND payment_status = 'REFUNDED'))
);
CREATE TABLE order_items (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  quantity INT NOT NULL CHECK (quantity > 0),
  unit_price NUMERIC(10,2) NOT NULL CHECK (unit_price >= 0)
);
CREATE TABLE payments (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id UUID NOT NULL REFERENCES orders(id),
  amount NUMERIC(10,2) NOT NULL CHECK (amount >= 0),
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN
    ('PENDING','SUCCEEDED','FAILED','REFUNDED')),
  provider_reference TEXT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE payment_events (
  provider_event_id TEXT PRIMARY KEY,
  payment_id UUID NOT NULL REFERENCES payments(id),
  payload JSONB NOT NULL,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE idempotency_keys (
  customer_id UUID NOT NULL REFERENCES customers(id),
  key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  order_id UUID NULL REFERENCES orders(id),
  response_status INT NULL,
  response_body JSONB NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (customer_id, key)
);
CREATE TABLE rider_offers (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id UUID NOT NULL REFERENCES orders(id),
  rider_id UUID NOT NULL REFERENCES riders(id),
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN
    ('PENDING','ACCEPTED','EXPIRED','REJECTED','CANCELLED')),
  expires_at TIMESTAMPTZ NOT NULL,
  responded_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (order_id, rider_id)
);
CREATE TABLE assignments (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id UUID NOT NULL REFERENCES orders(id),
  rider_id UUID NOT NULL REFERENCES riders(id),
  offer_id UUID NOT NULL UNIQUE REFERENCES rider_offers(id),
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','COMPLETED','CANCELLED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at TIMESTAMPTZ NULL
);
CREATE TABLE outbox_events (
  id BIGSERIAL PRIMARY KEY,
  event_type TEXT NOT NULL,
  order_id UUID NOT NULL REFERENCES orders(id),
  payload JSONB NOT NULL,
  available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE order_events (
  id BIGSERIAL PRIMARY KEY,
  order_id UUID NOT NULL REFERENCES orders(id),
  event_type TEXT NOT NULL,
  actor_id UUID NULL REFERENCES users(id),
  payload JSONB NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX uq_assignments_active_order ON assignments(order_id) WHERE status='ACTIVE';
CREATE UNIQUE INDEX uq_offers_pending_order ON rider_offers(order_id) WHERE status='PENDING';
CREATE UNIQUE INDEX uq_payments_reference ON payments(provider_reference) WHERE provider_reference IS NOT NULL;
CREATE INDEX ix_offers_expiry ON rider_offers(expires_at) WHERE status='PENDING';
CREATE INDEX ix_offers_rider_pending ON rider_offers(rider_id) WHERE status='PENDING';
CREATE INDEX ix_assignments_rider_active ON assignments(rider_id) WHERE status='ACTIVE';
CREATE INDEX ix_outbox_unpublished ON outbox_events(available_at, id) WHERE published_at IS NULL;
CREATE INDEX ix_order_events_order ON order_events(order_id, id);
CREATE INDEX ix_orders_customer ON orders(customer_id, created_at DESC);
CREATE INDEX ix_orders_restaurant ON orders(restaurant_id, status);
CREATE INDEX ix_orders_searching ON orders(updated_at) WHERE dispatch_status='SEARCHING';
CREATE INDEX ix_order_items_order ON order_items(order_id);
CREATE INDEX ix_payments_order ON payments(order_id);
```
