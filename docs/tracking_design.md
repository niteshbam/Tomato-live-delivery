# Live tracking and ETA

## Frames
```
id: 1042
event: order_status
data: {"status":"READY","updated_at":"..."}

event: rider_location
data: {"lat":28.63,"lng":79.80,"eta_minutes":12,"eta_is_approximate":true,"status":"PICKED_UP","updated_at":"..."}
```
Events: `snapshot`, `order_status`, `rider_location`, `heartbeat` (every 15 s), `terminal`.

Only events stored in `order_events` carry an `id`. Location frames are transient and not replayed, so they leave the client's `Last-Event-ID` unchanged. All events for an order are inserted while holding its row lock, so ids rise in commit order per order.

## Connect and reconnect
1. Authorize.
2. Subscribe to `tracking:order:{id}` first, so nothing falls between reading and listening.
3. With a valid `Last-Event-ID`, replay this order's rows with a greater id. Otherwise skip replay.
4. Send `snapshot` with the latest event id.
5. Stream live, dropping ids already sent.
6. On each heartbeat, query `order_events` for newer ids: Pub/Sub can drop messages.
7. On DELIVERED or CANCELLED, send `terminal` and close. Unsubscribe on disconnect too.

Use `fastapi.sse.EventSourceResponse`; disable proxy buffering and caching. Do not hold a database session open between queries. Browser `EventSource` cannot send an Authorization header, so clients use a fetch-based SSE reader.

A location ping is published by `location_service` to each of the rider's active orders. This is transient data, so it bypasses the outbox; status events use it.

## ETA (approximate)
Haversine distance in km, speed 22 km/h.

- Before pickup: `(rider→restaurant + restaurant→delivery) / 22 * 60 + 5`
- After pickup: `rider→delivery / 22 * 60 + 3`
- No rider or location older than 60 s: `eta_minutes: null`

Straight-line distance understates road distance, and preparation time is only a fixed buffer.
