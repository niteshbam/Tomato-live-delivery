"""Run a bounded end-to-end delivery simulation against a Tomato Live API."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import statistics
import time
from dataclasses import dataclass
from uuid import uuid4

import httpx


@dataclass(frozen=True)
class Actor:
    """An evaluation actor and its bearer token."""

    id: str
    token: str
    capacity: int | None = None


@dataclass
class SimulatedOrder:
    """The actors and identifier associated with one simulated order."""

    id: str
    customer: Actor
    restaurant: Actor
    idempotency_key: str


class Simulator:
    """Coordinate actor provisioning, order flow and bounded telemetry."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.base_url = args.base_url.rstrip("/")
        self.webhook_secret = args.webhook_secret.encode("utf-8")
        self.request_timeout = args.request_timeout
        self.deadline = time.monotonic() + args.time_limit
        self.tolerate_errors = args.tolerate_errors
        # Riders, pings and streams run together, so allow enough connections.
        self.client = httpx.AsyncClient(
            base_url=self.base_url,
            limits=httpx.Limits(max_connections=400, max_keepalive_connections=200),
        )
        self.errors: list[str] = []
        self.ping_latencies: list[float] = []
        self.delivered: set[str] = set()
        self.accepted = 0
        self.ignored_offers = 0
        self.duplicate_checks = 0
        self.requested_orders = 0
        self.late_rejected = 0
        self.streams_finished = 0
        self.streams_expected = 0
        self.late_tasks: list[asyncio.Task] = []
        # At most 50 orders are paid and confirmed at once: the required burst.
        self.preparing = asyncio.Semaphore(50)
        self.order_records: list[SimulatedOrder] = []

    def remaining(self) -> float:
        """Return the remaining simulation budget, never below zero."""

        return max(0.0, self.deadline - time.monotonic())

    def _record_error(self, message: str) -> None:
        """Keep errors bounded so a failed run still produces a useful report."""

        if len(self.errors) < 50:
            self.errors.append(message)

    async def request(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        json_body: dict | None = None,
        content: bytes | None = None,
        headers: dict[str, str] | None = None,
        expected: tuple[int, ...] = (),
        record_error: bool = True,
    ) -> httpx.Response | None:
        """Make one request with both per-request and whole-run deadlines."""

        remaining = self.remaining()
        if remaining <= 0:
            self._record_error("simulation time limit reached")
            return None
        request_headers = dict(headers or {})
        if token is not None:
            request_headers["Authorization"] = f"Bearer {token}"
        timeout = min(self.request_timeout, remaining)
        try:
            async with asyncio.timeout(timeout):
                response = await self.client.request(
                    method,
                    path,
                    headers=request_headers,
                    json=json_body,
                    content=content,
                    timeout=timeout,
                )
        except (TimeoutError, httpx.HTTPError) as exc:
            if record_error:
                self._record_error(f"{method} {path}: {type(exc).__name__}: {exc}")
            return None
        if response.status_code >= 400 and response.status_code not in expected:
            self._record_error(
                f"{method} {path}: HTTP {response.status_code} {response.text[:200]}"
            )
        return response

    async def retry(self, method: str, path: str, **kwargs) -> httpx.Response | None:
        """Repeat a request that got no answer or a server error."""

        expected = tuple(kwargs.pop("expected", ())) + (500, 503)
        response = None
        for _ in range(20):
            response = await self.request(
                method, path, expected=expected, record_error=False, **kwargs
            )
            if response is not None and response.status_code < 500:
                return response
            if self.remaining() <= 0:
                break
            await asyncio.sleep(min(1.0, self.remaining()))
        self._record_error(f"{method} {path}: still failing after retries")
        return response

    async def advance(self, order_id: str, status: str, token: str) -> bool:
        """Apply a status change, accepting one that succeeded but lost its reply."""

        response = await self.retry(
            "POST",
            f"/api/orders/{order_id}/status",
            token=token,
            json_body={"status": status},
            expected=(409,),
        )
        if response is None:
            return False
        if response.status_code == 200:
            return True
        current = await self.retry("GET", f"/api/orders/{order_id}", token=token)
        reached = {"ACCEPTED": 1, "READY": 2, "PICKED_UP": 3, "DELIVERED": 4}
        if current is not None and current.status_code == 200:
            if reached.get(current.json()["status"], 0) >= reached[status]:
                return True
        self._record_error(f"order {order_id}: could not reach {status}")
        return False

    async def late_accept(self, rider: Actor, offer_id: str) -> None:
        """Accept an ignored offer after it expired; this must be refused."""

        await asyncio.sleep(min(31.0, self.remaining()))
        response = await self.retry(
            "POST",
            f"/api/riders/{rider.id}/offers/{offer_id}/accept",
            token=rider.token,
            expected=(404, 409),
        )
        if response is None:
            return
        if response.status_code == 200:
            self._record_error(f"late accept succeeded for offer {offer_id}")
        elif response.status_code in {404, 409}:
            self.late_rejected += 1

    async def provision_actors(
        self, riders: int, orders: int
    ) -> tuple[list[Actor], list[Actor], list[Actor]]:
        """Create the evaluation population used by the simulation."""

        restaurant_count = max(1, min(10, orders))
        customer_count = max(1, min(50, orders))
        response = await self.request(
            "POST",
            "/api/eval/actors",
            json_body={
                "riders": riders,
                "restaurants": restaurant_count,
                "customers": customer_count,
                "near": {"lat": 28.63, "lng": 79.80},
                "rider_capacity": 2,
            },
        )
        if response is None or response.status_code != 201:
            raise RuntimeError("actor provisioning failed")
        body = response.json()
        rider_actors = [
            Actor(item["id"], item["token"], item.get("capacity"))
            for item in body["riders"]
        ]
        restaurant_actors = [Actor(item["id"], item["token"]) for item in body["restaurants"]]
        customer_actors = [Actor(item["id"], item["token"]) for item in body["customers"]]
        return rider_actors, restaurant_actors, customer_actors

    async def ping_rider(self, rider: Actor, stop: asyncio.Event) -> None:
        """Keep one rider online with a GPS ping every five seconds."""

        sequence = 0
        # Real riders do not all ping in the same instant.
        await asyncio.sleep(random.uniform(0, 5))
        while not stop.is_set() and self.remaining() > 0:
            sequence += 1
            started = time.perf_counter()
            response = await self.retry(
                "POST",
                f"/api/riders/{rider.id}/location",
                token=rider.token,
                json_body={
                    "lat": (
                        28.63
                        + (int(rider.id[-4:], 16) % 30) / 100000
                        + (sequence % 40) / 10000
                    ),
                    "lng": 79.80,
                    "seq": sequence,
                },
            )
            if response is not None and response.status_code < 300:
                self.ping_latencies.append(time.perf_counter() - started)
            try:
                await asyncio.wait_for(stop.wait(), timeout=5)
            except TimeoutError:
                continue

    async def create_order(
        self, index: int, customer: Actor, restaurant: Actor
    ) -> SimulatedOrder | None:
        """Create one order with a stable idempotency key."""

        key = f"phase7-sim-{index}-{uuid4()}"
        response = await self.retry(
            "POST",
            "/api/orders",
            token=customer.token,
            headers={"Idempotency-Key": key},
            json_body={
                "restaurant_id": restaurant.id,
                "items": [{"name": f"Simulation item {index}", "quantity": 1, "unit_price": 10.00}],
                "delivery_location": {"lat": 28.64, "lng": 79.81},
                "delivery_address": f"Simulation address {index}",
            },
        )
        if response is None or response.status_code != 201:
            return None
        order = SimulatedOrder(response.json()["id"], customer, restaurant, key)
        if index == 0:
            duplicate = await self.request(
                "POST",
                "/api/orders",
                token=customer.token,
                headers={"Idempotency-Key": key},
                json_body={
                    "restaurant_id": restaurant.id,
                    "items": [{"name": "Simulation item 0", "quantity": 1, "unit_price": 10.00}],
                    "delivery_location": {"lat": 28.64, "lng": 79.81},
                    "delivery_address": "Simulation address 0",
                },
            )
            if (
                duplicate is not None
                and duplicate.status_code == 201
                and duplicate.json()["id"] == order.id
            ):
                self.duplicate_checks += 1
        return order

    async def create_orders(
        self, count: int, restaurants: list[Actor], customers: list[Actor]
    ) -> list[SimulatedOrder]:
        """Create orders in batches of 50 to exercise concurrent creation safely."""

        orders: list[SimulatedOrder] = []
        for start in range(0, count, 50):
            batch = [
                self.create_order(
                    index,
                    customers[index % len(customers)],
                    restaurants[index % len(restaurants)],
                )
                for index in range(start, min(start + 50, count))
            ]
            results = await asyncio.gather(*batch)
            orders.extend(order for order in results if order is not None)
        return orders

    def webhook_signature(self, body: bytes, timestamp: int) -> str:
        """Sign the exact webhook bytes accepted by the API."""

        digest = hmac.new(
            self.webhook_secret,
            str(timestamp).encode("ascii") + b"." + body,
            hashlib.sha256,
        ).hexdigest()
        return f"t={timestamp},v1={digest}"

    async def send_webhook(self, order: SimulatedOrder, *, duplicate: bool = False) -> bool:
        """Send a signed successful payment event."""

        body = json.dumps(
            {
                "provider_event_id": f"phase7-payment-{order.id}",
                "order_id": order.id,
                "status": "SUCCEEDED",
            },
            separators=(",", ":"),
        ).encode("utf-8")
        response = await self.retry(
            "POST",
            "/api/payments/webhook",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Signature": self.webhook_signature(body, int(time.time())),
            },
        )
        if response is None or response.status_code != 200:
            return False
        if duplicate:
            duplicate_response = await self.retry(
                "POST",
                "/api/payments/webhook",
                content=body,
                headers={
                    "Content-Type": "application/json",
                    "X-Signature": self.webhook_signature(body, int(time.time())),
                },
            )
            if duplicate_response is not None and duplicate_response.status_code == 200:
                self.duplicate_checks += 1
        return True

    async def prepare_order(self, order: SimulatedOrder, index: int) -> bool:
        """Pay an order and move it through the restaurant lifecycle."""

        for _ in range(5):
            if await self.send_webhook(order, duplicate=index % 10 == 0):
                break
            await asyncio.sleep(min(1.0, self.remaining()))
        else:
            return False
        for status in ("ACCEPTED", "READY"):
            if not await self.advance(order.id, status, order.restaurant.token):
                return False
        return True

    async def prepare_limited(self, order: SimulatedOrder, index: int) -> bool:
        """Prepare an order while limiting the concurrent burst to 50."""

        async with self.preparing:
            return await self.prepare_order(order, index)

    async def rider_loop(self, rider: Actor, orders: list[SimulatedOrder]) -> None:
        """Accept available offers and complete assigned orders."""

        seen_offers: set[str] = set()
        while self.remaining() > 0 and len(self.delivered) < len(orders):
            response = await self.retry(
                "GET", f"/api/riders/{rider.id}/offers", token=rider.token
            )
            if response is not None and response.status_code == 200:
                for offer in response.json().get("offers", []):
                    offer_id = offer["offer_id"]
                    if offer_id in seen_offers:
                        continue
                    seen_offers.add(offer_id)
                    if random.random() < 0.10:
                        self.ignored_offers += 1
                        self.late_tasks.append(
                            asyncio.create_task(self.late_accept(rider, offer_id))
                        )
                        continue
                    accepted = await self.retry(
                        "POST",
                        f"/api/riders/{rider.id}/offers/{offer_id}/accept",
                        token=rider.token,
                        expected=(404, 409),
                    )
                    if accepted is None:
                        seen_offers.discard(offer_id)
                        continue
                    if accepted.status_code != 200:
                        # The accept may have worked and only the reply was lost.
                        current = await self.retry(
                            "GET",
                            f"/api/orders/{offer['order_id']}",
                            token=rider.token,
                            expected=(403,),
                        )
                        if current is None or current.status_code != 200:
                            continue
                    self.accepted += 1
                    duplicate = await self.request(
                        "POST",
                        f"/api/riders/{rider.id}/offers/{offer_id}/accept",
                        token=rider.token,
                        expected=(404, 409),
                    )
                    if duplicate is not None and duplicate.status_code in {404, 409}:
                        self.duplicate_checks += 1
                    order_id = offer["order_id"]
                    for status in ("PICKED_UP", "DELIVERED"):
                        if not await self.advance(order_id, status, rider.token):
                            break
                    else:
                        self.delivered.add(order_id)
            try:
                # Poll about every 3 s, spread out, like a phone app would.
                await asyncio.sleep(min(random.uniform(2, 4), self.remaining()))
            except asyncio.CancelledError:
                return

    async def follow_order(self, order: SimulatedOrder, reconnect: bool) -> None:
        """Follow an order live until its terminal event, reconnecting once if asked."""

        last_event_id = 0
        dropped = False
        while self.remaining() > 0:
            headers = {"Authorization": f"Bearer {order.customer.token}"}
            if last_event_id:
                headers["Last-Event-ID"] = str(last_event_id)
            resumed_from = last_event_id
            event = ""
            try:
                async with asyncio.timeout(self.remaining()):
                    async with self.client.stream(
                        "GET",
                        f"/api/orders/{order.id}/track",
                        headers=headers,
                        timeout=httpx.Timeout(self.request_timeout, read=40.0),
                    ) as response:
                        if response.status_code == 200:
                            async for line in response.aiter_lines():
                                if line.startswith("event:"):
                                    event = line[6:].strip()
                                    if event == "terminal":
                                        self.streams_finished += 1
                                        return
                                elif line.startswith("id:"):
                                    new_id = int(line[3:])
                                    if event == "order_status" and new_id <= resumed_from:
                                        self._record_error(f"SSE {order.id}: event repeated")
                                    last_event_id = max(last_event_id, new_id)
                                elif not line and reconnect and not dropped and last_event_id:
                                    dropped = True
                                    break
            except (TimeoutError, httpx.HTTPError):
                pass  # reconnect, as a real client would
            await asyncio.sleep(min(1.0, self.remaining()))

    async def run(self, riders: int, order_count: int) -> None:
        """Execute the full bounded simulation and print a concise report."""

        self.requested_orders = order_count
        rider_actors, restaurants, customers = await self.provision_actors(riders, order_count)
        stop_pings = asyncio.Event()
        ping_tasks = [
            asyncio.create_task(self.ping_rider(rider, stop_pings)) for rider in rider_actors
        ]
        try:
            self.order_records = await self.create_orders(order_count, restaurants, customers)
            followed = self.order_records[:20]
            self.streams_expected = len(followed)
            streams = [
                asyncio.create_task(self.follow_order(order, reconnect=index % 4 == 0))
                for index, order in enumerate(followed)
            ]
            riding = [
                asyncio.create_task(self.rider_loop(rider, self.order_records))
                for rider in rider_actors
            ]
            await asyncio.gather(
                *(
                    self.prepare_limited(order, index)
                    for index, order in enumerate(self.order_records)
                )
            )
            await asyncio.gather(*riding, *streams)
            await asyncio.gather(*self.late_tasks)
        finally:
            stop_pings.set()
            await asyncio.gather(*ping_tasks, return_exceptions=True)

    def failures(self) -> list[str]:
        """List every reason this run must not count as a pass."""

        found = []
        if len(self.order_records) < self.requested_orders:
            found.append("not every order was created")
        if len(self.delivered) < self.requested_orders:
            found.append("not every order was delivered")
        if self.streams_finished < self.streams_expected:
            found.append("not every tracking stream reached its end")
        if self.errors and not self.tolerate_errors:
            found.append("errors were recorded")
        return found

    def report(self) -> None:
        """Print results suitable for CI logs and manual evaluation."""

        p95 = 0.0
        if self.ping_latencies:
            p95 = statistics.quantiles(self.ping_latencies, n=100, method="inclusive")[94]
        print(f"orders created: {len(self.order_records)}")
        print(f"orders delivered: {len(self.delivered)}")
        print(f"offers accepted: {self.accepted}")
        print(f"offers ignored: {self.ignored_offers}")
        print(f"duplicate/idempotency checks: {self.duplicate_checks}")
        print(f"rider ping p95: {p95:.3f}s ({len(self.ping_latencies)} successful pings)")
        print(f"late accepts rejected: {self.late_rejected}")
        print(f"tracking streams finished: {self.streams_finished}/{self.streams_expected}")
        print(f"errors: {len(self.errors)}")
        for error in self.errors[:10]:
            print(f"  - {error}")


def parse_args() -> argparse.Namespace:
    """Parse simulator command-line options."""

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True, help="API base URL")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--webhook-secret", required=True)
    parser.add_argument("--request-timeout", type=float, default=10.0)
    parser.add_argument("--time-limit", type=float, default=300.0)
    parser.add_argument(
        "--tolerate-errors",
        action="store_true",
        help="for restart tests: allow request errors, but every order must still finish",
    )
    args = parser.parse_args()
    if args.riders < 1 or args.orders < 1:
        parser.error("--riders and --orders must be positive")
    return args


async def main() -> int:
    """Run the simulator and close its HTTP client."""

    args = parse_args()
    simulator = Simulator(args)
    try:
        await simulator.run(args.riders, args.orders)
    except (RuntimeError, KeyError, ValueError) as exc:
        simulator._record_error(f"fatal: {type(exc).__name__}: {exc}")
    finally:
        await simulator.client.aclose()
        simulator.report()
    failed = simulator.failures()
    print("RESULT: " + ("FAIL - " + "; ".join(failed) if failed else "PASS"))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
