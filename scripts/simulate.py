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
        self.client = httpx.AsyncClient(base_url=self.base_url)
        self.errors: list[str] = []
        self.ping_latencies: list[float] = []
        self.delivered: set[str] = set()
        self.accepted = 0
        self.ignored_offers = 0
        self.duplicate_checks = 0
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
            self._record_error(f"{method} {path}: {type(exc).__name__}: {exc}")
            return None
        if response.status_code >= 400 and response.status_code not in expected:
            self._record_error(
                f"{method} {path}: HTTP {response.status_code} {response.text[:200]}"
            )
        return response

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
        while not stop.is_set() and self.remaining() > 0:
            sequence += 1
            started = time.perf_counter()
            response = await self.request(
                "POST",
                f"/api/riders/{rider.id}/location",
                token=rider.token,
                json_body={
                    "lat": 28.63 + (int(rider.id[-4:], 16) % 30) / 100000,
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
        response = await self.request(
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
        response = await self.request(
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
            duplicate_response = await self.request(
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

        if not await self.send_webhook(order, duplicate=index == 0):
            return False
        for status in ("ACCEPTED", "READY"):
            response = await self.request(
                "POST",
                f"/api/orders/{order.id}/status",
                token=order.restaurant.token,
                json_body={"status": status},
            )
            if response is None or response.status_code != 200:
                return False
        return True

    async def rider_loop(self, rider: Actor, orders: list[SimulatedOrder]) -> None:
        """Accept available offers and complete assigned orders."""

        seen_offers: set[str] = set()
        while self.remaining() > 0 and len(self.delivered) < len(orders):
            response = await self.request(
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
                        continue
                    accepted = await self.request(
                        "POST",
                        f"/api/riders/{rider.id}/offers/{offer_id}/accept",
                        token=rider.token,
                        expected=(404, 409),
                    )
                    if accepted is None or accepted.status_code != 200:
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
                        transitioned = await self.request(
                            "POST",
                            f"/api/orders/{order_id}/status",
                            token=rider.token,
                            json_body={"status": status},
                        )
                        if transitioned is None or transitioned.status_code != 200:
                            break
                    else:
                        self.delivered.add(order_id)
            try:
                await asyncio.sleep(min(1.0, self.remaining()))
            except asyncio.CancelledError:
                return

    async def follow_order(self, order: SimulatedOrder, reconnect: bool) -> None:
        """Read a completed order's SSE stream and optionally reconnect."""

        last_event_id: str | None = None
        for attempt in range(2 if reconnect else 1):
            if self.remaining() <= 0:
                return
            headers = {"Authorization": f"Bearer {order.customer.token}"}
            if last_event_id is not None:
                headers["Last-Event-ID"] = last_event_id
            try:
                async with asyncio.timeout(min(self.request_timeout, self.remaining())):
                    async with self.client.stream(
                        "GET",
                        f"/api/orders/{order.id}/track",
                        headers=headers,
                        timeout=self.request_timeout,
                    ) as response:
                        if response.status_code != 200:
                            self._record_error(f"SSE {order.id}: HTTP {response.status_code}")
                            return
                        async for line in response.aiter_lines():
                            if line.startswith("id:"):
                                last_event_id = line[3:].strip()
                            if line == "event: terminal":
                                break
            except (TimeoutError, httpx.HTTPError) as exc:
                self._record_error(f"SSE {order.id}: {type(exc).__name__}: {exc}")
                return
            if attempt == 0 and reconnect and last_event_id is None:
                return

    async def run(self, riders: int, order_count: int) -> None:
        """Execute the full bounded simulation and print a concise report."""

        rider_actors, restaurants, customers = await self.provision_actors(riders, order_count)
        stop_pings = asyncio.Event()
        ping_tasks = [
            asyncio.create_task(self.ping_rider(rider, stop_pings)) for rider in rider_actors
        ]
        try:
            self.order_records = await self.create_orders(order_count, restaurants, customers)
            await asyncio.gather(
                *(
                    self.prepare_order(order, index)
                    for index, order in enumerate(self.order_records)
                )
            )
            await asyncio.gather(
                *(self.rider_loop(rider, self.order_records) for rider in rider_actors)
            )
            await asyncio.gather(
                *(
                    self.follow_order(order, reconnect=index % 4 == 0)
                    for index, order in enumerate(self.order_records[:20])
                )
            )
        finally:
            stop_pings.set()
            await asyncio.gather(*ping_tasks, return_exceptions=True)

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
    args = parser.parse_args()
    if args.riders < 1 or args.orders < 1:
        parser.error("--riders and --orders must be positive")
    return args


async def main() -> None:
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


if __name__ == "__main__":
    asyncio.run(main())
