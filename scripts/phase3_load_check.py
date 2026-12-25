"""Run the Phase 3 rider location load check against the ASGI application."""

from __future__ import annotations

import asyncio
import statistics
from time import perf_counter

from app.main import create_app
from httpx import ASGITransport, AsyncClient

RIDER_COUNT = 100
ROUNDS = 3
ROUND_INTERVAL_SECONDS = 5


async def main() -> None:
    """Provision 100 riders and send one ping per rider every five seconds."""

    app = create_app()
    latencies: list[float] = []
    errors = 0
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://load-check") as client:
        response = await client.post(
            "/api/eval/actors",
            json={
                "riders": RIDER_COUNT,
                "restaurants": 0,
                "customers": 0,
                "near": {"lat": 28.63, "lng": 79.80},
                "rider_capacity": 1,
            },
        )
        response.raise_for_status()
        riders = response.json()["riders"]

        async def ping(rider: dict) -> tuple[float, bool]:
            started = perf_counter()
            try:
                result = await client.post(
                    f"/api/riders/{rider['id']}/location",
                    json={"lat": 28.63, "lng": 79.80, "seq": 1},
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                return (perf_counter() - started) * 1000, result.status_code == 200
            except Exception:
                return (perf_counter() - started) * 1000, False

        for round_number in range(ROUNDS):
            results = await asyncio.gather(*(ping(rider) for rider in riders))
            latencies.extend(latency for latency, _ in results)
            errors += sum(not successful for _, successful in results)
            if round_number < ROUNDS - 1:
                await asyncio.sleep(ROUND_INTERVAL_SECONDS)

    p95 = statistics.quantiles(latencies, n=100)[94]
    print(
        f"requests={len(latencies)} errors={errors} "
        f"rate={len(latencies) / (ROUNDS * ROUND_INTERVAL_SECONDS):.2f}/s p95_ms={p95:.2f}"
    )
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
