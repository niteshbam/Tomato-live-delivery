"""Offer expiry and dispatch recovery worker."""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import configure_logging
from app.infrastructure.database import database
from app.services.dispatch_service import expire_pending_offers, reconcile_stuck_orders

logger = logging.getLogger(__name__)

EXPIRY_INTERVAL_SECONDS = 1.0
RECONCILE_INTERVAL_SECONDS = 30.0
FAILURE_BACKOFF_SECONDS = 1.0


async def _wait_or_stop(stop_event: asyncio.Event | None, delay: float) -> None:
    """Wait for a worker interval or wake promptly during shutdown."""

    if stop_event is None:
        await asyncio.sleep(delay)
        return

    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay)
    except TimeoutError:
        pass


async def run_expiry_worker(
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    stop_event: asyncio.Event | None = None,
    sleep: Callable[[float], Awaitable[None]] | None = None,
) -> None:
    """Run expiry every second and reconciliation every thirty seconds."""

    resolved_factory = session_factory or database.session_factory
    wait = sleep or (lambda delay: _wait_or_stop(stop_event, delay))
    loop = asyncio.get_running_loop()
    next_reconciliation = loop.time()

    while stop_event is None or not stop_event.is_set():
        try:
            expired = await expire_pending_offers(resolved_factory)
            if expired:
                logger.info("Expired rider offers count=%s", expired)

            now = loop.time()
            if now >= next_reconciliation:
                reconciled = await reconcile_stuck_orders(
                    resolved_factory,
                    stale_after_seconds=60,
                )
                if reconciled:
                    logger.info("Reconciled stuck orders count=%s", reconciled)
                next_reconciliation = now + RECONCILE_INTERVAL_SECONDS
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Expiry worker loop failed; retrying after backoff")
            await wait(FAILURE_BACKOFF_SECONDS)
            continue

        await wait(EXPIRY_INTERVAL_SECONDS)


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    """Stop the worker cleanly when the container sends SIGTERM or SIGINT."""

    loop = asyncio.get_running_loop()
    for received_signal in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(received_signal, stop_event.set)
        except (NotImplementedError, RuntimeError):
            signal.signal(received_signal, lambda _signum, _frame: stop_event.set())


async def _run() -> None:
    """Initialize resources, run the worker, and close the database on shutdown."""

    stop_event = asyncio.Event()
    _install_signal_handlers(stop_event)
    try:
        await run_expiry_worker(stop_event=stop_event)
    finally:
        await database.dispose()


def main() -> None:
    """Run the expiry worker as a container process."""

    configure_logging()
    asyncio.run(_run())


if __name__ == "__main__":
    main()
