"""Unit tests for pure geo and ETA helpers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from app.utils.eta import estimate_eta_minutes
from app.utils.geo import haversine_km


def test_haversine_known_equatorial_distance() -> None:
    """One degree of longitude at the equator is about 111.2 km."""

    assert haversine_km(0, 0, 0, 1) == pytest.approx(111.195, rel=1e-4)


def test_eta_zero_distance_keeps_the_correct_buffer() -> None:
    """Zero travel distance still includes the preparation or delivery buffer."""

    seen = datetime.now(UTC)
    assert estimate_eta_minutes(28.63, 79.80, seen, 28.63, 79.80, 28.63, 79.80, "READY") == 5
    assert (
        estimate_eta_minutes(
            28.63,
            79.80,
            seen,
            28.63,
            79.80,
            28.63,
            79.80,
            "PICKED_UP",
        )
        == 3
    )


def test_eta_before_pickup_rounds_up() -> None:
    """Pre-pickup ETA includes both legs and rounds fractional minutes upward."""

    seen = datetime(2026, 1, 1, tzinfo=UTC)
    result = estimate_eta_minutes(
        0,
        0,
        seen,
        0,
        0.01,
        0,
        0.02,
        "READY",
        speed_kmh=60,
        now=seen,
        pre_pickup_buffer_minutes=0,
    )
    assert result == 3


@pytest.mark.parametrize(
    ("rider_lat", "last_seen", "speed", "status"),
    [
        (None, datetime.now(UTC), 22, "READY"),
        (28.63, datetime.now(UTC) - timedelta(seconds=61), 22, "READY"),
        (28.63, datetime.now(UTC), 0, "READY"),
        (28.63, datetime.now(UTC), float("nan"), "READY"),
        (28.63, datetime.now(UTC), 22, "DELIVERED"),
    ],
)
def test_eta_returns_none_when_data_is_unusable(
    rider_lat: float | None,
    last_seen: datetime,
    speed: float,
    status: str,
) -> None:
    """Missing, stale, invalid-speed and finished-order inputs have no ETA."""

    assert (
        estimate_eta_minutes(
            rider_lat,
            79.80 if rider_lat is not None else None,
            last_seen,
            28.63,
            79.80,
            28.64,
            79.81,
            status,
            speed_kmh=speed,
        )
        is None
    )
