"""Clock helpers shared by the runner and storage layer."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone

Clock = Callable[[], datetime]


def system_clock() -> datetime:
    return datetime.now(timezone.utc)


def to_utc(dt: datetime) -> datetime:
    """Return dt as aware UTC; a naive value is taken to be UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def now_utc(clock: Clock) -> datetime:
    """Return the clock's current time as aware UTC; a naive value is taken to be UTC."""
    return to_utc(clock())
