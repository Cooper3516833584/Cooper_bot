from __future__ import annotations

from asyncio import CancelledError
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from threading import Event


_BEIJING = timezone(timedelta(hours=8))
_WEEKDAY_HOURS = ((6, 9), (12, 14), (18, 24))
_WEEKEND_HOURS = ((6, 24),)
legacy_stop_event: ContextVar[Event | None] = ContextVar("legacy_material_stop_event", default=None)


def material_window(now: datetime | None = None) -> tuple[datetime, datetime]:
    """Return the current or next permitted window in Beijing time."""
    now = datetime.now(_BEIJING) if now is None else now.astimezone(_BEIJING)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    hours = _WEEKEND_HOURS if today.weekday() >= 5 else _WEEKDAY_HOURS
    for opens, closes in hours:
        end = today + timedelta(hours=closes)
        if now < end:
            return today + timedelta(hours=opens), end
    tomorrow = today + timedelta(days=1)
    return tomorrow + timedelta(hours=6), tomorrow + timedelta(hours=24 if tomorrow.weekday() >= 5 else 9)


def material_seconds_remaining() -> float:
    now = datetime.now(_BEIJING)
    start, end = material_window(now)
    return (end - now).total_seconds() if now >= start else 0.0


class MaterialWindowClosed(Exception):
    """The next file or model call should be retried in an open window."""


def material_request_timeout(timeout: float) -> float:
    remaining = material_seconds_remaining()
    if remaining <= 0:
        raise MaterialWindowClosed
    return min(timeout, remaining)


def wait_for_legacy_material_window(timeout: float | None = None) -> float | None:
    """Pause the scheduled legacy worker in place so unfinished work keeps its state."""
    stop = legacy_stop_event.get()
    if stop is None:
        return timeout
    while not stop.is_set():
        now = datetime.now(_BEIJING)
        start, end = material_window(now)
        if now >= start:
            return None if timeout is None else min(timeout, (end - now).total_seconds())
        stop.wait((start - now).total_seconds())
    raise CancelledError
