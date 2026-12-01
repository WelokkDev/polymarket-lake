"""UTC days and instants. Seconds and milliseconds are since the epoch."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta

DAY_S = 86_400
ONE_DAY = timedelta(days=1)

Clock = Callable[[], float]


def utc(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC)


def day_of(seconds: float) -> date:
    return utc(seconds).date()


def midnight(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())


def to_ms(seconds: float) -> int:
    return int(seconds * 1000)
