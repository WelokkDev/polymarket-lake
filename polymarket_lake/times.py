"""UTC days and instants. Seconds and milliseconds are since the epoch."""

from __future__ import annotations

from collections.abc import Callable, Iterator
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


def days_between(start_s: int, end_s: int) -> Iterator[date]:
    """The UTC days from one midnight up to another."""
    return (day_of(t) for t in range(start_s, end_s, DAY_S))


def to_ms(seconds: float) -> int:
    return int(seconds * 1000)
