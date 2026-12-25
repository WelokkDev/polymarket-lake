"""UTC days and instants. Seconds and milliseconds are since the epoch."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from polymarket_lake.errors import TimeRefused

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


def instant(text: str) -> datetime:
    """An instant, in UTC, from text that names its zone: an ISO time with an offset or Z
    (2026-11-29T14:30Z), or a date and time then a zone name (2026-11-29 09:30 America/New_York). A
    time without a zone means a different instant on each machine, so it is refused, and so is a
    local time that a clock change skips or repeats."""
    raw = text.strip()
    head, _, zone = raw.rpartition(" ")
    if head and not zone[:1].isdigit() and zone[:1] not in "+-":
        try:
            where = ZoneInfo(zone)
        except (ZoneInfoNotFoundError, ValueError) as e:
            raise TimeRefused(f"{zone!r} is not a time zone name, such as UTC or America/New_York") from e
        local = _naive(head, text)
        early, late = local.replace(tzinfo=where), local.replace(tzinfo=where, fold=1)
        if early.astimezone(UTC).astimezone(where).replace(tzinfo=None) != local:
            raise TimeRefused(f"{text!r} never happens in {zone}: the clocks skip it")
        if early.utcoffset() != late.utcoffset():
            raise TimeRefused(f"{text!r} happens twice in {zone}, when the clocks go back; give the offset instead")
        return early.astimezone(UTC)
    try:
        at = datetime.fromisoformat(raw)
    except ValueError as e:
        raise TimeRefused(f"{text!r} is not a time; write it as 2026-11-29T14:30Z or 2026-11-29 09:30 America/New_York") from e
    if at.tzinfo is None:
        raise TimeRefused(f"{text!r} names no zone; add one, as in 2026-11-29T14:30Z or 2026-11-29 09:30 America/New_York")
    return at.astimezone(UTC)


def aware(at: datetime) -> datetime:
    """`at` in UTC, refused if it names no zone."""
    if at.tzinfo is None or at.utcoffset() is None:
        raise TimeRefused(f"{at.isoformat()} names no zone")
    return at.astimezone(UTC)


def _naive(text: str, whole: str) -> datetime:
    try:
        at = datetime.fromisoformat(text)
    except ValueError as e:
        raise TimeRefused(f"{whole!r} is not a time; write it as 2026-11-29 09:30 America/New_York") from e
    if at.tzinfo is not None:
        raise TimeRefused(f"{whole!r} gives both an offset and a zone name; give one")
    return at
