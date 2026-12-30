"""Which prices and fills to ask for. Every closed UTC day a market has lived through is taken once,
its prices from the finest resolution Polymarket still promises to hold."""

from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

from polymarket_lake.config import Config, Watch
from polymarket_lake.source.catalog import Market
from polymarket_lake.store import layout
from polymarket_lake.store.held import selected
from polymarket_lake.times import DAY_S, ONE_DAY, day_of, midnight
from polymarket_lake.units import (
    FILLS,
    FILLS_RETENTION_DAYS,
    FIRST_PRICES,
    TIER_BY_STREAM,
    TIERS,
    Tier,
    Unit,
    price_unit,
)

SETTLE_S = 600  # wait after midnight UTC before taking the day that just ended
MARGIN_S = 3600  # a day this close to expiring may be gone before its request is sent
CLOSED_LOOKBACK_DAYS = 8


@dataclass
class Held:
    days: dict[str, set[date]] = field(default_factory=dict[str, set[date]])  # by token: whose prices are held
    fills: dict[str, set[date]] = field(default_factory=dict[str, set[date]])  # like `days`
    unreadable: set[tuple[str, str]] = field(default_factory=set[tuple[str, str]])  # bronze folders left out: stream, start


@dataclass(frozen=True, slots=True)
class Walk:
    """The days of one market whose fills are owed, as runs of consecutive days, newest first."""

    market: Market
    runs: tuple[tuple[date, date], ...]


def floor_day(retention_days: int, now_s: float) -> date:
    """The first day whose whole span is still promised."""
    edge = now_s - retention_days * DAY_S + MARGIN_S
    day = day_of(edge)
    return day if midnight(day) >= edge else day + ONE_DAY


def promised_until(retention_days: int, start_s: int) -> int:
    """The last moment Polymarket promises to hold the whole of a window starting at `start_s`."""
    return start_s + retention_days * DAY_S


def last_day(now_s: float) -> date:
    return day_of(now_s - SETTLE_S) - ONE_DAY


def held(root: Path) -> Held:
    """A folder whose sidecars cannot be read is left out and named: it must not stop a pull of
    prices that will soon be gone."""
    out = Held()
    for stream in (*(t.stream for t in TIERS), FILLS):
        days = out.fills if stream == FILLS else out.days
        for start in layout.starts(root, stream):
            try:
                found = selected(root, stream, start)
            except (OSError, ValueError, KeyError, TypeError):
                out.unreadable.add((stream, start))
                continue
            for s in found.values():
                assert s.unit.token is not None
                days.setdefault(s.unit.token, set()).update(s.unit.days())
    return out


def watched(cfg: Config, by_tag: dict[str, dict[str, Market]], have: Held, now_s: float) -> dict[str, Market]:
    """The markets whose prices are kept up to date."""
    return _watched([w for w in cfg.watches if w.prices], by_tag, have, now_s, lambda m: wanted_units([m], have, now_s))


def watched_for_fills(
    cfg: Config, by_tag: dict[str, dict[str, Market]], have: Held, now_s: float, served_s: float
) -> dict[str, Market]:
    return _watched([w for w in cfg.watches if w.fills], by_tag, have, now_s, lambda m: wanted_walks([m], have, served_s))


def _watched(
    watches: Collection[Watch], by_tag: dict[str, dict[str, Market]], have: Held, now_s: float,
    owed: Callable[[Market], Collection[object]],
) -> dict[str, Market]:
    return {
        m.condition: m
        for w in watches
        for tag in w.tags
        for m in by_tag.get(tag, {}).values()
        if _is_watched(m, w, have, now_s, owed)
    }


def _is_watched(m: Market, w: Watch, have: Held, now_s: float, owed: Callable[[Market], Collection[object]]) -> bool:
    # held for what this watch pulls: another watch on the same tag can have a lower threshold
    known = (w.prices and m.token in have.days) or (w.fills and m.token in have.fills)
    if not m.closed:
        return known or m.volume_24h >= w.min_volume_24h
    if m.closed_on is None:
        return False
    # finished off for a few days after closing, and for as long as it is owed days:
    # a market that closed during a long gap between pulls still gets its last ones
    recently = m.closed_on >= day_of(now_s) - timedelta(days=CLOSED_LOOKBACK_DAYS)
    if recently and (known or m.volume_1w >= w.min_volume_24h):
        return True
    return known and bool(owed(m))


def wanted_units(markets: Collection[Market], have: Held, now_s: float) -> list[Unit]:
    """The finest prices first, and the oldest day first within them. The days a folder that cannot be
    read may hold are left out: asked for again, they would be held twice once it is repaired."""
    units: list[Unit] = []
    newest = last_day(now_s)
    unreadable = {stream for stream, _ in have.unreadable}
    for tier in TIERS:
        if tier.retention_days is None and unreadable & TIER_BY_STREAM.keys():
            break  # these can wait, and days held finer would look missing
        lost = {
            date.fromisoformat(start) + timedelta(days=n)
            for stream, start in have.unreadable if stream == tier.stream for n in range(tier.chunk_days)
        }
        floor = FIRST_PRICES if tier.retention_days is None else floor_day(tier.retention_days, now_s)
        found = [u for m in markets for u in _tier_units(tier, m, have.days.get(m.token, set()) | lost, floor, newest)]
        units.extend(sorted(found, key=lambda u: (u.start, u.token or "")))
        newest = floor - ONE_DAY
    return units


def wanted_walks(markets: Collection[Market], have: Held, served_s: float) -> list[Walk]:
    """`served_s`: the instant up to which Polymarket's feed is complete. Fills do not expire for
    years, so a day it has not finished serving is left for the next pull, and so is everything while
    a folder of fills cannot be read."""
    if any(stream == FILLS for stream, _ in have.unreadable):
        return []
    floor, newest = floor_day(FILLS_RETENTION_DAYS, served_s), last_day(served_s)
    walks: list[Walk] = []
    for m in markets:
        runs = _missing(m, have.fills.get(m.token, set()), max(floor, m.created or floor), newest)
        if runs:
            walks.append(Walk(m, tuple((run[0], run[-1]) for run in reversed(runs))))
    return walks


def _tier_units(tier: Tier, m: Market, done: set[date], floor: date, newest: date) -> list[Unit]:
    # days before the market existed are asked for only beside days it lived
    return [
        price_unit(tier, m.token, m.condition, run[0], run[-1])
        for run in _missing(m, done, floor, newest, tier.chunk_days) if m.created is None or run[-1] >= m.created
    ]


def _missing(m: Market, done: set[date], floor: date, newest: date, chunk_days: int | None = None) -> list[list[date]]:
    """The days not held yet, as runs, oldest first, that stay inside one chunk of a fixed grid if
    chunk_days is given."""
    last = min(newest, m.closed_on) if m.closed and m.closed_on is not None else newest
    runs: list[list[date]] = []
    for n in range(floor.toordinal(), last.toordinal() + 1):
        day = date.fromordinal(n)
        if day in done:
            continue
        if runs and runs[-1][-1] == day - ONE_DAY and (chunk_days is None or n % chunk_days):
            runs[-1].append(day)
        else:
            runs.append([day])
    return runs
